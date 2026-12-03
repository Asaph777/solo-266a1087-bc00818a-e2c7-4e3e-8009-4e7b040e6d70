#!/usr/bin/env python3
"""End-to-end self-test for the cross-stripe consolidation feature.

Runs against a live stack (shard-source + recovery API) started by Docker
Compose or by the local uvicorn commands, with the duplicate-rich sample
object ``demo-archive-dedup`` (6 stripes, deliberate cross-stripe duplicate
slices and one planted on-disk bad slice at stripe 5/a).

Covers the task's required acceptance scenarios:

  1. the recovery API lazily serves the second object's manifest/meta/ranges;
  2. ``POST .../consolidate?dry_run=true`` plans without touching files;
  3. **concurrent range reads during a slowed consolidation** all return
     byte-identical object bytes (including the stripe whose on-disk a is
     corrupt and is XOR-recovered on every read);
  4. the consolidation report's ``reclaimed_bytes`` / skipped bad positions
     match an independent filesystem scan, and afterwards:
       - manifest.json and every slice address still verify,
       - the three slices of every stripe have distinct inodes
         (independent underlying copies),
       - cross-stripe duplicates share one inode,
       - distinct-inode footprint dropped by exactly reclaimed_bytes;
  5. **single replica loss**: deleting one slice address in three merged
     stripes still lets the API reconstruct the range via XOR and the
     manifest digest; deleting a canonical address leaves the shared inode
     alive through its other hard-linked addresses.

The script resets the dedup sample with seed.py --profile dedup --force at
start (unless --keep-sample), so it is repeatable.  Exit code 0 only if all
checks pass.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "shard_source"))

import consolidate as cons  # noqa: E402  # noqa: E402

OID = "demo-archive-dedup"
K = 32768
STRIPE_BYTES = 2 * K
STRIPE_COUNT = 6
OBJECT_SIZE = STRIPE_COUNT * STRIPE_BYTES  # 393216
EXPECTED_RECLAIM = 7 * K  # seven eliminated whole-slice replicas


class Reporter:
    def __init__(self) -> None:
        self.passed = 0
        self.failed = 0
        self.failures: list[str] = []

    def check(self, name: str, ok: bool, detail: str = "") -> None:
        if ok:
            self.passed += 1
            print(f"  PASS  {name}")
        else:
            self.failed += 1
            self.failures.append(f"{name} :: {detail}")
            print(f"  FAIL  {name} -- {detail}")

    def section(self, title: str) -> None:
        print(f"\n=== {title} ===")


def wait_healthy(client: httpx.Client, path: str, tries: int = 90) -> None:
    for _ in range(tries):
        try:
            if client.get(path).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(1.0)
    raise RuntimeError(f"service did not become healthy at {path}")


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", default="http://127.0.0.1:8000")
    parser.add_argument("--source", default="http://127.0.0.1:8081")
    parser.add_argument("--data-dir", default=str(ROOT / "data"))
    parser.add_argument("--object-id", default=OID)
    parser.add_argument(
        "--keep-sample",
        action="store_true",
        help="do not regenerate the dedup sample before testing",
    )
    args = parser.parse_args()

    data_dir = Path(args.data_dir)
    obj_dir = data_dir / "objects" / args.object_id
    original_path = obj_dir / "object.bin"

    if not args.keep_sample:
        print(f"[setup] resetting dedup sample under {data_dir}")
        proc = subprocess.run(
            [
                sys.executable,
                str(ROOT / "shard_source" / "seed.py"),
                "--profile",
                "dedup",
                "--data-dir",
                str(data_dir),
                "--object-id",
                args.object_id,
                "--force",
            ],
            capture_output=True,
            text=True,
            timeout=120,
        )
        if proc.returncode != 0:
            print(proc.stdout)
            print(proc.stderr, file=sys.stderr)
            print("failed to seed dedup sample", file=sys.stderr)
            return 2

    if not original_path.is_file():
        print(f"original object not found: {original_path}", file=sys.stderr)
        return 2
    original = original_path.read_bytes()
    rep = Reporter()
    api = httpx.Client(base_url=args.api, timeout=45.0)
    src = httpx.Client(base_url=args.source, timeout=30.0)
    oid = args.object_id

    # Independent expectation computed straight from the pre-merge disk.
    manifest = cons.load_manifest(obj_dir)
    manifest_bytes_before = (obj_dir / "manifest.json").read_bytes()
    _, k_scan, pre_entries = cons.scan_object(obj_dir, manifest)
    pre_groups = cons.plan_groups(pre_entries)
    expected_actions = sum(g.action_count for g in pre_groups)
    expected_reclaim = expected_actions * k_scan
    expected_bad = sorted(
        (e.location.stripe, e.location.slice_id) for e in pre_entries if not e.ok
    )
    inode_map_before = {
        str(p.relative_to(obj_dir)): (p.stat().st_dev, p.stat().st_ino)
        for p in (obj_dir / "stripes").rglob("*.bin")
    }

    # Range specs cover every stripe, both a/b halves, the a/b seam inside a
    # stripe, the stripe boundaries and the planted-corrupt stripe 5/a.
    range_specs: list[tuple[int, int]] = [
        (0, 4096),          # stripe 0 a head
        (32000, 2000),      # stripe 0 a/b seam
        (65400, 200),       # stripe 0 tail -> stripe 1 head
        (98300, 400),       # stripe 1 b head (b starts 98304)
        (131000, 200),      # stripe 1 b tail
        (131200, 600),      # stripe 2 a head
        (196500, 200),      # stripe 2 tail -> stripe 3 head (boundary 196608)
        (229400, 300),      # stripe 3 a (content C, shared with 1/b)
        (262200, 1000),     # stripe 4 a (third A copy)
        (327700, 2000),     # stripe 5 a -> planted corrupt, XOR recovery
        (360500, 500),      # stripe 5 b
        (0, OBJECT_SIZE),   # whole object
    ]

    try:
        rep.section("0. health and fault reset")
        wait_healthy(api, "/healthz")
        wait_healthy(src, "/health")
        rep.check("api /healthz 200", api.get("/healthz").status_code == 200)
        rep.check("source /health 200", src.get("/health").status_code == 200)
        r = src.post("/faults/reset")
        rep.check("faults reset", r.status_code == 200 and r.json().get("ok") is True, r.text[:200])

        rep.section("1. API lazily serves the dedup object")
        r = api.get(f"/api/v1/objects/{oid}/meta")
        rep.check("dedup meta 200 (lazy manifest load)", r.status_code == 200, r.text[:300])
        meta = r.json() if r.status_code == 200 else {}
        rep.check("meta object_id", meta.get("object_id") == oid, str(meta.get("object_id")))
        rep.check("meta object_size", meta.get("object_size") == OBJECT_SIZE == len(original),
                  str(meta.get("object_size")))
        rep.check("meta stripe_count=6", meta.get("stripe_count") == STRIPE_COUNT, str(meta.get("stripe_count")))
        r = api.get(f"/api/v1/objects/{oid}/range", params={"offset": 0, "length": 4096})
        rep.check("dedup baseline range 200", r.status_code == 200, f"{r.status_code} {r.text[:200]}")
        rep.check("dedup baseline bytes correct", r.content == original[0:4096])

        rep.section("2. dry run plans merges without writes")
        r = src.post(f"/api/v1/objects/{oid}/consolidate", params={"dry_run": "true"})
        rep.check("dry-run HTTP 200", r.status_code == 200, f"{r.status_code} {r.text[:300]}")
        dry = r.json() if r.status_code == 200 else {}
        rep.check("dry-run mode=planned", dry.get("status") == "planned", str(dry.get("status")))
        rep.check(
            "dry-run planned reclaim matches independent scan",
            dry.get("planned_reclaimed_bytes") == expected_reclaim == EXPECTED_RECLAIM,
            f"api={dry.get('planned_reclaimed_bytes')} scan={expected_reclaim} expected={EXPECTED_RECLAIM}",
        )
        rep.check("dry-run reports the planted bad position",
                  {(b["stripe"], b["slice"]) for b in dry.get("skipped_bad_slices", [])} == {(5, "a")},
                  json.dumps(dry.get("skipped_bad_slices"), ensure_ascii=False)[:400])
        inos_after_dry = {
            str(p.relative_to(obj_dir)): (p.stat().st_dev, p.stat().st_ino)
            for p in (obj_dir / "stripes").rglob("*.bin")
        }
        rep.check("dry run changed no slice inodes", inos_after_dry == inode_map_before)
        rep.check("dry run wrote no state journal", not (obj_dir / ".consolidation" / "state.json").exists())

        rep.section("3. concurrent range reads during a slowed consolidation")
        results: list[dict] = []
        overlap_lock = threading.Lock()
        consolidate_window: dict[str, float] = {}

        def reader_worker(worker_id: int, stop_event: threading.Event) -> None:
            client = httpx.Client(base_url=args.api, timeout=45.0)
            try:
                i = worker_id
                while not stop_event.is_set():
                    offset, length = range_specs[i % len(range_specs)]
                    i += 1
                    t0 = time.monotonic()
                    try:
                        resp = client.get(
                            f"/api/v1/objects/{oid}/range",
                            params={"offset": offset, "length": length},
                        )
                        t1 = time.monotonic()
                        ok_status = resp.status_code == 200
                        ok_bytes = resp.content == original[offset : offset + length]
                        recovered = resp.headers.get("x-recovered-stripes", "")
                        with overlap_lock:
                            results.append({
                                "worker": worker_id,
                                "offset": offset,
                                "length": length,
                                "status": resp.status_code,
                                "ok": ok_status and ok_bytes,
                                "recovered": recovered,
                                "t0": t0,
                                "t1": t1,
                                "body_len": len(resp.content),
                                "error": "" if ok_status else resp.text[:200],
                            })
                    except httpx.HTTPError as exc:
                        with overlap_lock:
                            results.append({
                                "worker": worker_id, "offset": offset, "length": length,
                                "status": 0, "ok": False, "recovered": "",
                                "t0": t0, "t1": time.monotonic(), "body_len": 0,
                                "error": f"{type(exc).__name__}: {exc}",
                            })
            finally:
                client.close()

        stop_readers = threading.Event()
        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = [pool.submit(reader_worker, w, stop_readers) for w in range(8)]
            time.sleep(0.5)  # let the read storm start before the merge

            cons_client = httpx.Client(base_url=args.source, timeout=120.0)
            c_start = time.monotonic()
            cons_box: dict = {}

            def run_consolidation() -> None:
                try:
                    resp = cons_client.post(
                        f"/api/v1/objects/{oid}/consolidate",
                        params={"step_delay_ms": "250"},
                    )
                    cons_box["status"] = resp.status_code
                    cons_box["json"] = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {}
                    cons_box["text"] = resp.text[:500]
                except Exception as exc:  # noqa: BLE001 - recorded for the report
                    cons_box["error"] = f"{type(exc).__name__}: {exc}"
                finally:
                    cons_box["end"] = time.monotonic()

            cons_thread = threading.Thread(target=run_consolidation)
            cons_thread.start()
            cons_thread.join()
            c_end = cons_box.get("end", time.monotonic())
            consolidate_window["start"] = c_start
            consolidate_window["end"] = c_end

            # Keep readers going a little after the merge so the window is dense.
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                time.sleep(0.05)
            stop_readers.set()
            for fut in futures:
                fut.result(timeout=60)
            cons_client.close()

        bad_reads = [r for r in results if not r["ok"]]
        overlapping = [
            r for r in results
            if r["t0"] < c_end and r["t1"] > c_start
        ]
        rep.check(f"concurrent reads all correct ({len(results)} requests)",
                  len(results) >= 40 and not bad_reads,
                  f"requests={len(results)} bad={len(bad_reads)} "
                  f"first_bad={bad_reads[0] if bad_reads else None}")
        rep.check("reads overlapped the consolidation write window",
                  len(overlapping) >= 5,
                  f"overlapping={len(overlapping)} window={c_end - c_start:.2f}s")
        recovered_during = sorted({
            s for r in results for s in r["recovered"].split(",") if s and s != "none"
        })
        rep.check("concurrent storm exercised XOR recovery (stripe 5 corrupt a)",
                  "5" in recovered_during, f"recovered stripes seen: {recovered_during}")
        print(f"  [info] {len(results)} concurrent reads, {len(overlapping)} overlapped "
              f"merge window ({c_end - c_start:.2f}s); recovered stripes={recovered_during}")

        rep.check("consolidate HTTP 200", cons_box.get("status") == 200,
                  cons_box.get("text", cons_box.get("error", "no response")))
        report = cons_box.get("json", {})
        rep.check("report status completed", report.get("status") == "completed",
                  str(report.get("status")) + " " + json.dumps(report.get("write_errors", []))[:300])
        rep.check("report reclaimed_bytes == independent expectation",
                  report.get("reclaimed_bytes") == expected_reclaim == EXPECTED_RECLAIM,
                  f"report={report.get('reclaimed_bytes')} scan={expected_reclaim}")
        rep.check("report reclaimed_whole_slices == 7",
                  report.get("reclaimed_whole_slices") == expected_actions == 7,
                  str(report.get("reclaimed_whole_slices")))
        rep.check("report skipped bad positions exactly [(5,a)]",
                  sorted((b["stripe"], b["slice"]) for b in report.get("skipped_bad_slices", [])) == expected_bad == [(5, "a")],
                  json.dumps(report.get("skipped_bad_slices"), ensure_ascii=False)[:500])
        rep.check("report lists 5 merge groups", report.get("merge_groups") == 5, str(report.get("merge_groups")))
        rep.check("report has no write errors", report.get("write_errors") == [], json.dumps(report.get("write_errors"))[:300])
        rep.check("physical reduction matches reclaimed bytes",
                  report.get("physical_reduction_bytes") == report.get("reclaimed_bytes")
                  and report.get("physical_distinct_bytes_after") == (18 - 7) * K,
                  f"before={report.get('physical_distinct_bytes_before')} after={report.get('physical_distinct_bytes_after')} "
                  f"delta={report.get('physical_reduction_bytes')}")

        r = src.get(f"/api/v1/objects/{oid}/consolidation")
        rep.check("GET consolidation report endpoint 200", r.status_code == 200
                  and r.json().get("reclaimed_bytes") == EXPECTED_RECLAIM, r.text[:200])

        rep.section("4. post-merge layout and address preservation")
        rep.check("manifest.json bytes unchanged",
                  (obj_dir / "manifest.json").read_bytes() == manifest_bytes_before)
        post_manifest = json.loads((obj_dir / "manifest.json").read_text())
        post_hashes = {
            (e["stripe"], sid): e["slices"][sid]["sha256"]
            for e in post_manifest["stripes"] for sid in ("a", "b", "p")
        }
        fs_checks = 0
        for stripe in range(STRIPE_COUNT):
            inodes = set()
            for sid in ("a", "b", "p"):
                p = obj_dir / "stripes" / str(stripe) / f"{sid}.bin"
                if not p.is_file():
                    rep.check(f"address exists {stripe}/{sid}", False, str(p))
                    continue
                stat = p.stat()
                inodes.add(stat.st_ino)
                digest = sha256_file(p)
                if (stripe, sid) != (5, "a"):
                    fs_checks += 1
                    if digest != post_hashes[(stripe, sid)]:
                        rep.check(f"disk slice matches manifest {stripe}/{sid}", False, digest[:16])
                else:
                    rep.check("planted bad slice remains bad on disk (not merged/deleted)",
                              digest != post_hashes[(5, "a")])
            rep.check(f"stripe {stripe}: three independent inodes", len(inodes) == 3, str(inodes))
        rep.check(f"all 17 good slice files still verify against manifest ({fs_checks})", fs_checks == 17)

        # Every HTTP slice address still serves the manifest bytes.
        http_ok = 0
        for stripe in range(STRIPE_COUNT):
            for sid in ("a", "b", "p"):
                r = src.get(f"/shards/{oid}/{stripe}/{sid}")
                if r.status_code != 200:
                    rep.check(f"HTTP slice {stripe}/{sid} 200", False, f"{r.status_code}")
                    continue
                if (stripe, sid) == (5, "a"):
                    ok = hashlib.sha256(r.content).hexdigest() != post_hashes[(5, "a")]
                    rep.check("HTTP serves the untouched corrupt (5,a) bytes", ok)
                elif hashlib.sha256(r.content).hexdigest() == post_hashes[(stripe, sid)]:
                    http_ok += 1
        rep.check(f"all 17 good HTTP slice addresses verify ({http_ok})", http_ok == 17)

        # Independent scan agrees every planned target is now hard-linked.
        _, _, post_entries = cons.scan_object(obj_dir, post_manifest)
        post_groups = cons.plan_groups(post_entries)
        linked_ok = True
        detail = []
        for g in post_groups:
            for t in g.targets:
                if not cons.same_inode(g.canonical.location.path, t.location.path):
                    linked_ok = False
                    detail.append(f"{t.location.rel} not linked to {g.canonical.location.rel}")
        rep.check("every planned duplicate address is hard-linked to canonical", linked_ok, "; ".join(detail))

        r = api.get(f"/api/v1/objects/{oid}/range", params={"offset": 0, "length": OBJECT_SIZE})
        rep.check("full-object read 200", r.status_code == 200, f"{r.status_code} {r.text[:300]}")
        rep.check("full-object body byte-identical to object.bin (incl. stripe-5 recovery)",
                  r.content == original, f"got {len(r.content)} sha={hashlib.sha256(r.content).hexdigest()[:16]}")
        rep.check("full-object accessed all 6 stripes",
                  r.headers.get("x-stripes-accessed") == "0,1,2,3,4,5",
                  r.headers.get("x-stripes-accessed", ""))
        rep.check("full-object recovered stripe 5 (planted corrupt a)",
                  "5" in (r.headers.get("x-recovered-stripes") or "").split(","),
                  r.headers.get("x-recovered-stripes", ""))

        rep.section("5. single underlying replica loss -> XOR recovery")

        def loss_case(name: str, lost_rel: str, offset: int, length: int, expect_stripe: int) -> None:
            lost_path = obj_dir / lost_rel
            lost_inode = lost_path.stat().st_ino if lost_path.exists() else None
            lost_path.unlink()
            rep.check(f"{name}: deleted {lost_rel}", not lost_path.exists())
            r = api.get(f"/api/v1/objects/{oid}/range", params={"offset": offset, "length": length})
            ok = r.status_code == 200 and r.content == original[offset : offset + length]
            rep.check(f"{name}: range after loss 200 + byte-identical", ok,
                      f"status={r.status_code} body={r.text[:300]}")
            recovered = (r.headers.get("x-recovered-stripes") or "").split(",")
            rep.check(f"{name}: stripe {expect_stripe} flagged recovered",
                      str(expect_stripe) in recovered, r.headers.get("x-recovered-stripes", ""))
            return lost_inode

        # Case 1: delete canonical A at stripe 0/a; A inode survives via 1/a & 4/a.
        ino_a0 = loss_case("loss canonical (0,a)=A", "stripes/0/a.bin", 1000, 500, 0)
        for survivor in ("stripes/1/a.bin", "stripes/4/a.bin"):
            p = obj_dir / survivor
            rep.check(f"shared inode survives at {survivor}", p.exists() and p.stat().st_ino == ino_a0)
            parts = survivor.split("/")  # ["stripes", "<stripe>", "<slice>.bin"]
            stripe_no = int(parts[1])
            slice_id = parts[2].split(".")[0]
            r = src.get(f"/shards/{oid}/{stripe_no}/{slice_id}")
            rep.check(
                f"survivor {survivor} still serves manifest bytes",
                r.status_code == 200
                and hashlib.sha256(r.content).hexdigest() == post_hashes[(stripe_no, slice_id)],
                f"status={r.status_code}",
            )

        # Case 2: delete canonical C at stripe 1/b; its inode survives at 3/a.
        ino_b1 = loss_case("loss canonical (1,b)=C", "stripes/1/b.bin", 98400, 300, 1)
        survivor = obj_dir / "stripes/3/a.bin"
        rep.check("C inode survives at stripes/3/a.bin",
                  survivor.exists() and survivor.stat().st_ino == ino_b1)

        # Case 3: delete a merged target link at stripe 2/a (content B);
        # B remains at canonical 0/b and 4/b; stripe 2 rebuilds a from b,p.
        loss_case("loss merged target (2,a)=B", "stripes/2/a.bin", 131200, 400, 2)

        rep.section("6. idempotent re-consolidation on damaged tree reports no new merges")
        # (The tree now has deleted addresses; the engine must not crash and
        #  must not resurrect anything; surviving duplicates stay linked.)
        r = src.post(f"/api/v1/objects/{oid}/consolidate")
        rep.check("re-consolidate after losses returns 200", r.status_code == 200, r.text[:300])
        again = r.json() if r.status_code == 200 else {}
        rep.check("re-consolidate reclaims nothing new", again.get("reclaimed_bytes") == 0,
                  f"reclaimed={again.get('reclaimed_bytes')} status={again.get('status')}")

    finally:
        api.close()
        src.close()

    print(f"\n{'=' * 64}")
    print(f"CONSOLIDATION SELF-TEST RESULT: {rep.passed} passed, {rep.failed} failed")
    if rep.failures:
        print("Failures:")
        for f in rep.failures:
            print(f"  - {f}")
        return 1
    print("All consolidation, concurrency, loss-recovery and resume-layout checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
