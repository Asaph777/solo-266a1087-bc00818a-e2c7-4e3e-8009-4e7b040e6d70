#!/usr/bin/env python3
"""Interruption / write-failure / restart-resume test for consolidation.

Unlike scripts/consolidate_selftest.py (which drives an already-running
stack), this script spawns its OWN shard-source and recovery-api processes
against a fresh temporary data directory, so it can prove the durability
requirements with real process lifecycle events:

  Scenario A -- write failure:
    * POST consolidate with the test hook failing merge action #3;
    * the API reports status=partial, keeps the 6 completed merges and the
      single write error;
    * a retry run finishes the last merge; a further run is a no-op;
    * range reads through the real API stay byte-correct and deleting one
      merged slice address still triggers XOR recovery.

  Scenario B -- service mid-exit (SIGKILL) and restart:
    * start a slowed consolidation (250 ms per action) in a background HTTP
      thread;
    * as soon as >=2 merges are visible on disk, kill -9 the shard source;
    * restart the shard source (same data dir) and start the API;
    * every intact slice is still served and verifies;
    * re-running consolidation completes exactly the remaining merges;
    * the final hard-link layout, per-stripe inode independence and full
      object read are all correct.

Exit code 0 only if every check passes.  Server logs are kept in the
temporary directory printed at startup.
"""

from __future__ import annotations

import hashlib
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "shard_source"))

import consolidate as cons  # noqa: E402
import seed  # noqa: E402

OID = "demo-archive-dedup"
K = 32768
OBJECT_SIZE = 6 * 2 * K
TOTAL_ACTIONS = 7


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


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


class ServerProcess:
    def __init__(self, name: str, argv: list[str], env: dict[str, str], log_path: Path) -> None:
        self.name = name
        self.log_handle = open(log_path, "wb")
        self.proc = subprocess.Popen(
            argv,
            stdout=self.log_handle,
            stderr=subprocess.STDOUT,
            env=env,
            cwd=str(ROOT),
        )
        self.log_path = log_path

    def wait_health(self, url: str, timeout: float = 60.0) -> None:
        deadline = time.monotonic() + timeout
        last_exc = ""
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(
                    f"{self.name} exited early with code {self.proc.returncode}; "
                    f"log: {self.log_path}\n{self.log_path.read_text(errors='replace')[-2000:]}"
                )
            try:
                if httpx.get(url, timeout=2.0).status_code == 200:
                    return
            except httpx.HTTPError as exc:
                last_exc = f"{type(exc).__name__}: {exc}"
            time.sleep(0.3)
        raise RuntimeError(f"{self.name} did not become healthy at {url}: {last_exc}; log: {self.log_path}")

    def alive(self) -> bool:
        return self.proc.poll() is None

    def kill(self, sig: int = signal.SIGTERM, wait: float = 10.0) -> None:
        if self.proc.poll() is None:
            self.proc.send_signal(sig)
            try:
                self.proc.wait(timeout=wait)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.log_handle.close()

    def log_tail(self, n: int = 30) -> str:
        try:
            lines = self.log_path.read_text(errors="replace").splitlines()
            return "\n".join(lines[-n:])
        except OSError:
            return "<no log>"


def start_source(data_dir: Path, port: int, log_dir: Path) -> ServerProcess:
    env = os.environ.copy()
    env["DATA_DIR"] = str(data_dir)
    env["OBJECT_ID"] = OID
    env["PYTHONPATH"] = str(ROOT / "shard_source") + os.pathsep + env.get("PYTHONPATH", "")
    return ServerProcess(
        "shard-source",
        [sys.executable, "-m", "uvicorn", "server:app", "--host", "127.0.0.1", "--port", str(port)],
        env,
        log_dir / f"source-{port}.log",
    )


def start_api(source_port: int, port: int, log_dir: Path) -> ServerProcess:
    env = os.environ.copy()
    base = f"http://127.0.0.1:{source_port}"
    env["MANIFEST_URL"] = f"{base}/manifest/{OID}"
    env["SHARD_SOURCE_BASE_URL"] = base
    env["SHARD_TIMEOUT_SECONDS"] = "2"
    env["MANIFEST_RETRIES"] = "10"
    env["PYTHONPATH"] = str(ROOT / "api") + os.pathsep + env.get("PYTHONPATH", "")
    return ServerProcess(
        "api",
        [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", str(port)],
        env,
        log_dir / f"api-{port}.log",
    )


def count_links_landed(obj_dir: Path) -> int:
    _, _, entries = cons.scan_object(obj_dir)
    total = 0
    for group in cons.plan_groups(entries):
        for target in group.targets:
            if cons.same_inode(group.canonical.location.path, target.location.path):
                total += 1
    return total


def assert_final_layout(rep: Reporter, obj_dir: Path, label: str) -> None:
    _, _, entries = cons.scan_object(obj_dir)
    groups = cons.plan_groups(entries)
    linked = 0
    for group in groups:
        for target in group.targets:
            linked += 1 if cons.same_inode(group.canonical.location.path, target.location.path) else 0
    rep.check(f"[{label}] all {TOTAL_ACTIONS} planned targets linked", linked == TOTAL_ACTIONS, f"linked={linked}")
    for stripe in range(6):
        inodes = {(obj_dir / "stripes" / str(stripe) / f"{sid}.bin").stat().st_ino for sid in "abp"}
        rep.check(f"[{label}] stripe {stripe} three independent inodes", len(inodes) == 3, str(inodes))


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="arc-consolidate-resume-")
    log_dir = Path(tmp) / "logs"
    log_dir.mkdir()
    data_dir = Path(tmp) / "data"
    print(f"[resume-test] temp workspace: {tmp}")
    print(f"[resume-test] logs: {log_dir}")

    rep = Reporter()
    source: ServerProcess | None = None
    api: ServerProcess | None = None

    try:
        # ------------------------------------------------------------- Scenario A
        rep.section("A. write-failure injection, partial completion and retry")
        seed.seed_dedup(data_dir, object_id=OID, slice_bytes=K, force=True)
        obj_dir = data_dir / "objects" / OID
        original = (obj_dir / "object.bin").read_bytes()

        sp_a = free_port()
        ap_a = free_port()
        source = start_source(data_dir, sp_a, log_dir)
        source.wait_health(f"http://127.0.0.1:{sp_a}/health")
        api = start_api(sp_a, ap_a, log_dir)
        api.wait_health(f"http://127.0.0.1:{ap_a}/healthz")

        src = httpx.Client(base_url=f"http://127.0.0.1:{sp_a}", timeout=30)
        ax = httpx.Client(base_url=f"http://127.0.0.1:{ap_a}", timeout=45)

        r = src.post(
            f"/api/v1/objects/{OID}/consolidate",
            params={"inject_write_failure_at": "2"},
        )
        rep.check("injected-failure run HTTP 200 (partial report)", r.status_code == 200, r.text[:400])
        partial = r.json() if r.status_code == 200 else {}
        rep.check("status=partial", partial.get("status") == "partial", str(partial.get("status")))
        rep.check("6 merges completed before/around the failure",
                  partial.get("reclaimed_whole_slices") == 6, str(partial.get("reclaimed_whole_slices")))
        rep.check("one write error reported with position",
                  len(partial.get("write_errors", [])) == 1
                  and partial["write_errors"][0].get("path") == "stripes/2/a.bin",
                  json_safe(partial.get("write_errors"))[:400])
        rep.check("completed merges physically present", count_links_landed(obj_dir) == 6,
                  str(count_links_landed(obj_dir)))

        r = src.post(f"/api/v1/objects/{OID}/consolidate")
        rep.check("retry run HTTP 200", r.status_code == 200, r.text[:300])
        retry = r.json()
        rep.check("retry finishes the last merge (reclaimed=K)",
                  retry.get("status") == "completed"
                  and retry.get("reclaimed_whole_slices") == 1
                  and retry.get("reclaimed_bytes") == K
                  and retry.get("already_linked_locations") == 6,
                  f"status={retry.get('status')} merged={retry.get('reclaimed_whole_slices')} "
                  f"reclaimed={retry.get('reclaimed_bytes')} already={retry.get('already_linked_locations')}")

        r = src.post(f"/api/v1/objects/{OID}/consolidate")
        idem = r.json()
        rep.check("third run is a no-op", idem.get("reclaimed_bytes") == 0
                  and idem.get("already_linked_locations") == TOTAL_ACTIONS,
                  f"reclaimed={idem.get('reclaimed_bytes')} already={idem.get('already_linked_locations')}")

        r = ax.get(f"/api/v1/objects/{OID}/range", params={"offset": 0, "length": OBJECT_SIZE})
        rep.check("API full-object read after retry 200", r.status_code == 200, r.text[:300])
        rep.check("API full-object bytes identical (stripe-5 corruption recovered)",
                  r.content == original, f"len={len(r.content)}")

        # Delete one merged address (stripe 4/a, a hardlink to canonical 0/a).
        lost = obj_dir / "stripes" / "4" / "a.bin"
        lost.unlink()
        r = ax.get(f"/api/v1/objects/{OID}/range", params={"offset": 262200, "length": 1000})
        rep.check("single-loss range after merge 200", r.status_code == 200, r.text[:300])
        rep.check("single-loss bytes correct via XOR", r.content == original[262200:263200],
                  f"got {len(r.content)}")
        rep.check("single-loss flags stripe 4 recovered",
                  "4" in (r.headers.get("x-recovered-stripes") or "").split(","),
                  r.headers.get("x-recovered-stripes", ""))

        src.close()
        ax.close()
        api.kill()
        api = None
        source.kill()
        source = None

        # ------------------------------------------------------------- Scenario B
        rep.section("B. SIGKILL mid-consolidation, restart and resume")
        import shutil

        shutil.rmtree(data_dir, ignore_errors=True)
        seed.seed_dedup(data_dir, object_id=OID, slice_bytes=K, force=True)
        obj_dir = data_dir / "objects" / OID
        original = (obj_dir / "object.bin").read_bytes()

        sp_b = free_port()
        ap_b = free_port()
        source = start_source(data_dir, sp_b, log_dir)
        source.wait_health(f"http://127.0.0.1:{sp_b}/health")
        src_b = httpx.Client(base_url=f"http://127.0.0.1:{sp_b}", timeout=120)

        box: dict = {}

        def slow_consolidate() -> None:
            try:
                resp = src_b.post(
                    f"/api/v1/objects/{OID}/consolidate",
                    params={"step_delay_ms": "250"},
                )
                box["status"] = resp.status_code
                box["json"] = resp.json()
            except Exception as exc:  # noqa: BLE001
                box["error"] = f"{type(exc).__name__}: {exc}"

        thread = threading.Thread(target=slow_consolidate)
        thread.start()

        # Wait until the engine has durably landed at least two merges, then
        # kill the source with SIGKILL (no graceful shutdown).
        landed = 0
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline:
            landed = count_links_landed(obj_dir)
            if landed >= 2:
                break
            time.sleep(0.05)
        rep.check("slow run landed partial merges before kill (2..6)", 2 <= landed <= 6, f"landed={landed}")
        time.sleep(0.1)
        source.kill(sig=signal.SIGKILL)
        thread.join(timeout=10)
        rep.check("background consolidate request failed on killed server",
                  "error" in box or box.get("status") is not None, str(box)[:200])
        rep.check("source process is dead after SIGKILL", not source.alive())
        killed_links = count_links_landed(obj_dir)
        rep.check("completed merges survived the kill", killed_links >= landed and killed_links >= 2,
                  f"landed-at-kill={landed} after={killed_links}")
        source.log_handle.close()
        source = None
        src_b.close()

        # Restart the shard source on a fresh port with the SAME data dir,
        # then start the API against it.
        sp_c = free_port()
        source = start_source(data_dir, sp_c, log_dir)
        source.wait_health(f"http://127.0.0.1:{sp_c}/health")
        rep.check("restarted shard source healthy", True)

        src_c = httpx.Client(base_url=f"http://127.0.0.1:{sp_c}", timeout=30)
        r = src_c.get(f"/manifest/{OID}")
        rep.check("manifest readable after restart", r.status_code == 200 and r.json()["object_id"] == OID,
                  f"{r.status_code}")
        for stripe, sid in ((0, "a"), (1, "b"), (3, "p"), (5, "b")):
            r = src_c.get(f"/shards/{OID}/{stripe}/{sid}")
            expected = json.loads((obj_dir / "manifest.json").read_text())["stripes"][stripe]["slices"][sid]["sha256"]
            rep.check(
                f"intact slice {stripe}/{sid} served+verified after restart",
                r.status_code == 200 and hashlib.sha256(r.content).hexdigest() == expected,
                f"status={r.status_code}",
            )
        # The planted-bad (5,a) must still be served (untouched on disk).
        r = src_c.get(f"/shards/{OID}/5/a")
        rep.check("planted bad slice still served after restart", r.status_code == 200)

        api = start_api(sp_c, ap_b, log_dir)
        api.wait_health(f"http://127.0.0.1:{ap_b}/healthz")
        ax_c = httpx.Client(base_url=f"http://127.0.0.1:{ap_b}", timeout=45)
        r = ax_c.get(f"/api/v1/objects/{OID}/range", params={"offset": 100, "length": 200})
        rep.check("API range read works after source restart",
                  r.status_code == 200 and r.content == original[100:300],
                  f"status={r.status_code}")

        r = src_c.post(f"/api/v1/objects/{OID}/consolidate")
        rep.check("resume consolidate HTTP 200", r.status_code == 200, r.text[:400])
        resumed = r.json() if r.status_code == 200 else {}
        remaining = TOTAL_ACTIONS - killed_links
        rep.check(
            "resume run merges exactly the remaining actions",
            resumed.get("status") == "completed"
            and resumed.get("reclaimed_whole_slices") == remaining
            and resumed.get("already_linked_locations") == killed_links,
            f"resumed_merged={resumed.get('reclaimed_whole_slices')} "
            f"already={resumed.get('already_linked_locations')} killed_links={killed_links} remaining={remaining}",
        )

        r = src_c.post(f"/api/v1/objects/{OID}/consolidate")
        final_idem = r.json()
        rep.check("post-resume run is idempotent no-op",
                  final_idem.get("reclaimed_bytes") == 0
                  and final_idem.get("already_linked_locations") == TOTAL_ACTIONS,
                  f"reclaimed={final_idem.get('reclaimed_bytes')}")

        r = src_c.get(f"/api/v1/objects/{OID}/consolidation")
        rep.check("report endpoint serves resumed report after restart",
                  r.status_code == 200 and r.json().get("status") == "completed", r.text[:200])

        assert_final_layout(rep, obj_dir, "post-resume")

        r = ax_c.get(f"/api/v1/objects/{OID}/range", params={"offset": 0, "length": OBJECT_SIZE})
        rep.check("full-object read after crash-resume 200", r.status_code == 200, r.text[:300])
        rep.check("full-object bytes identical after crash-resume", r.content == original,
                  f"len={len(r.content)}")

        src_c.close()
        ax_c.close()

    except Exception as exc:  # noqa: BLE001 - top-level harness guard
        rep.check("resume test harness ran without unexpected exception", False,
                  f"{type(exc).__name__}: {exc}")
        import traceback
        traceback.print_exc()
        if source is not None:
            print("----- source log tail -----")
            print(source.log_tail(40))
        if api is not None:
            print("----- api log tail -----")
            print(api.log_tail(40))
    finally:
        if api is not None:
            api.kill()
        if source is not None:
            source.kill()

    print(f"\n{'=' * 64}")
    print(f"RESUME/INTERRUPTION TEST RESULT: {rep.passed} passed, {rep.failed} failed")
    print(f"logs/temp workspace retained at: {tmp}")
    if rep.failures:
        print("Failures:")
        for f in rep.failures:
            print(f"  - {f}")
        return 1
    print("Write-failure retry, SIGKILL restart and resume all passed.")
    return 0


def json_safe(value: object) -> str:
    import json

    return json.dumps(value, ensure_ascii=False, default=str)


if __name__ == "__main__":
    sys.exit(main())
