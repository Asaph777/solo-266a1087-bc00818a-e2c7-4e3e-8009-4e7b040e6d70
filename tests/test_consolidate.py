"""Unit tests for the cross-stripe consolidation engine.

These run entirely against temporary on-disk object trees (no HTTP server)
and cover the safety rules from the task:

* only length + SHA-256 manifest-verified whole slices are merged;
* bad / truncated / missing slice positions are reported and untouched;
* duplicate content inside one stripe is never collapsed into one inode
  (the three slices of a stripe keep independent underlying copies);
* cross-stripe duplicates become hard links to one canonical replica and
  the reported reclaim equals the replicas actually eliminated;
* runs are idempotent and resumable after write failures / hard stops.
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "api"))
sys.path.insert(0, str(ROOT / "shard_source"))

import consolidate as cons  # noqa: E402
import seed  # noqa: E402
from app.stripe import sha256_hex, xor_bytes  # noqa: E402


def build_dedup_tree(tmp: Path, k: int = 128, force: bool = True) -> Path:
    data_dir = tmp / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    seed.seed_dedup(data_dir, object_id="demo-archive-dedup", slice_bytes=k, force=force)
    return data_dir / "objects" / "demo-archive-dedup"


def write_custom_object(root: Path, stripe_slices: dict[int, dict[str, bytes]]) -> None:
    """Write a minimal valid 2+1 manifest + slice tree for ad-hoc cases."""
    root.mkdir(parents=True, exist_ok=True)
    k = len(next(iter(next(iter(stripe_slices.values())).values())))
    entries = []
    for stripe in sorted(stripe_slices):
        slices = stripe_slices[stripe]
        sdir = root / "stripes" / str(stripe)
        sdir.mkdir(parents=True, exist_ok=True)
        entry_slices: dict[str, dict[str, str]] = {}
        for sid in ("a", "b", "p"):
            payload = slices[sid]
            assert len(payload) == k
            (sdir / f"{sid}.bin").write_bytes(payload)
            entry_slices[sid] = {"sha256": sha256_hex(payload)}
        entries.append({"stripe": stripe, "slices": entry_slices})
    manifest = {
        "version": 1,
        "encoding": "xor-2data+1parity",
        "object_id": "custom",
        "object_size": 2 * k * len(stripe_slices),
        "slice_bytes": k,
        "stripe_data_bytes": 2 * k,
        "stripe_count": len(stripe_slices),
        "stripes": entries,
    }
    (root / "manifest.json").write_text(json.dumps(manifest))


class DedupSamplePlanTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.root = build_dedup_tree(self.tmp, k=128)
        self.k = 128

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_scan_finds_planted_bad_position(self) -> None:
        _, k, entries = cons.scan_object(self.root)
        self.assertEqual(k, self.k)
        self.assertEqual(len(entries), 18)
        bad = [e for e in entries if not e.ok]
        self.assertEqual(len(bad), 1)
        self.assertEqual((bad[0].location.stripe, bad[0].location.slice_id), (5, "a"))
        self.assertIn("sha256 mismatch", bad[0].error or "")

    def test_plan_has_seven_cross_stripe_actions(self) -> None:
        _, _, entries = cons.scan_object(self.root)
        groups = cons.plan_groups(entries)
        action_count = sum(g.action_count for g in groups)
        self.assertEqual(action_count, 7)
        self.assertEqual(sum(1 for g in groups if g.action_count > 0), 5)
        # The triple-A group (0/a, 1/a, 4/a) merges two targets.
        a_group = next(g for g in groups if g.canonical.location.ref()["path"] == "stripes/0/a.bin")
        self.assertEqual(
            [(t.location.stripe, t.location.slice_id) for t in a_group.targets],
            [(1, "a"), (4, "a")],
        )

    def test_dry_run_plans_but_writes_nothing(self) -> None:
        manifest_before = (self.root / "manifest.json").read_bytes()
        inos_before = {
            str(p.relative_to(self.root)): p.stat().st_ino
            for p in (self.root / "stripes").rglob("*.bin")
        }
        report = cons.consolidate_object(self.root, dry_run=True)
        self.assertEqual(report["status"], "planned")
        self.assertEqual(report["planned_reclaimed_bytes"], 7 * self.k)
        self.assertEqual(report["reclaimed_bytes"], 0)
        self.assertFalse((self.root / ".consolidation").exists())
        inos_after = {
            str(p.relative_to(self.root)): p.stat().st_ino
            for p in (self.root / "stripes").rglob("*.bin")
        }
        self.assertEqual(inos_before, inos_after)
        self.assertEqual((self.root / "manifest.json").read_bytes(), manifest_before)


class ConsolidationExecutionTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.root = build_dedup_tree(self.tmp, k=128)
        self.k = 128
        self.manifest_before = (self.root / "manifest.json").read_bytes()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _assert_stripe_inodes_independent(self, root: Path, stripe_count: int) -> None:
        for stripe in range(stripe_count):
            inodes = {
                (root / "stripes" / str(stripe) / f"{sid}.bin").stat().st_ino
                for sid in ("a", "b", "p")
            }
            self.assertEqual(len(inodes), 3, f"stripe {stripe} slices share an inode")

    def test_full_run_reclaims_exact_replicas_and_is_idempotent(self) -> None:
        report = cons.consolidate_object(self.root, "demo-archive-dedup")
        self.assertEqual(report["status"], "completed")
        self.assertEqual(report["reclaimed_whole_slices"], 7)
        self.assertEqual(report["reclaimed_bytes"], 7 * self.k)
        # Physical distinct-inode footprint drops by exactly the same amount.
        self.assertEqual(report["physical_reduction_bytes"], 7 * self.k)
        self.assertEqual(report["write_errors"], [])
        self.assertEqual(len(report["skipped_bad_slices"]), 1)
        self.assertEqual(
            report["skipped_bad_slices"][0]["stripe"], 5
        )
        self.assertEqual(report["skipped_bad_slices"][0]["slice"], "a")

        # Manifest and every address remain; manifest bytes are untouched.
        self.assertEqual((self.root / "manifest.json").read_bytes(), self.manifest_before)
        for stripe in range(6):
            for sid in ("a", "b", "p"):
                self.assertTrue((self.root / "stripes" / str(stripe) / f"{sid}.bin").is_file())

        # Each stripe's three slices remain independent underlying copies.
        self._assert_stripe_inodes_independent(self.root, 6)

        # Designed cross-stripe sharing is in place.
        stat = lambda s, sid: (self.root / "stripes" / str(s) / f"{sid}.bin").stat().st_ino
        self.assertEqual(stat(0, "a"), stat(1, "a"))
        self.assertEqual(stat(0, "a"), stat(4, "a"))
        self.assertEqual(stat(0, "b"), stat(2, "a"))
        self.assertEqual(stat(0, "b"), stat(4, "b"))
        self.assertEqual(stat(1, "b"), stat(3, "a"))
        self.assertEqual(stat(2, "b"), stat(3, "b"))
        self.assertEqual(stat(0, "p"), stat(4, "p"))

        # Journal was written for observability/resume.
        self.assertTrue((self.root / ".consolidation" / "state.json").is_file())

        # Second run: everything already linked -> zero additional reclaim.
        again = cons.consolidate_object(self.root, "demo-archive-dedup")
        self.assertEqual(again["status"], "completed")
        self.assertEqual(again["reclaimed_bytes"], 0)
        self.assertEqual(again["reclaimed_whole_slices"], 0)
        self.assertEqual(again["already_linked_locations"], 7)

    def test_write_failure_is_partial_and_retry_finishes(self) -> None:
        report = cons.consolidate_object(self.root, inject_write_failure_at=2)
        self.assertEqual(report["status"], "partial")
        self.assertEqual(report["reclaimed_whole_slices"], 6)
        self.assertEqual(report["reclaimed_bytes"], 6 * self.k)
        self.assertEqual(len(report["write_errors"]), 1)
        self.assertIn("injected write failure", report["write_errors"][0]["error"])
        failed_path = self.root / report["write_errors"][0]["path"]
        # The failed target is still a normal independent file (old content).
        self.assertTrue(failed_path.is_file())

        retry = cons.consolidate_object(self.root)
        self.assertEqual(retry["status"], "completed")
        self.assertEqual(retry["reclaimed_whole_slices"], 1)
        self.assertEqual(retry["reclaimed_bytes"], self.k)
        self.assertEqual(retry["already_linked_locations"], 6)
        self.assertEqual(retry["write_errors"], [])
        self._assert_stripe_inodes_independent(self.root, 6)

    def test_hard_stop_after_two_merges_then_resume(self) -> None:
        with self.assertRaises(cons.ConsolidationInterrupted):
            cons.consolidate_object(self.root, max_merge_actions=2)

        _, _, entries = cons.scan_object(self.root)
        linked = sum(
            1
            for g in cons.plan_groups(entries)
            for t in g.targets
            if cons.same_inode(g.canonical.location.path, t.location.path)
        )
        self.assertEqual(linked, 2)

        resumed = cons.consolidate_object(self.root)
        self.assertEqual(resumed["status"], "completed")
        self.assertEqual(resumed["reclaimed_whole_slices"], 5)
        self.assertEqual(resumed["already_linked_locations"], 2)
        self.assertEqual(resumed["reclaimed_bytes"], 5 * self.k)
        self._assert_stripe_inodes_independent(self.root, 6)

    def test_stale_temp_files_are_cleaned_on_next_run(self) -> None:
        # Simulate a killed process leaving a temp hard-link name.
        stale = self.root / "stripes" / "1" / ".a.bin.clink-999999-0"
        os.link(self.root / "stripes" / "0" / "a.bin", stale)
        removed = cons.cleanup_stale_temps(self.root)
        self.assertTrue(any("clink" in p for p in removed))
        self.assertFalse(stale.exists())


class IndependenceAdversarialTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.root = self.tmp / "obj"
        self.k = 64
        self.x_block = bytes((i * 7 + 1) & 0xFF for i in range(self.k))
        self.y_block = bytes((i * 13 + 5) & 0xFF for i in range(self.k))
        p_xy = xor_bytes(self.x_block, self.y_block)
        zero = b"\x00" * self.k
        # Stripe 0 has a == b == X (degenerate duplicate inside one stripe);
        # stripe 1 reuses X as its a (legitimate cross-stripe duplicate).
        write_custom_object(
            self.root,
            {
                0: {"a": self.x_block, "b": self.x_block, "p": zero},
                1: {"a": self.x_block, "b": self.y_block, "p": p_xy},
            },
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_intra_stripe_duplicate_kept_independent(self) -> None:
        _, _, entries = cons.scan_object(self.root)
        groups = cons.plan_groups(entries)
        x_group = next(g for g in groups if g.digest == sha256_hex(self.x_block))
        # Only the stripe-1 occurrence is a merge target; stripe-0/b is
        # deliberately excluded to preserve per-stripe replica independence.
        target_refs = [t.location.ref() for t in x_group.targets]
        self.assertEqual(target_refs, [{"stripe": 1, "slice": "a", "path": "stripes/1/a.bin"}])
        self.assertEqual(
            [e.location.ref() for e in x_group.intra_stripe_skipped],
            [{"stripe": 0, "slice": "b", "path": "stripes/0/b.bin"}],
        )

        report = cons.consolidate_object(self.root)
        self.assertEqual(report["status"], "completed")
        self.assertEqual(report["reclaimed_bytes"], self.k)
        self.assertTrue(
            any(s["stripe"] == 0 and s["slice"] == "b" for s in report["skipped_intra_stripe"])
        )

        ino_a0 = (self.root / "stripes/0/a.bin").stat().st_ino
        ino_b0 = (self.root / "stripes/0/b.bin").stat().st_ino
        ino_p0 = (self.root / "stripes/0/p.bin").stat().st_ino
        self.assertEqual(len({ino_a0, ino_b0, ino_p0}), 3)
        # Cross-stripe merge still happened: stripe 1/a shares stripe 0/a.
        self.assertEqual((self.root / "stripes/1/a.bin").stat().st_ino, ino_a0)
        # The intra-stripe twin remains an independent copy with correct bytes.
        self.assertEqual((self.root / "stripes/0/b.bin").read_bytes(), self.x_block)


class BadSliceTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.root = build_dedup_tree(self.tmp, k=128)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_truncated_slice_skipped_and_its_group_not_merged(self) -> None:
        target = self.root / "stripes" / "3" / "a.bin"
        good = target.read_bytes()
        target.write_bytes(good[: 128 - 10])  # length 118 vs manifest 128

        report = cons.consolidate_object(self.root)
        bad_positions = {(b["stripe"], b["slice"]) for b in report["skipped_bad_slices"]}
        # The planted (5,a) digest bad slice plus the newly truncated (3,a).
        self.assertIn((3, "a"), bad_positions)
        self.assertIn((5, "a"), bad_positions)
        truncated = next(b for b in report["skipped_bad_slices"] if (b["stripe"], b["slice"]) == (3, "a"))
        self.assertIn("length mismatch", truncated["reason"])
        # Group C (1/b == 3/a) loses its duplicate participant: 6 actions.
        self.assertEqual(report["merge_actions_planned"], 6)
        self.assertEqual(report["reclaimed_whole_slices"], 6)
        # Bad file was never modified/deleted by consolidation.
        self.assertEqual(target.read_bytes(), good[:118])


if __name__ == "__main__":
    unittest.main(verbosity=2)
