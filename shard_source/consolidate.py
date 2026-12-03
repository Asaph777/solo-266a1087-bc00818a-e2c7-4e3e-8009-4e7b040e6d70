"""Cross-stripe whole-slice deduplication ("consolidation") engine.

The archive store keeps every stripe as three equal-length slices
(``a`` / ``b`` / ``p``) with SHA-256 digests in ``manifest.json``.  When the
disk fills up the operator runs consolidation for one object: slices that are
*byte-identical* but live in **different stripes** are merged onto a single
underlying replica via atomic hard-link swaps.

Hard rules enforced here
------------------------

1. **Manifest is the trust anchor and is never rewritten.**  ``manifest.json``
   stays byte-for-byte unchanged and every slice address
   (``stripes/<stripe>/<slice>.bin`` on disk, ``GET /shards/...`` over HTTP)
   keeps working and serving the same verified bytes.
2. **Only whole slices that match the manifest in BOTH length and SHA-256
   participate.**  Missing / truncated / digest-mismatching slices are
   skipped and reported as bad positions; they are never linked or deleted.
3. **The three slices of one stripe keep independent underlying copies.**
   A digest group links at most one location of any single stripe to the
   shared inode.  If the same content appears twice inside one stripe (a
   degenerate ``a == b`` case), the second intra-stripe location is left as
   its own file and reported under ``skipped_intra_stripe``.  Losing one
   slice copy of a healthy stripe therefore still leaves the other two
   independent replicas for XOR recovery.
4. **Every mutation is atomic and the run is idempotent / resumable.**
   A target path is replaced by ``os.replace`` of a freshly created hard link
   (or a durable copy on filesystems without hard links).  A crash or write
   failure leaves either the old complete file or the new complete link; stale
   temporary names are cleaned on the next run.  Re-running scans inode
   identity, skips already-merged addresses and only charges bytes for the
   replicas actually eliminated *during this run*.

The module is deliberately standard-library only and has no FastAPI/HTTP
dependency so the same engine is exercised by unit tests and the shard
source endpoint.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import shutil
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

SLICE_IDS: tuple[str, ...] = ("a", "b", "p")
SLICE_ORDER: dict[str, int] = {"a": 0, "b": 1, "p": 2}

STATE_DIRNAME = ".consolidation"
STATE_FILENAME = "state.json"
TEMP_PREFIX = ".clink-"


class ConsolidationError(Exception):
    """The object cannot be consolidated (e.g. missing/invalid manifest)."""


class ConsolidationInterrupted(Exception):
    """Raised by the test-only ``max_merge_actions`` stop hook."""


# ---------------------------------------------------------------------------
# Manifest / scanning
# ---------------------------------------------------------------------------


def load_manifest(object_dir: Path) -> dict[str, Any]:
    manifest_path = object_dir / "manifest.json"
    if not manifest_path.is_file():
        raise ConsolidationError(f"manifest not found: {manifest_path}")
    try:
        payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ConsolidationError(f"manifest unreadable at {manifest_path}: {exc}") from exc
    if not isinstance(payload, dict):
        raise ConsolidationError(f"manifest at {manifest_path} is not a JSON object")
    return payload


def manifest_slice_specs(
    manifest: dict[str, Any],
) -> tuple[int, list[tuple[int, str, str]]]:
    """Return ``(slice_bytes, [(stripe, slice_id, expected_sha256), ...])``."""
    try:
        slice_bytes = int(manifest["slice_bytes"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ConsolidationError("manifest missing integer slice_bytes") from exc
    if slice_bytes <= 0:
        raise ConsolidationError(f"manifest slice_bytes must be positive, got {slice_bytes}")

    specs: list[tuple[int, str, str]] = []
    for entry in manifest.get("stripes", []):
        try:
            stripe = int(entry["stripe"])
            slices = entry["slices"]
        except (KeyError, TypeError, ValueError) as exc:
            raise ConsolidationError(f"malformed manifest stripe entry: {entry!r}") from exc
        for slice_id in SLICE_IDS:
            try:
                entry_digest = slices[slice_id]
            except (KeyError, TypeError) as exc:
                raise ConsolidationError(
                    f"manifest stripe {stripe} missing slice {slice_id!r}"
                ) from exc
            if isinstance(entry_digest, dict):
                digest = entry_digest.get("sha256")
            else:
                digest = entry_digest
            if not (isinstance(digest, str) and len(digest) == 64):
                raise ConsolidationError(
                    f"manifest stripe {stripe} slice {slice_id} has bad sha256 entry"
                )
            specs.append((stripe, slice_id, digest))
    if not specs:
        raise ConsolidationError("manifest contains no stripe/slice entries")
    return slice_bytes, specs


def hash_file(path: Path, chunk_size: int = 1 << 20) -> tuple[int, str]:
    """Return ``(size, sha256_hex)`` for a file, streamed in chunks."""
    digest = hashlib.sha256()
    size = 0
    with open(path, "rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
            size += len(chunk)
    return size, digest.hexdigest()


@dataclass(frozen=True)
class SliceLocation:
    stripe: int
    slice_id: str
    path: Path
    rel: str

    def ref(self) -> dict[str, Any]:
        return {"stripe": self.stripe, "slice": self.slice_id, "path": self.rel}


@dataclass
class SliceScan:
    location: SliceLocation
    expected_size: int
    expected_sha256: str
    exists: bool = False
    is_file: bool = False
    size: int | None = None
    sha256: str | None = None
    dev: int | None = None
    ino: int | None = None
    ok: bool = False
    error: str | None = None

    def bad_view(self) -> dict[str, Any]:
        return {
            "stripe": self.location.stripe,
            "slice": self.location.slice_id,
            "path": self.location.rel,
            "exists": self.exists,
            "is_file": self.is_file,
            "size": self.size,
            "expected_size": self.expected_size,
            "sha256": self.sha256,
            "expected_sha256": self.expected_sha256,
            "reason": self.error,
        }


def scan_object(
    object_dir: Path,
    manifest: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], int, list[SliceScan]]:
    """Verify every manifest slice address on disk against length + digest."""
    manifest = manifest if manifest is not None else load_manifest(object_dir)
    slice_bytes, specs = manifest_slice_specs(manifest)
    entries: list[SliceScan] = []

    for stripe, slice_id, expected_sha in specs:
        rel = f"stripes/{stripe}/{slice_id}.bin"
        path = object_dir / rel
        scan = SliceScan(
            location=SliceLocation(stripe, slice_id, path, rel),
            expected_size=slice_bytes,
            expected_sha256=expected_sha,
        )
        try:
            stat = path.stat()
        except FileNotFoundError:
            scan.error = "missing slice file"
            entries.append(scan)
            continue
        except OSError as exc:
            scan.error = f"stat failed: {type(exc).__name__}: {exc}"
            entries.append(scan)
            continue

        scan.exists = True
        scan.dev = stat.st_dev
        scan.ino = stat.st_ino
        scan.is_file = path.is_file()
        if not scan.is_file:
            scan.error = "slice address is not a regular file"
            entries.append(scan)
            continue

        try:
            size, digest = hash_file(path)
        except OSError as exc:
            scan.error = f"unreadable: {type(exc).__name__}: {exc}"
            entries.append(scan)
            continue

        scan.size = size
        scan.sha256 = digest
        problems: list[str] = []
        if size != slice_bytes:
            problems.append(
                f"length mismatch: received {size} bytes, manifest slice_bytes={slice_bytes}"
            )
        if digest != expected_sha:
            problems.append(
                "sha256 mismatch: received "
                f"{digest[:16]}... expected {expected_sha[:16]}..."
            )
        if problems:
            scan.error = "; ".join(problems)
        else:
            scan.ok = True
        entries.append(scan)

    return manifest, slice_bytes, entries


def distinct_inode_bytes(entries: list[SliceScan]) -> int:
    """Sum logical sizes once per distinct ``(device, inode)`` slice inode.

    Hard-linked duplicate addresses share an inode and are counted once, so
    this is the actual distinct slice-content footprint of the address tree.
    """
    seen: set[tuple[int, int]] = set()
    total = 0
    for entry in entries:
        if entry.dev is None or entry.ino is None or entry.size is None:
            continue
        key = (entry.dev, entry.ino)
        if key in seen:
            continue
        seen.add(key)
        total += entry.size
    return total


def same_inode(path_a: Path, path_b: Path) -> bool:
    try:
        stat_a = path_a.stat()
        stat_b = path_b.stat()
    except OSError:
        return False
    return (stat_a.st_dev, stat_a.st_ino) == (stat_b.st_dev, stat_b.st_ino)


# ---------------------------------------------------------------------------
# Planning
# ---------------------------------------------------------------------------


@dataclass
class MergeGroup:
    digest: str
    size: int
    members: list[SliceScan]
    participants: list[SliceScan]
    intra_stripe_skipped: list[SliceScan] = field(default_factory=list)

    @property
    def canonical(self) -> SliceScan:
        return self.participants[0]

    @property
    def targets(self) -> list[SliceScan]:
        return self.participants[1:]

    @property
    def action_count(self) -> int:
        return len(self.targets)


def plan_groups(entries: list[SliceScan]) -> list[MergeGroup]:
    """Group verified slices by digest and apply the stripe-independence rule.

    For each identical-content group, locations are ordered by
    ``(stripe, slice order)`` and only the first location *per stripe* is a
    merge participant.  The first participant is the canonical replica that
    the other participant addresses are hard-linked to.  Same-stripe
    duplicates are left untouched.
    """
    by_digest: dict[str, list[SliceScan]] = {}
    for entry in entries:
        if entry.ok and entry.sha256 is not None:
            by_digest.setdefault(entry.sha256, []).append(entry)

    groups: list[MergeGroup] = []
    for digest, members in by_digest.items():
        if len(members) < 2:
            continue
        members.sort(
            key=lambda e: (e.location.stripe, SLICE_ORDER.get(e.location.slice_id, 99))
        )
        seen_stripes: set[int] = set()
        participants: list[SliceScan] = []
        intra_skipped: list[SliceScan] = []
        for entry in members:
            if entry.location.stripe in seen_stripes:
                intra_skipped.append(entry)
                continue
            seen_stripes.add(entry.location.stripe)
            participants.append(entry)
        if len(participants) < 2:
            # The only duplicates are inside a single stripe: must not merge.
            groups.append(
                MergeGroup(
                    digest=digest,
                    size=members[0].expected_size,
                    members=members,
                    participants=participants,
                    intra_stripe_skipped=intra_skipped,
                )
            )
            continue
        groups.append(
            MergeGroup(
                digest=digest,
                size=members[0].expected_size,
                members=members,
                participants=participants,
                intra_stripe_skipped=intra_skipped,
            )
        )
    # Stable order: canonical stripe/slice, then digest.
    groups.sort(
        key=lambda g: (
            g.canonical.location.stripe,
            SLICE_ORDER.get(g.canonical.location.slice_id, 99),
            g.digest,
        )
    )
    return groups


# ---------------------------------------------------------------------------
# Atomic filesystem mutations
# ---------------------------------------------------------------------------


def _fsync_directory(path: Path) -> None:
    """Best-effort fsync of a directory so a rename/link is durable."""
    try:
        flags = os.O_RDONLY
        if hasattr(os, "O_DIRECTORY"):
            flags |= os.O_DIRECTORY
        handle = os.open(path, flags)
        try:
            os.fsync(handle)
        finally:
            os.close(handle)
    except OSError:
        # Some filesystems (or sandboxed mounts) do not support dir fsync;
        # the atomic rename itself still gives crash-safe name semantics.
        pass


def _atomic_link_replace(
    source: Path, destination: Path, counter: int
) -> tuple[Path, str]:
    """Atomically make ``destination`` a link to ``source``'s bytes.

    A temporary hard link (same directory => same filesystem) is renamed over
    the destination, so readers always observe either the old complete file
    or the new complete link.  Falls back to a durable copy+rename where
    hard links are unavailable.  Returns ``(temp_path, "hardlink"|"copy")``.
    """
    tmp = destination.parent / f".{destination.name}{TEMP_PREFIX}{os.getpid()}-{counter}"
    mode = "hardlink"
    try:
        try:
            os.link(source, tmp)
        except OSError:
            # Filesystem does not support hard links (or the link is refused):
            # materialise a private copy and atomically publish it.
            mode = "copy"
            with open(source, "rb") as src, open(tmp, "wb") as dst:
                shutil.copyfileobj(src, dst, length=1 << 20)
                dst.flush()
                os.fsync(dst.fileno())
            _fsync_directory(destination.parent)
        os.replace(tmp, destination)
        _fsync_directory(destination.parent)
        return tmp, mode
    except OSError:
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise


def cleanup_stale_temps(object_dir: Path) -> list[str]:
    """Remove leftover ``.<slice>.bin.clink-*`` names from a killed run."""
    removed: list[str] = []
    stripes_dir = object_dir / "stripes"
    if not stripes_dir.is_dir():
        return removed
    for tmp in stripes_dir.rglob(f".*{TEMP_PREFIX}*"):
        try:
            if tmp.is_file() or tmp.is_symlink():
                tmp.unlink()
                removed.append(str(tmp))
        except OSError:
            pass
    return removed


def _write_state(object_dir: Path, report: dict[str, Any]) -> None:
    state_dir = object_dir / STATE_DIRNAME
    state_dir.mkdir(parents=True, exist_ok=True)
    state_path = state_dir / STATE_FILENAME
    tmp = state_dir / f".{STATE_FILENAME}.tmp-{os.getpid()}"
    payload = json.dumps(report, indent=2, sort_keys=True, ensure_ascii=False)
    tmp.write_text(payload + "\n", encoding="utf-8")
    os.replace(tmp, state_path)
    _fsync_directory(state_dir)


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------

ProgressHook = Callable[[str, dict[str, Any]], None]


def consolidate_object(
    object_dir: Path | str,
    object_id: str | None = None,
    *,
    dry_run: bool = False,
    step_delay_ms: int = 0,
    inject_write_failure_at: int | None = None,
    max_merge_actions: int | None = None,
    progress: ProgressHook | None = None,
) -> dict[str, Any]:
    """Scan, plan and (unless ``dry_run``) execute consolidation for one object.

    Returns a JSON-serializable report.  The function is idempotent: calling
    it again after a completed or interrupted run only merges addresses that
    are not yet linked to their canonical replica.
    """
    object_dir = Path(object_dir)
    started = time.monotonic()
    manifest = load_manifest(object_dir)
    oid = object_id or str(manifest.get("object_id") or object_dir.name)
    slice_bytes, specs = manifest_slice_specs(manifest)
    stripe_count = int(manifest.get("stripe_count") or (max((s for s, _, _ in specs), default=-1) + 1))

    cleanup_stale = cleanup_stale_temps(object_dir)

    _, k, entries = scan_object(object_dir, manifest)
    groups = plan_groups(entries)
    bad_entries = [e for e in entries if not e.ok]

    before_bytes = distinct_inode_bytes(entries)
    planned_actions = sum(g.action_count for g in groups if g.action_count > 0)
    planned_reclaimed = planned_actions * k

    report: dict[str, Any] = {
        "object_id": oid,
        "mode": "dry_run" if dry_run else "consolidate",
        "status": "completed",
        "object_dir": str(object_dir),
        "slice_bytes": k,
        "stripe_count": stripe_count,
        "scanned_slices": len(entries),
        "verified_slices": len(entries) - len(bad_entries),
        "bad_slice_count": len(bad_entries),
        "duplicate_digest_groups": sum(1 for g in groups if len(g.members) >= 2),
        "merge_groups": sum(1 for g in groups if g.action_count > 0),
        "merge_actions_planned": planned_actions,
        "planned_reclaimed_bytes": planned_reclaimed,
        "reclaimed_bytes": 0,
        "bytes_reclaimed": 0,
        "actual_reduced_bytes": 0,
        "reclaimed_whole_slices": 0,
        "already_linked_locations": 0,
        "physical_distinct_bytes_before": before_bytes,
        "physical_distinct_bytes_after": before_bytes,
        "physical_reduction_bytes": 0,
        "skipped_bad_slices": [e.bad_view() for e in bad_entries],
        "skipped": [e.bad_view() for e in bad_entries],
        "skipped_intra_stripe": [
            {
                **e.location.ref(),
                "sha256": e.sha256,
                "reason": (
                    "same digest as another slice of the same stripe; kept as an "
                    "independent underlying copy to preserve 2-of-3 recovery"
                ),
            }
            for g in groups
            for e in g.intra_stripe_skipped
        ],
        "groups": [],
        "write_errors": [],
        "stale_temp_files_removed": cleanup_stale,
        "link_modes": {"hardlink": 0, "copy": 0},
        "step_delay_ms": step_delay_ms,
        "injected_write_failure_at": inject_write_failure_at,
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "elapsed_ms": 0,
    }

    group_views: list[dict[str, Any]] = []
    for group in groups:
        view = {
            "sha256": group.digest,
            "size": group.size,
            "member_count": len(group.members),
            "participant_count": len(group.participants),
            "canonical": group.canonical.location.ref(),
            "planned_targets": [t.location.ref() for t in group.targets],
            "merged": [],
            "already_linked": [],
            "intra_stripe_skipped": [e.location.ref() for e in group.intra_stripe_skipped],
            "reclaimed_bytes": 0,
        }
        group_views.append(view)
    report["groups"] = group_views

    if dry_run:
        report["status"] = "planned"
        report["elapsed_ms"] = int((time.monotonic() - started) * 1000)
        report["message"] = (
            f"dry run: {planned_actions} whole-slice merge action(s) would reduce "
            f"{planned_reclaimed} byte(s); {len(bad_entries)} bad slice location(s) skipped"
        )
        return report

    # ------------------------------------------------------------------ execute
    action_index = 0
    global_reclaimed = 0
    global_merged = 0
    global_already = 0
    interrupted = False

    for group, view in zip(groups, group_views):
        if group.action_count == 0:
            continue
        canonical_path = group.canonical.location.path

        for target in group.targets:
            if max_merge_actions is not None and global_merged >= max_merge_actions:
                interrupted = True
                break

            # Already merged by a previous (possibly interrupted) run?
            if same_inode(canonical_path, target.location.path):
                view["already_linked"].append(target.location.ref())
                global_already += 1
                report["already_linked_locations"] = global_already
                action_index += 1
                if step_delay_ms:
                    time.sleep(step_delay_ms / 1000.0)
                continue

            action_context = {
                "group_sha256": group.digest,
                "canonical": group.canonical.location.ref(),
                "target": target.location.ref(),
                "action_index": action_index,
            }
            try:
                if inject_write_failure_at is not None and action_index == inject_write_failure_at:
                    raise OSError(
                        f"injected write failure at action {action_index} "
                        f"(test hook; target {target.location.rel})"
                    )
                _tmp, link_mode = _atomic_link_replace(
                    canonical_path, target.location.path, action_index
                )
            except OSError as exc:
                error = {
                    **target.location.ref(),
                    "action_index": action_index,
                    "error": f"{type(exc).__name__}: {exc}",
                }
                report["write_errors"].append(error)
                view.setdefault("errors", []).append(error)
                if progress is not None:
                    progress("write_error", action_context | {"error": error["error"]})
            else:
                merged_entry = target.location.ref()
                merged_entry["link_mode"] = link_mode
                view["merged"].append(merged_entry)
                report["link_modes"][link_mode] = report["link_modes"].get(link_mode, 0) + 1
                view["reclaimed_bytes"] += k
                global_reclaimed += k
                global_merged += 1
                report["reclaimed_bytes"] = global_reclaimed
                report["bytes_reclaimed"] = global_reclaimed
                report["actual_reduced_bytes"] = global_reclaimed
                report["reclaimed_whole_slices"] = global_merged
                if progress is not None:
                    progress("merged", action_context)
            finally:
                action_index += 1
                if step_delay_ms:
                    time.sleep(step_delay_ms / 1000.0)

        # Group views are the same objects as report["groups"] and were
        # mutated in place; persist a journal after every group so a killed
        # process leaves an audit trail (the FS layout is the real source of
        # truth for resumability).
        report["elapsed_ms"] = int((time.monotonic() - started) * 1000)
        try:
            _write_state(object_dir, report)
        except OSError as exc:
            report.setdefault("journal_errors", []).append(
                f"{type(exc).__name__}: {exc}"
            )

        if interrupted:
            break

    after_entries = scan_object(object_dir)[2]
    after_bytes = distinct_inode_bytes(after_entries)
    report["physical_distinct_bytes_after"] = after_bytes
    report["physical_reduction_bytes"] = before_bytes - after_bytes
    report["elapsed_ms"] = int((time.monotonic() - started) * 1000)

    if interrupted:
        report["status"] = "interrupted"
        report["message"] = (
            f"stopped after {global_merged} merge(s) by test hook; "
            "completed merges are durable and a re-run continues"
        )
        _write_state_best_effort(object_dir, report)
        raise ConsolidationInterrupted(report["message"])

    if report["write_errors"]:
        report["status"] = "partial"
        report["message"] = (
            f"consolidation completed with {len(report['write_errors'])} write "
            f"error(s); {global_merged} slice replica(s) merged this run; "
            "re-run the request to retry the failed addresses"
        )
    else:
        report["status"] = "completed"
        report["message"] = (
            f"consolidation complete: merged {global_merged} duplicate whole "
            f"slice replica(ies), reclaimed {global_reclaimed} byte(s); "
            f"{len(bad_entries)} bad slice location(s) skipped"
        )

    _write_state_best_effort(object_dir, report)
    if progress is not None:
        progress("done", {"report": report})
    return report


def _write_state_best_effort(object_dir: Path, report: dict[str, Any]) -> None:
    try:
        _write_state(object_dir, report)
    except OSError:
        # The journal is observability only; the filesystem layout itself is
        # the source of truth for resumability.
        pass
