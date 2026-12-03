#!/usr/bin/env python3
"""Generate the demo archive object, 2+1 XOR stripe slices and manifest.

Layout on disk (under ``--data-dir``)::

    objects/<object-id>/
        object.bin                 # the original object (verification only)
        manifest.json              # geometry + per-slice SHA-256
        stripes/<stripe>/a.bin     # first data half  (slice_bytes)
        stripes/<stripe>/b.bin     # second data half (slice_bytes)
        stripes/<stripe>/p.bin     # XOR parity      (slice_bytes)

Generation is deterministic (fixed PRNG seed), so regenerating after
``docker compose down -v`` or deleting ``data/`` reproduces byte-identical
shards and digests.

Only the Python standard library is used, so the shard-source image can run
this before starting uvicorn.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import random
import shutil
from pathlib import Path

WORDS = (
    "archive recovery stripe parity xor shard manifest sha256 offset length "
    "range fastapi docker compose fault injection timeout corrupt reconstruct "
    "checksum bytes segment boundary demo resilient dedup consolidate hardlink"
).split()

# Explicit marker written across the first stripe boundary (offset 65536) so
# a cross-stripe demo response visibly contains one continuous marker.
BOUNDARY_OFFSET = 65520
BOUNDARY_MARKER = b"<<<CROSS-STRIPE-MARKER@65536>>>"

# ---------------------------------------------------------------------------
# Cross-stripe deduplication sample ("demo-archive-dedup")
#
# Six stripes of k=32768-byte slices built from six distinct content blocks
# A..F.  The (a,b) layout deliberately reuses blocks across stripes so the
# consolidation API has real whole-slice duplicates to merge:
#
#   stripe 0: a=A b=B  p=A^B
#   stripe 1: a=A b=C  p=A^C      -> A also at stripe 0/a
#   stripe 2: a=B b=D  p=B^D      -> B also at stripe 0/b
#   stripe 3: a=C b=D  p=C^D      -> C also at 1/b, D also at 2/b
#   stripe 4: a=A b=B  p=A^B      -> exact repeat of stripe 0 (A/B/P_AB third
#                                    and second copies)
#   stripe 5: a=E b=F  p=E^F      -> unique; its on-disk a is planted corrupt
#                                    so consolidation reports one skipped bad
#                                    position while XOR recovery can still
#                                    serve stripe 5 ranges.
#
# Fresh (unconsolidated) tree: 18 slice files = 18*k logical bytes; the
# duplicate groups eliminate 7 whole-slice replicas => 7*k = 229376 bytes
# reclaimed when consolidation runs.
# ---------------------------------------------------------------------------

DEDUP_OBJECT_ID = "demo-archive-dedup"
DEDUP_SLICE_BYTES = 32768
DEDUP_LAYOUT: tuple[tuple[str, str], ...] = (
    ("A", "B"),
    ("A", "C"),
    ("B", "D"),
    ("C", "D"),
    ("A", "B"),
    ("E", "F"),
)
DEDUP_BAD_STRIPE = 5
DEDUP_BAD_SLICE = "a"


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def xor_bytes(left: bytes, right: bytes) -> bytes:
    if len(left) != len(right):
        raise ValueError("slice lengths differ")
    return bytes(x ^ y for x, y in zip(left, right))


def build_object(size: int) -> bytes:
    """Build a deterministic, mostly-ASCII archive payload of exactly ``size``."""
    header_text = (
        "ARCHIVE RECOVERY DEMO OBJECT\n"
        "format: arc-range-v1 (2 data slices + 1 xor parity per stripe)\n"
        "stripe_data_bytes: 65536 | slice_bytes: 32768\n"
        "producer: shard_source/seed.py (deterministic, fixed seed)\n"
        "cross-stripe marker is planted at offset 65520\n"
    ).encode("utf-8")
    header = header_text + b"." * (512 - len(header_text))
    if len(header) != 512:
        raise RuntimeError("header template too long")

    rng = random.Random(0x5EED_2026_1202)
    buf = bytearray(header)
    record_index = 0
    while len(buf) < size:
        rec = bytearray(256)
        prefix = f"REC={record_index:06d} ".encode("ascii")
        rec[: len(prefix)] = prefix
        pos = len(prefix)
        while pos < 256:
            chunk = f"{WORDS[rng.randrange(len(WORDS))]}:{rng.getrandbits(32):08x} ".encode(
                "ascii"
            )
            if pos + len(chunk) > 256:
                rec[pos:] = b"~" * (256 - pos)
                pos = 256
            else:
                rec[pos : pos + len(chunk)] = chunk
                pos += len(chunk)
        buf.extend(rec)
        record_index += 1

    obj = bytearray(bytes(buf[:size]))

    # Plant the boundary marker (only when the object is large enough).
    end = BOUNDARY_OFFSET + len(BOUNDARY_MARKER)
    if end <= size:
        obj[BOUNDARY_OFFSET:end] = BOUNDARY_MARKER

    return bytes(obj)


def seed(
    data_dir: Path,
    object_id: str,
    size: int,
    stripe_data_bytes: int,
    force: bool,
) -> Path:
    if stripe_data_bytes % 2 != 0:
        raise SystemExit("stripe-data-bytes must be even (two equal data slices)")
    slice_bytes = stripe_data_bytes // 2
    if size <= 0:
        raise SystemExit("size must be positive")

    root = data_dir / "objects" / object_id
    manifest_path = root / "manifest.json"
    if manifest_path.is_file() and not force:
        print(f"[seed] {manifest_path} already exists; skipping (use --force to rebuild)")
        return manifest_path

    # A forced rebuild must replace the whole tree: after consolidation some
    # slice paths are hard links to one inode, and Path.write_bytes() truncates
    # the shared inode in place, which would rewrite every linked address.
    if force and root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True, exist_ok=True)
    obj = build_object(size)
    (root / "object.bin").write_bytes(obj)

    stripe_count = (size + stripe_data_bytes - 1) // stripe_data_bytes
    stripes_manifest = []
    total_shard_bytes = 0
    for stripe in range(stripe_count):
        start = stripe * stripe_data_bytes
        region = obj[start : start + stripe_data_bytes]
        # Zero-pad the final partial stripe to full width so a/b/p stay equal.
        if len(region) < stripe_data_bytes:
            region = region + b"\x00" * (stripe_data_bytes - len(region))
        a = region[:slice_bytes]
        b = region[slice_bytes:]
        p = xor_bytes(a, b)

        shard_dir = root / "stripes" / str(stripe)
        shard_dir.mkdir(parents=True, exist_ok=True)
        for slice_id, payload in (("a", a), ("b", b), ("p", p)):
            (shard_dir / f"{slice_id}.bin").write_bytes(payload)
            total_shard_bytes += len(payload)

        stripes_manifest.append(
            {
                "stripe": stripe,
                "slices": {
                    "a": {"sha256": sha256_hex(a)},
                    "b": {"sha256": sha256_hex(b)},
                    "p": {"sha256": sha256_hex(p)},
                },
            }
        )

    manifest = {
        "version": 1,
        "encoding": "xor-2data+1parity",
        "object_id": object_id,
        "object_size": size,
        "object_sha256": sha256_hex(obj),
        "stripe_data_bytes": stripe_data_bytes,
        "slice_bytes": slice_bytes,
        "stripe_count": stripe_count,
        "created_by": "shard_source/seed.py",
        "stripes": stripes_manifest,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    print(
        f"[seed] object={object_id} size={size} stripes={stripe_count} "
        f"stripe_data_bytes={stripe_data_bytes} slice_bytes={slice_bytes} "
        f"shard_bytes={total_shard_bytes}"
    )
    print(f"[seed] wrote {manifest_path}")
    print(f"[seed] original object: {root / 'object.bin'}")
    return manifest_path


def tagged_block(tag: str, slice_bytes: int) -> bytes:
    """Build one deterministic, pairwise-distinct content block.

    A seeded PRNG fills the block (distinct seed per tag) and a readable
    ``ARC-DEDUP-BLOCK <tag>`` header is overwritten at the front so the
    duplicate structure is visible in hex/strings inspections.
    """
    seed_material = hashlib.sha256(f"arc-dedup-block/{tag}".encode("ascii")).digest()
    rng = random.Random(int.from_bytes(seed_material[:16], "big"))
    data = bytearray(rng.getrandbits(8) for _ in range(slice_bytes))
    header = f"ARC-DEDUP-BLOCK tag={tag!r} slice_bytes={slice_bytes} deterministic\n".encode(
        "ascii"
    )
    data[: len(header)] = header
    return bytes(data)


def seed_dedup(
    data_dir: Path,
    object_id: str = DEDUP_OBJECT_ID,
    slice_bytes: int = DEDUP_SLICE_BYTES,
    force: bool = False,
    plant_bad: bool = True,
) -> Path:
    """Generate the cross-stripe duplicate sample described in DEDUP_LAYOUT."""
    if slice_bytes <= 0:
        raise SystemExit("dedup slice-bytes must be positive")
    stripe_data_bytes = 2 * slice_bytes
    root = data_dir / "objects" / object_id
    manifest_path = root / "manifest.json"
    if manifest_path.is_file() and not force:
        print(f"[seed-dedup] {manifest_path} already exists; skipping (use --force)")
        return manifest_path
    if force and root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True, exist_ok=True)

    blocks = {tag: tagged_block(tag, slice_bytes) for tag in dict.fromkeys(t for pair in DEDUP_LAYOUT for t in pair)}

    obj = bytearray()
    stripes_manifest = []
    total_shard_bytes = 0
    for stripe, (tag_a, tag_b) in enumerate(DEDUP_LAYOUT):
        a = blocks[tag_a]
        b = blocks[tag_b]
        p = xor_bytes(a, b)
        obj.extend(a)
        obj.extend(b)

        shard_dir = root / "stripes" / str(stripe)
        shard_dir.mkdir(parents=True, exist_ok=True)
        for slice_id, payload in (("a", a), ("b", b), ("p", p)):
            (shard_dir / f"{slice_id}.bin").write_bytes(payload)
            total_shard_bytes += len(payload)

        stripes_manifest.append(
            {
                "stripe": stripe,
                "slices": {
                    "a": {"sha256": sha256_hex(a)},
                    "b": {"sha256": sha256_hex(b)},
                    "p": {"sha256": sha256_hex(p)},
                },
            }
        )

    object_bytes = bytes(obj)
    (root / "object.bin").write_bytes(object_bytes)

    manifest = {
        "version": 1,
        "encoding": "xor-2data+1parity",
        "profile": "cross-stripe-dedup-sample",
        "object_id": object_id,
        "object_size": len(object_bytes),
        "object_sha256": sha256_hex(object_bytes),
        "stripe_data_bytes": stripe_data_bytes,
        "slice_bytes": slice_bytes,
        "stripe_count": len(DEDUP_LAYOUT),
        "duplicate_layout": [
            {"stripe": i, "a_block": ta, "b_block": tb}
            for i, (ta, tb) in enumerate(DEDUP_LAYOUT)
        ],
        "planted_bad_slice": (
            {"stripe": DEDUP_BAD_STRIPE, "slice": DEDUP_BAD_SLICE,
             "operation": "flip byte 0 XOR 0xFF after manifest write"}
            if plant_bad
            else None
        ),
        "created_by": "shard_source/seed.py --profile dedup",
        "stripes": stripes_manifest,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")

    if plant_bad:
        bad_path = root / "stripes" / str(DEDUP_BAD_STRIPE) / f"{DEDUP_BAD_SLICE}.bin"
        corrupted = bytearray(bad_path.read_bytes())
        corrupted[0] ^= 0xFF
        bad_path.write_bytes(bytes(corrupted))
        print(
            f"[seed-dedup] planted on-disk bad slice at "
            f"stripes/{DEDUP_BAD_STRIPE}/{DEDUP_BAD_SLICE}.bin "
            f"(byte 0 XOR 0xFF; manifest digest unchanged)"
        )

    print(
        f"[seed-dedup] object={object_id} size={len(object_bytes)} "
        f"stripes={len(DEDUP_LAYOUT)} slice_bytes={slice_bytes} "
        f"shard_bytes={total_shard_bytes}"
    )
    print(f"[seed-dedup] wrote {manifest_path}")
    print(f"[seed-dedup] original object: {root / 'object.bin'}")
    return manifest_path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", default="/data", help="shard data root")
    parser.add_argument("--object-id", default=None, help="object id (profile-dependent default)")
    parser.add_argument(
        "--profile",
        choices=("standard", "dedup"),
        default="standard",
        help="standard=180KB marker demo; dedup=cross-stripe duplicate sample",
    )
    parser.add_argument("--size", type=int, default=180_000)
    parser.add_argument("--stripe-data-bytes", type=int, default=65_536)
    parser.add_argument("--dedup-slice-bytes", type=int, default=DEDUP_SLICE_BYTES)
    parser.add_argument(
        "--plant-bad",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="dedup profile: plant one manifest-invalid on-disk slice (default yes)",
    )
    parser.add_argument("--force", action="store_true", help="overwrite existing data")
    args = parser.parse_args()

    if args.profile == "dedup":
        seed_dedup(
            Path(args.data_dir),
            args.object_id or DEDUP_OBJECT_ID,
            args.dedup_slice_bytes,
            args.force,
            args.plant_bad,
        )
        return

    seed(
        Path(args.data_dir),
        args.object_id or "demo-archive-001",
        args.size,
        args.stripe_data_bytes,
        args.force,
    )


if __name__ == "__main__":
    main()
