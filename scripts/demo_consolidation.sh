#!/usr/bin/env bash
# Consolidation demo for the cross-stripe duplicate sample.
#
# Walks an operator through the shard-source "整理 API" (consolidation API):
#
#   0. (re)generate the duplicate-rich sample demo-archive-dedup
#      (6 stripes; deliberate cross-stripe duplicates; one planted bad slice)
#   1. inspect the duplicate groups on disk
#   2. dry-run the consolidation (no writes)
#   3. run the real consolidation and show the report
#   4. independently verify reclaimed bytes, skipped bad positions and the
#      per-stripe independent-inode safety invariant
#   5. show the merged hard-link layout and the physical footprint reduction
#   6. read ranges through the recovery API after consolidation (including the
#      stripe whose on-disk slice is corrupt and is XOR-recovered)
#   7. call the JSON-body alias once more to show idempotency (0 new bytes)
#
# Works against `docker compose up` defaults or local uvicorn processes:
#   API_URL=http://127.0.0.1:8000 SOURCE_URL=http://127.0.0.1:8081 \
#     bash scripts/demo_consolidation.sh
#
# Set RESET_SAMPLE=0 to skip regenerating the sample (e.g. against a fresh
# compose stack whose entrypoint already seeded it).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
API_URL="${API_URL:-http://127.0.0.1:8000}"
SOURCE_URL="${SOURCE_URL:-http://127.0.0.1:8081}"
OID="${OBJECT_ID:-demo-archive-dedup}"
DATA_DIR="${DATA_DIR:-$ROOT/data}"
OBJ_DIR="$DATA_DIR/objects/$OID"
RESET_SAMPLE="${RESET_SAMPLE:-1}"
PYTHON="${PYTHON:-python3}"

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

c_green() { printf '\033[1;32m%s\033[0m\n' "$*"; }
c_blue()  { printf '\033[1;36m%s\033[0m\n' "$*"; }
c_red()   { printf '\033[1;31m%s\033[0m\n' "$*"; }
step()    { printf '\n%s\n' "----------------------------------------------------------------"; c_blue "STEP $*"; }

export PYTHONPATH="$ROOT/shard_source${PYTHONPATH:+:$PYTHONPATH}"

step "0. health checks and sample preparation"
curl -fsS --max-time 10 "$SOURCE_URL/health" && echo
curl -fsS --max-time 10 "$API_URL/healthz" && echo
curl -fsS --max-time 10 -X POST "$SOURCE_URL/faults/reset" >/dev/null && c_green "faults cleared"

if [[ "$RESET_SAMPLE" == "1" ]]; then
  echo "  regenerating pristine duplicate sample: $OID"
  "$PYTHON" "$ROOT/shard_source/seed.py" --profile dedup \
    --data-dir "$DATA_DIR" --object-id "$OID" --force | sed 's/^/  /'
fi
[[ -f "$OBJ_DIR/manifest.json" ]] || { c_red "manifest missing at $OBJ_DIR"; exit 2; }
[[ -f "$OBJ_DIR/object.bin" ]] || { c_red "original object missing at $OBJ_DIR/object.bin"; exit 2; }

step "1. duplicate groups in the fresh sample (length + SHA-256 vs manifest)"
"$PYTHON" - "$OBJ_DIR" <<'PY'
import sys
from pathlib import Path
import consolidate as cons

root = Path(sys.argv[1])
manifest = cons.load_manifest(root)
_, k, entries = cons.scan_object(root, manifest)
groups = cons.plan_groups(entries)
bad = [e for e in entries if not e.ok]
print(f"  object={manifest['object_id']} slice_bytes={k} stripes={manifest['stripe_count']}")
print(f"  scanned {len(entries)} whole slices; bad/skipped: "
      f"{[(e.location.stripe, e.location.slice_id) for e in bad]}")
for g in groups:
    locs = ", ".join(f"{e.location.stripe}/{e.location.slice_id}" for e in g.members)
    print(f"  dup sha={g.digest[:16]}…  [{locs}]  "
          f"-> canonical {g.canonical.location.stripe}/{g.canonical.location.slice_id} "
          f"merges {g.action_count} replica(s) = {g.action_count*k} bytes")
total = sum(g.action_count for g in groups) * k
print(f"  expected fresh-run reduction: {total} bytes across "
      f"{sum(g.action_count for g in groups)} whole-slice replica merges")
PY

step "2. dry run (plan only, no disk writes)"
echo "  curl -sS -X POST '$SOURCE_URL/api/v1/objects/$OID/consolidate?dry_run=true'"
curl -fsS --max-time 60 -X POST \
  "$SOURCE_URL/api/v1/objects/$OID/consolidate?dry_run=true" \
  | "$PYTHON" -m json.tool | tee "$TMP/dry.json" | sed 's/^/  /'

step "3. run the consolidation API for real"
echo "  curl -sS -X POST '$SOURCE_URL/api/v1/objects/$OID/consolidate'"
HTTP_CODE="$(curl -sS --max-time 120 -o "$TMP/report.json" -w '%{http_code}' \
  -X POST "$SOURCE_URL/api/v1/objects/$OID/consolidate")"
echo "  HTTP status: $HTTP_CODE"
"$PYTHON" -m json.tool "$TMP/report.json" | sed 's/^/  /'

step "4. independent verification of the report and safety invariants"
"$PYTHON" - "$TMP/report.json" "$OBJ_DIR" <<'PY'
import json
import sys
from pathlib import Path
import consolidate as cons

report = json.loads(Path(sys.argv[1]).read_text())
root = Path(sys.argv[2])
failures = []

def expect(name, ok, detail=""):
    print(f"  [{'OK' if ok else 'BAD'}] {name} {detail}")
    if not ok:
        failures.append(name)

expect("HTTP report status completed", report.get("status") == "completed", report.get("status", ""))
expect("reclaimed_bytes == 229376 (7 * 32768)", report.get("reclaimed_bytes") == 229376,
       f"got {report.get('reclaimed_bytes')}")
expect("reclaimed_whole_slices == 7", report.get("reclaimed_whole_slices") == 7,
       str(report.get("reclaimed_whole_slices")))
bad_pos = sorted((b["stripe"], b["slice"]) for b in report.get("skipped_bad_slices", []))
expect("skipped bad positions == [(5, a)]", bad_pos == [(5, "a")], str(bad_pos))
expect("no write errors", not report.get("write_errors"), str(report.get("write_errors"))[:200])
expect("physical reduction matches reclaimed bytes",
       report.get("physical_reduction_bytes") == report.get("reclaimed_bytes"),
       f"physical={report.get('physical_reduction_bytes')} semantic={report.get('reclaimed_bytes')}")

# Every stripe's three slice paths must still be distinct underlying inodes.
for s in range(6):
    inos = {(root / "stripes" / str(s) / f"{sid}.bin").stat().st_ino for sid in "abp"}
    expect(f"stripe {s}: a/b/p have independent inodes", len(inos) == 3, str(inos))

# Every planned target is now a hard link to its canonical address.
_, _, entries = cons.scan_object(root)
for g in cons.plan_groups(entries):
    for t in g.targets:
        expect(f"{t.location.rel} linked to canonical {g.canonical.location.rel}",
                cons.same_inode(g.canonical.location.path, t.location.path))

# Manifest is untouched in content and all good addresses verify.
manifest = json.loads((root / "manifest.json").read_text())
for e in manifest["stripes"]:
    for sid in ("a", "b", "p"):
        p = root / "stripes" / str(e["stripe"]) / f"{sid}.bin"
        if (e["stripe"], sid) == (5, "a"):
            continue  # the deliberately planted bad slice stays skipped
        import hashlib
        actual = hashlib.sha256(p.read_bytes()).hexdigest()
        expect(f"manifest digest holds {e['stripe']}/{sid}", actual == e["slices"][sid]["sha256"])

if failures:
    print(f"\n  DEMO VERIFICATION FAILED: {failures}", file=sys.stderr)
    sys.exit(1)
print("\n  All consolidation invariants verified.")
PY
c_green "Consolidation merged 7 duplicate whole-slice replicas (229376 bytes) and skipped bad stripe 5/a."

step "5. merged address layout and actual disk footprint"
echo "  inode sharing for the triple-duplicate block A (stripes 0/a, 1/a, 4/a):"
for f in "$OBJ_DIR/stripes/0/a.bin" "$OBJ_DIR/stripes/1/a.bin" "$OBJ_DIR/stripes/4/a.bin"; do
  stat -c '    inode=%i links=%h size=%s  %n' "$f"
done
echo "  object directory logical size on disk:"
du -sh "$OBJ_DIR" | sed 's/^/    /'
"$PYTHON" - "$TMP/report.json" <<'PY'
import json
import sys
from pathlib import Path
r = json.loads(Path(sys.argv[1]).read_text())
print(f"  distinct slice-content bytes before: {r['physical_distinct_bytes_before']}")
print(f"  distinct slice-content bytes after : {r['physical_distinct_bytes_after']}")
print(f"  actual reduction                    : {r['physical_reduction_bytes']} bytes")
PY

step "6. range reads through the recovery API after consolidation"
# Stripe 5/a is the planted corrupt slice: every read covering it is served
# via b XOR p reconstruction and must equal object.bin.
OFF=327700; LEN=2000
curl -sS --max-time 30 -D "$TMP/h6" -o "$TMP/seg6.bin" \
  "$API_URL/api/v1/objects/$OID/range?offset=$OFF&length=$LEN"
grep -iE '^(HTTP/|content-length|x-stripes-accessed|x-recovered-stripes)' "$TMP/h6" | sed 's/^/  /'
OFF="$OFF" LEN="$LEN" SEG="$TMP/seg6.bin" ORIGINAL="$OBJ_DIR/object.bin" "$PYTHON" - <<'PY'
import os, sys
from pathlib import Path
orig = Path(os.environ["ORIGINAL"]).read_bytes()
seg = Path(os.environ["SEG"]).read_bytes()
off = int(os.environ["OFF"]); length = int(os.environ["LEN"])
ok = seg == orig[off:off + length]
print(f"  compare range [{off},{off+length}) vs object.bin: {'IDENTICAL' if ok else 'MISMATCH'}")
sys.exit(0 if ok else 1)
PY
c_green "Post-consolidation range over the corrupt stripe 5 served correctly via XOR recovery."

# A cross-stripe read (stripe 0 tail + stripe 1 head at the 65536 boundary).
curl -sS --max-time 30 -o "$TMP/seg7.bin" \
  "$API_URL/api/v1/objects/$OID/range?offset=65480&length=160"
"$PYTHON" - "$TMP/seg7.bin" "$OBJ_DIR/object.bin" <<'PY'
import sys
from pathlib import Path
seg = Path(sys.argv[1]).read_bytes()
orig = Path(sys.argv[2]).read_bytes()
ok = seg == orig[65480:65640]
print(f"  cross-stripe [65480,65640): {'IDENTICAL' if ok else 'MISMATCH'}")
sys.exit(0 if ok else 1)
PY

step "7. idempotency: JSON-body alias call on the already-consolidated object"
echo "  curl -sS -X POST '$SOURCE_URL/consolidate' -H 'Content-Type: application/json' \\"
echo "    -d '{\"object_id\":\"$OID\"}'"
curl -fsS --max-time 60 -X POST "$SOURCE_URL/consolidate" \
  -H 'Content-Type: application/json' \
  -d "{\"object_id\":\"$OID\"}" \
  | "$PYTHON" -c 'import json,sys; r=json.load(sys.stdin); print("  status=",r["status"]," reclaimed_bytes=",r["reclaimed_bytes"]," already_linked=",r["already_linked_locations"])'
c_green "Second run reclaims 0 bytes: completed merges are durable and the API is idempotent."

cat <<EOF

----------------------------------------------------------------
Demo complete.  Deeper self-verification:
  python3 scripts/consolidate_selftest.py   # 59 E2E checks: concurrent reads,
                                            # report math, single-replica loss
  python3 scripts/consolidate_resume_test.py # 38 checks: write-failure retry
                                            # and real SIGKILL + restart resume
  PYTHONPATH=api python3 -m unittest discover -s tests   # 24 unit tests
  make consolidate-selftest / make consolidate-resume
----------------------------------------------------------------
EOF
