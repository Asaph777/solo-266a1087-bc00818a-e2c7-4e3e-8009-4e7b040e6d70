"""Local HTTP shard source with programmable fault injection.

Serves the on-disk layout produced by ``seed.py``:

    GET  /health
    GET  /manifest/{object_id}
    GET  /shards/{object_id}/{stripe}/{slice_id}   (raw slice bytes)
    GET  /faults                                   list active faults
    POST /faults                                   set/replace a fault
    POST /faults/reset                             clear all faults
    DELETE /faults/{object_id}/{stripe}/{slice_id} clear one fault

Fault modes for one ``(object, stripe, slice)`` target:

* ``ok``       -- serve the stored slice normally (also removes the fault)
* ``corrupt``  -- flip one byte of the response (default: byte 0 XOR 0xFF);
                  the on-disk file is untouched, so the manifest digest of
                  the served payload no longer matches
* ``timeout``  -- sleep past the client timeout before answering
* ``delay``    -- sleep ``sleep_ms`` then serve normally (latency testing)
* ``error``    -- answer HTTP 500

Faults are in-memory and disappear on restart; the seeded files are never
modified, which keeps demo scenarios repeatable.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
from pathlib import Path
from typing import Literal

from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, Field

# Allow `import consolidate` whether the app is launched as `uvicorn server:app`
# from /app (Docker) or with PYTHONPATH=shard_source (local).
sys.path.insert(0, str(Path(__file__).resolve().parent))

from consolidate import (  # noqa: E402
    STATE_DIRNAME,
    ConsolidationError,
    ConsolidationInterrupted,
    consolidate_object,
)

logger = logging.getLogger("shard-source")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

DATA_DIR = Path(os.environ.get("DATA_DIR", "/data"))
DEFAULT_OBJECT_ID = os.environ.get("OBJECT_ID", "demo-archive-001")
DEFAULT_DEDUP_OBJECT_ID = os.environ.get("DEDUP_OBJECT_ID", "demo-archive-dedup")
DEFAULT_TIMEOUT_SLEEP_SECONDS = float(
    os.environ.get("FAULT_TIMEOUT_SECONDS", "30")
)

SLICE_IDS = ("a", "b", "p")
FAULT_MODES = ("ok", "corrupt", "timeout", "delay", "error")

app = FastAPI(
    title="Fault-Injecting Local Shard Source",
    version="1.1.0",
    description=(
        "Serves 2+1 XOR stripe slices, simulates timeout/corruption, and exposes "
        "the cross-stripe whole-slice consolidation API."
    ),
)

FaultKey = tuple[str, int, str]
faults: dict[FaultKey, "FaultSpec"] = {}
faults_lock = asyncio.Lock()

# Consolidation state: one serialization lock per object plus the most recent
# report per object (also persisted to <object>/.consolidation/state.json).
consolidate_locks: dict[str, asyncio.Lock] = {}
last_consolidation_reports: dict[str, dict] = {}


def _consolidate_lock(object_id: str) -> asyncio.Lock:
    lock = consolidate_locks.get(object_id)
    if lock is None:
        lock = asyncio.Lock()
        consolidate_locks[object_id] = lock
    return lock


class FaultSpec(BaseModel):
    object_id: str = DEFAULT_OBJECT_ID
    stripe: int = Field(ge=0)
    slice: str
    mode: Literal["ok", "corrupt", "timeout", "delay", "error"]
    sleep_ms: int | None = Field(default=None, ge=0, le=600_000)
    corrupt_offset: int | None = Field(default=None, ge=0)
    corrupt_mask: int = Field(default=0xFF, ge=0, le=0xFF)

    def key(self) -> FaultKey:
        return (self.object_id, self.stripe, self.slice)

    def validate_slice(self) -> None:
        if self.slice not in SLICE_IDS:
            raise ValueError(
                f"slice must be one of {SLICE_IDS}, got {self.slice!r}"
            )


def _object_dir(object_id: str) -> Path:
    return DATA_DIR / "objects" / object_id


def _fault_view(key: FaultKey, spec: FaultSpec) -> dict:
    return {"object_id": key[0], "stripe": key[1], "slice": key[2], **spec.model_dump(exclude={"object_id", "stripe", "slice"})}


@app.get("/")
async def root() -> dict:
    return {
        "service": "fault-injecting-shard-source",
        "data_dir": str(DATA_DIR),
        "object_id": DEFAULT_OBJECT_ID,
        "dedup_object_id": DEFAULT_DEDUP_OBJECT_ID,
        "endpoints": [
            "/health",
            "/manifest/{object_id}",
            "/shards/{object_id}/{stripe}/{slice_id}",
            "GET /faults",
            "POST /faults",
            "POST /faults/reset",
            "DELETE /faults/{object_id}/{stripe}/{slice_id}",
            "POST /api/v1/objects/{object_id}/consolidate",
            "GET /api/v1/objects/{object_id}/consolidation",
            "POST /consolidate/{object_id} (alias)",
            "POST /consolidate (body/query object_id; default configured object)",
        ],
        "active_faults": len(faults),
    }


@app.get("/health")
async def health() -> dict:
    return {
        "status": "ok",
        "service": "shard-source",
        "data_dir": str(DATA_DIR),
        "object_id": DEFAULT_OBJECT_ID,
        "active_faults": len(faults),
    }


@app.get("/manifest/{object_id}")
async def get_manifest(object_id: str) -> JSONResponse:
    path = _object_dir(object_id) / "manifest.json"
    if not path.is_file():
        raise HTTPException(
            status_code=404,
            detail=(
                f"manifest for object {object_id!r} not found at {path}; "
                "run seed.py first"
            ),
        )
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise HTTPException(status_code=500, detail=f"manifest unreadable: {exc}") from exc
    return JSONResponse(content=payload)


@app.get("/shards/{object_id}/{stripe}/{slice_id}")
async def get_shard(object_id: str, stripe: int, slice_id: str) -> Response:
    if slice_id not in SLICE_IDS:
        raise HTTPException(
            status_code=400, detail=f"slice_id must be one of {SLICE_IDS}"
        )
    path = _object_dir(object_id) / "stripes" / str(stripe) / f"{slice_id}.bin"
    if not path.is_file():
        raise HTTPException(
            status_code=404,
            detail=f"slice {object_id}/{stripe}/{slice_id} not found at {path}",
        )

    spec = faults.get((object_id, stripe, slice_id))
    mode = spec.mode if spec is not None else "ok"

    if mode == "timeout":
        delay = (
            spec.sleep_ms / 1000.0
            if spec is not None and spec.sleep_ms is not None
            else DEFAULT_TIMEOUT_SLEEP_SECONDS
        )
        # Intentionally longer than the API client's timeout; the client
        # gives up and reconstructs from the other two slices.
        await asyncio.sleep(delay)

    elif mode == "delay":
        delay_ms = spec.sleep_ms if spec is not None and spec.sleep_ms is not None else 500
        await asyncio.sleep(delay_ms / 1000.0)

    elif mode == "error":
        raise HTTPException(
            status_code=500,
            detail=f"injected fault: HTTP 500 for {object_id}/{stripe}/{slice_id}",
        )

    data = await asyncio.to_thread(path.read_bytes)
    injected = "none"

    if mode == "corrupt":
        offset = (
            spec.corrupt_offset
            if spec is not None and spec.corrupt_offset is not None
            else 0
        ) % len(data)
        mask = spec.corrupt_mask if spec is not None else 0xFF
        corrupted = bytearray(data)
        corrupted[offset] ^= mask
        data = bytes(corrupted)
        injected = f"corrupt(offset={offset},mask=0x{mask:02x})"

    return Response(
        content=data,
        media_type="application/octet-stream",
        headers={
            "X-Shard-Id": f"{object_id}/{stripe}/{slice_id}",
            "X-Fault-Injected": injected,
        },
    )


@app.get("/faults")
async def list_faults() -> dict:
    async with faults_lock:
        return {
            "faults": [_fault_view(key, spec) for key, spec in sorted(faults.items())]
        }


@app.post("/faults")
async def set_fault(spec: FaultSpec) -> dict:
    try:
        spec.validate_slice()
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    key = spec.key()
    async with faults_lock:
        if spec.mode == "ok":
            faults.pop(key, None)
            action = "removed"
        else:
            faults[key] = spec
            action = "active"
        views = [_fault_view(k, v) for k, v in sorted(faults.items())]
    return {"ok": True, "action": action, "fault": _fault_view(key, spec), "faults": views}


@app.post("/faults/reset")
async def reset_faults() -> dict:
    async with faults_lock:
        cleared = len(faults)
        faults.clear()
    return {"ok": True, "cleared": cleared}


@app.delete("/faults/{object_id}/{stripe}/{slice_id}")
async def delete_fault(object_id: str, stripe: int, slice_id: str) -> dict:
    if slice_id not in SLICE_IDS:
        raise HTTPException(status_code=400, detail=f"slice_id must be one of {SLICE_IDS}")
    key = (object_id, stripe, slice_id)
    async with faults_lock:
        existed = faults.pop(key, None) is not None
    return {"ok": True, "removed": existed}


# ---------------------------------------------------------------------------
# Consolidation (cross-stripe whole-slice deduplication)
# ---------------------------------------------------------------------------


class ConsolidateBody(BaseModel):
    object_id: str | None = Field(default=None, description="Required by POST /consolidate")
    dry_run: bool = False
    step_delay_ms: int = Field(default=0, ge=0, le=120_000)
    inject_write_failure_at: int | None = Field(default=None, ge=0, le=100_000)


async def _run_consolidation(
    object_id: str,
    dry_run: bool,
    step_delay_ms: int,
    inject_write_failure_at: int | None,
) -> JSONResponse:
    """Shared handler for the canonical and alias consolidation routes."""
    object_dir = _object_dir(object_id)
    if not (object_dir / "manifest.json").is_file():
        raise HTTPException(
            status_code=404,
            detail=(
                f"manifest for object {object_id!r} not found at "
                f"{object_dir / 'manifest.json'}; run seed.py first"
            ),
        )

    lock = _consolidate_lock(object_id)
    if lock.locked():
        raise HTTPException(
            status_code=409,
            detail=f"consolidation already in progress for object {object_id!r}",
        )

    async with lock:
        logger.info(
            "consolidate start object=%s dry_run=%s step_delay_ms=%d inject_at=%s",
            object_id,
            dry_run,
            step_delay_ms,
            inject_write_failure_at,
        )
        try:
            # The engine is blocking filesystem code; run it off the event loop
            # so concurrent /shards range reads keep being served.
            report = await asyncio.to_thread(
                consolidate_object,
                object_dir,
                object_id,
                dry_run=dry_run,
                step_delay_ms=step_delay_ms,
                inject_write_failure_at=inject_write_failure_at,
            )
        except ConsolidationInterrupted as exc:
            logger.warning("consolidate interrupted object=%s: %s", object_id, exc)
            raise HTTPException(status_code=500, detail=str(exc)) from exc
        except ConsolidationError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except OSError as exc:
            logger.exception("consolidate failed object=%s", object_id)
            raise HTTPException(
                status_code=500,
                detail=f"consolidation failed: {type(exc).__name__}: {exc}",
            ) from exc

    last_consolidation_reports[object_id] = report
    logger.info(
        "consolidate done object=%s status=%s reclaimed_bytes=%s slices=%s "
        "bad_skipped=%s write_errors=%s",
        object_id,
        report.get("status"),
        report.get("reclaimed_bytes"),
        report.get("reclaimed_whole_slices"),
        report.get("bad_slice_count"),
        len(report.get("write_errors", [])),
    )
    return JSONResponse(content=report)


def _consolidation_query_params(
    dry_run: bool = Query(False, description="Plan and report only; write nothing"),
    step_delay_ms: int = Query(
        0, ge=0, le=120_000, description="Test hook: delay ms between merge actions"
    ),
    inject_write_failure_at: int | None = Query(
        None,
        ge=0,
        le=100_000,
        description="Test hook: fail the given 0-based merge action with OSError",
    ),
) -> tuple[bool, int, int | None]:
    return dry_run, step_delay_ms, inject_write_failure_at


@app.post(
    "/api/v1/objects/{object_id}/consolidate",
    tags=["consolidation"],
    summary="Merge identical verified whole slices across stripes",
)
async def consolidate_object_api(
    object_id: str,
    params: tuple[bool, int, int | None] = Depends(_consolidation_query_params),
) -> JSONResponse:
    dry_run, step_delay_ms, inject_at = params
    return await _run_consolidation(object_id, dry_run, step_delay_ms, inject_at)


@app.post(
    "/consolidate/{object_id}",
    tags=["consolidation"],
    summary="Alias for POST /api/v1/objects/{object_id}/consolidate",
)
async def consolidate_object_alias(
    object_id: str,
    params: tuple[bool, int, int | None] = Depends(_consolidation_query_params),
) -> JSONResponse:
    dry_run, step_delay_ms, inject_at = params
    return await _run_consolidation(object_id, dry_run, step_delay_ms, inject_at)


@app.post(
    "/consolidate",
    tags=["consolidation"],
    summary="Consolidate the object given in the JSON body or object_id query",
)
async def consolidate_root_alias(
    body: ConsolidateBody | None = None,
    object_id: str | None = Query(None, description="Object id (overridden by body)"),
    params: tuple[bool, int, int | None] = Depends(_consolidation_query_params),
) -> JSONResponse:
    query_dry, query_delay, query_inject = params
    if body is not None:
        oid = body.object_id or object_id or DEFAULT_OBJECT_ID
        return await _run_consolidation(
            oid, body.dry_run, body.step_delay_ms, body.inject_write_failure_at
        )
    oid = object_id or DEFAULT_OBJECT_ID
    return await _run_consolidation(oid, query_dry, query_delay, query_inject)


def _report_response(object_id: str) -> JSONResponse:
    report = last_consolidation_reports.get(object_id)
    if report is not None:
        return JSONResponse(content=report)
    state_path = _object_dir(object_id) / STATE_DIRNAME / "state.json"
    if state_path.is_file():
        try:
            return JSONResponse(content=json.loads(state_path.read_text(encoding="utf-8")))
        except (OSError, json.JSONDecodeError) as exc:
            raise HTTPException(
                status_code=500, detail=f"consolidation state unreadable: {exc}"
            ) from exc
    raise HTTPException(
        status_code=404,
        detail=f"no consolidation run recorded for object {object_id!r}",
    )


@app.get(
    "/api/v1/objects/{object_id}/consolidation",
    tags=["consolidation"],
    summary="Last consolidation report (in-memory or .consolidation/state.json)",
)
async def get_consolidation_report(object_id: str) -> JSONResponse:
    return _report_response(object_id)


@app.get(
    "/consolidation/{object_id}",
    tags=["consolidation"],
    summary="Alias for the consolidation report endpoint",
)
async def get_consolidation_report_alias(object_id: str) -> JSONResponse:
    return _report_response(object_id)
