# services/api/main.py
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import posixpath
import re
import tomllib
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Annotated
from urllib.parse import quote, urlencode, urlparse

import redis
from dissmodel.executor.schemas import (
    ExperimentRecord,
    InlineJobRequest,
    JobRequest,
    JobResponse,
)
from fastapi import Depends, FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.responses import JSONResponse
from fastapi.security import APIKeyHeader
from pydantic import BaseModel
from stac import catalog, collection, item, item_collection, stac_ready
from worker.api_registry import list_models, load_model_spec, sync_configs
from worker.cubes import (
    CUBE_KEY_PREFIX,
    CUBE_QUEUE,
    check_pipeline,
    cube_id,
    is_cube_uri,
    parse_cube_uri,
)
from worker.runner import (
    InlineSpecRejected,
    build_record,
    build_record_inline,
    build_reproduction,
)
from worker.storage import ensure_buckets, minio_client

# ── Logging ───────────────────────────────────────────────────────────────────

logging.basicConfig(level=os.getenv("DISSMODEL_LOG_LEVEL", "INFO"))
logger = logging.getLogger(__name__)

# ── Infrastructure clients ────────────────────────────────────────────────────

redis_client = redis.Redis(
    host             = os.getenv("REDIS_HOST", "redis"),
    port             = int(os.getenv("REDIS_PORT", "6379")),
    password         = os.getenv("REDIS_PASSWORD") or None,
    decode_responses = True,
)

QUEUES = ("queue:high", "queue:normal", "queue:low")

# ── Auth ──────────────────────────────────────────────────────────────────────

_API_KEY_HEADER = APIKeyHeader(name="X-API-Key", auto_error=True)

# Values of .env.example and of old docs that must never open the API.
_PLACEHOLDER_KEYS = frozenset({"change-me", "changeme", "xxx"})


def _load_keys(raw: str) -> set[str]:
    """Keys from API_KEYS: comma-separated, blanks and placeholders dropped."""
    keys = {k.strip() for k in raw.split(",")}
    placeholders = keys & _PLACEHOLDER_KEYS
    if placeholders:
        logger.error("API_KEYS contains placeholder values that are ignored: %s", sorted(placeholders))
    return {k for k in keys if k and k not in _PLACEHOLDER_KEYS}


_VALID_KEYS = _load_keys(os.getenv("API_KEYS", "dev-key"))
if not _VALID_KEYS:
    logger.error("API_KEYS has no usable key: every authenticated route will answer 403")


async def require_api_key(key: str = Depends(_API_KEY_HEADER)) -> str:
    # Compare against every key in constant time, so the answer time does
    # not tell how much of a guess was right.
    matched = False
    for valid in _VALID_KEYS:
        matched |= hmac.compare_digest(key.encode(), valid.encode())
    if not matched:
        raise HTTPException(status_code=403, detail="Invalid API key")
    return key


# ── App lifecycle ─────────────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Ensure MinIO buckets exist before accepting requests. The configs
    # repository is updated by the configs-sync sidecar, not by the API.
    ensure_buckets()
    yield


# ── App ───────────────────────────────────────────────────────────────────────

app = FastAPI(
    title       = "DisSModel Platform API",
    description = "Submission, tracking and reproduction of LUCC simulations",
    version     = "0.2.0",
    lifespan    = lifespan,
)

AUTH = [Depends(require_api_key)]


# ── Helpers ───────────────────────────────────────────────────────────────────

def _store_record(record: ExperimentRecord) -> None:
    redis_client.set(f"experiment:{record.experiment_id}", record.model_dump_json())


def _load_record(experiment_id: str) -> ExperimentRecord:
    raw = redis_client.get(f"experiment:{experiment_id}")
    if not raw:
        raise HTTPException(status_code=404, detail=f"Experiment '{experiment_id}' not found")
    return ExperimentRecord.model_validate_json(raw)


def _to_response(record: ExperimentRecord) -> JobResponse:
    return JobResponse(
        job_id        = record.experiment_id,
        experiment_id = record.experiment_id,
        status        = record.status,
        model_name    = record.model_name,
        created_at    = record.created_at,
        output_path   = record.output_path,
        output_sha256 = record.output_sha256,
        input_sha256  = record.source.checksum or None,
        code_version  = record.code_version or None,
        model_commit  = record.model_commit or None,
        resolved_spec = record.resolved_spec or None,
        parameters    = record.parameters or None,
        logs          = record.logs,
    )


def _enqueue(record: ExperimentRecord, priority: str = "normal") -> None:
    """Push experiment_id to the Redis priority queue."""
    _store_record(record)
    redis_client.lpush(f"queue:{priority}", record.experiment_id)
    logger.info(f"Enqueued experiment={record.experiment_id} model={record.model_name}")


# ── Health ────────────────────────────────────────────────────────────────────

@app.get("/health")
async def health_check():
    try:
        redis_client.ping()
        minio_client.bucket_exists("dissmodel-outputs")
        return {"status": "healthy", "timestamp": datetime.now(UTC).isoformat()}
    except Exception as exc:  # any failure means unhealthy
        # /health needs no key: log the cause, do not show internal host names.
        logger.warning("Health check failed: %s", exc)
        raise HTTPException(status_code=503, detail="Service unhealthy") from exc


@app.get("/")
async def root():
    return {"service": "DisSModel Platform API", "version": "0.2.0", "docs": "/docs"}


# ── Models registry ───────────────────────────────────────────────────────────

@app.get("/models", dependencies=AUTH)
async def get_models():
    """List all registered models from dissmodel-configs."""
    return {"models": list_models()}


@app.get("/models/{model_name}", dependencies=AUTH)
async def get_model(model_name: str):
    """Return the full TOML spec for a registered model."""
    try:
        return {"model_name": model_name, "spec": load_model_spec(model_name)}
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))


# ── Job submission ─────────────────────────────────────────────────────────────

@app.post("/submit_job", response_model=JobResponse, dependencies=AUTH)
async def submit_job(req: JobRequest):
    """Submit a job using a registered model."""
    _check_cube_input(req.input_dataset)
    try:
        record = build_record(req)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))

    _enqueue(record, priority=req.priority)
    return _to_response(record)


@app.post("/submit_job_inline", response_model=JobResponse, dependencies=AUTH)
async def submit_job_inline(req: InlineJobRequest):
    """
    Submit a job with an inline TOML spec.
    Result is not reproducible via the registry — for exploration only.
    """
    _check_cube_input(req.input_dataset)
    try:
        record = build_record_inline(req)
    except tomllib.TOMLDecodeError as exc:
        raise HTTPException(status_code=400, detail=f"Invalid TOML in model_spec_toml: {exc}") from exc
    except InlineSpecRejected as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    _enqueue(record)
    return _to_response(record)


# ── Cubes ────────────────────────────────────────────────────────────────────

class CubeRequest(BaseModel):
    """A DisSCube pipeline file, and optionally a file that only catalogs its sources."""
    pipeline_toml: str
    sources_toml:  str | None = None


_CUBE_PUBLIC = ("id", "name", "status", "created_at", "started_at", "finished_at", "worker",
                "error", "variables", "cube_sha256", "values_sha256", "disscube", "grid", "s3_uri")


def _load_cube(cid: str) -> dict:
    raw = redis_client.get(f"{CUBE_KEY_PREFIX}{cid}")
    if not raw:
        raise HTTPException(status_code=404, detail=f"Cube '{cid}' not found")
    return json.loads(str(raw))


def _cube_summary(state: dict) -> dict:
    out = {k: state.get(k) for k in _CUBE_PUBLIC}
    out["uri"] = f"cube://{state['id']}"
    return out


def _check_cube_input(uri: str) -> None:
    """A job may read a cube only once it is built."""
    if not is_cube_uri(uri):
        return
    try:
        cid, _ = parse_cube_uri(uri)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    state = _load_cube(cid)
    if state.get("status") != "ready":
        raise HTTPException(status_code=409, detail=f"Cube {cid[:12]} is {state.get('status')}, not ready")
    names = parse_cube_uri(uri)[1] or []
    missing = [n for n in names if n not in (state.get("variables") or [])]
    if missing:
        raise HTTPException(status_code=400, detail=f"Cube {cid[:12]} has no variables {missing}")


@app.post("/cubes", dependencies=AUTH)
async def create_cube(req: CubeRequest, rebuild: bool = False):
    """
    Build a cube from a DisSCube pipeline file (and its sources file), or
    return the one already built from the same files. The id is the SHA-256
    of the files; read it in a job as ``cube://<id>``. ``rebuild=true``
    builds a failed cube again.
    """
    for text in filter(None, (req.pipeline_toml, req.sources_toml)):
        try:
            check_pipeline(text, need_cache=False)
        except tomllib.TOMLDecodeError as exc:
            raise HTTPException(status_code=400, detail=f"Invalid TOML: {exc}") from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    cid = cube_id(req.pipeline_toml, req.sources_toml)
    raw = redis_client.get(f"{CUBE_KEY_PREFIX}{cid}")
    if raw:
        state = json.loads(str(raw))
        if state.get("status") != "failed" or not rebuild:
            return _cube_summary(state)
    state = {
        "id": cid,
        "name": tomllib.loads(req.pipeline_toml).get("name"),
        "status": "pending",
        "created_at": datetime.now(UTC).isoformat(),
        "pipeline_toml": req.pipeline_toml,
        "sources_toml": req.sources_toml,
    }
    redis_client.set(f"{CUBE_KEY_PREFIX}{cid}", json.dumps(state))
    redis_client.lpush(CUBE_QUEUE, f"build:{cid}")
    logger.info(f"Queued cube {cid[:12]}")
    return _cube_summary(state)


@app.get("/cubes", dependencies=AUTH)
async def list_cubes():
    """Every cube the platform knows, newest first."""
    cubes = _cube_states()
    cubes.sort(key=lambda c: c.get("created_at") or "", reverse=True)
    return {"cubes": [_cube_summary(c) for c in cubes]}


@app.get("/cubes/{cid}", dependencies=AUTH)
async def get_cube(cid: str):
    """State, variables and grid of a cube, with the pipeline files that define it."""
    state = _load_cube(cid)
    return {**_cube_summary(state), "pipeline_toml": state.get("pipeline_toml"),
            "sources_toml": state.get("sources_toml")}


@app.delete("/cubes/{cid}", dependencies=AUTH)
async def remove_cube(cid: str):
    """Delete a cube's files and record (done by the cube worker). Not while it is building."""
    state = _load_cube(cid)
    if state.get("status") in ("pending", "building"):
        raise HTTPException(status_code=409, detail=f"Cube {cid[:12]} is {state['status']}")
    state["status"] = "deleting"
    redis_client.set(f"{CUBE_KEY_PREFIX}{cid}", json.dumps(state))
    redis_client.lpush(CUBE_QUEUE, f"delete:{cid}")
    return {"message": "Cube deletion queued", "id": cid}


# ── STAC ──────────────────────────────────────────────────────────────────────
# The ready cubes as a read-only STAC catalog; see services/api/stac.py and
# docs/cubes.md. Same API key as the rest of the API.

GEOJSON = "application/geo+json"


def _base(request: Request) -> str:
    return str(request.base_url).rstrip("/")


def _sign(uri: str) -> str | None:
    bucket, _, key = uri.removeprefix("s3://").partition("/")
    if bucket not in DOWNLOAD_BUCKETS or not key:
        return None
    return _presign_url(bucket, key, 3600)


def _cube_states() -> list[dict]:
    return [json.loads(str(v)) for k in redis_client.scan_iter(match=f"{CUBE_KEY_PREFIX}*")
            if (v := redis_client.get(k))]


@app.get("/stac", dependencies=AUTH)
async def stac_catalog(request: Request):
    """STAC root catalog of the platform."""
    return catalog(_base(request))


@app.get("/stac/collections/cubes", dependencies=AUTH)
async def stac_collection(request: Request):
    """The collection of ready cubes."""
    return collection(_base(request), _cube_states())


@app.get("/stac/collections/cubes/items", dependencies=AUTH)
async def stac_items(request: Request):
    """Every ready cube as a STAC Item."""
    body = item_collection(_base(request), _cube_states(), _sign)
    return JSONResponse(body, media_type=GEOJSON)


@app.get("/stac/collections/cubes/items/{cid}", dependencies=AUTH)
async def stac_item(cid: str, request: Request):
    """One ready cube as a STAC Item."""
    state = _load_cube(cid)
    if not stac_ready(state):
        raise HTTPException(status_code=404, detail=f"Cube {cid[:12]} is not ready")
    return JSONResponse(item(_base(request), state, _sign), media_type=GEOJSON)


# ── Job status ────────────────────────────────────────────────────────────────

@app.get("/job/{experiment_id}", response_model=JobResponse, dependencies=AUTH)
async def get_job(experiment_id: str):
    """Return current status and provenance for an experiment."""
    return _to_response(_load_record(experiment_id))


@app.get("/jobs", dependencies=AUTH)
async def list_jobs(limit: int = 100, status: str | None = None):
    """List experiments, optionally filtered by status."""
    records = []
    for key in redis_client.scan_iter("experiment:*"):
        raw = redis_client.get(key)
        if raw:
            record = ExperimentRecord.model_validate_json(raw)
            if status is None or record.status == status:
                records.append(_to_response(record).model_dump())

    records.sort(key=lambda r: r["created_at"], reverse=True)
    return {"experiments": records[:limit], "total": len(records)}


@app.delete("/job/{experiment_id}", dependencies=AUTH)
async def cancel_job(experiment_id: str):
    """
    Cancel an experiment.

    A queued one is taken out of the queue at once. A running one is
    stopped by its worker within a few seconds; until then its status stays
    ``running`` and the answer says the cancellation was requested.
    """
    record = _load_record(experiment_id)
    if record.status in ("completed", "failed", "cancelled"):
        raise HTTPException(status_code=400, detail=f"Cannot cancel a {record.status} experiment")
    if record.status == "running":
        redis_client.set(f"cancel:{experiment_id}", "1", ex=7 * 24 * 3600)
        record.add_log("Cancellation requested via API")
        _store_record(record)
        return {"message": "Cancellation requested; the worker stops the job", "experiment_id": experiment_id}
    for queue in QUEUES:
        redis_client.lrem(queue, 0, experiment_id)
    record.status = "cancelled"
    record.add_log("Cancelled via API")
    _store_record(record)
    return {"message": "Experiment cancelled", "experiment_id": experiment_id}


# ── Reproduce & publish ───────────────────────────────────────────────────────

@app.post("/experiments/{experiment_id}/reproduce", response_model=JobResponse, dependencies=AUTH)
async def reproduce(experiment_id: str, atol: float | None = None):
    """
    Re-run an experiment from its stored snapshot.

    Uses the original resolved_spec, input and parameters — independent
    of the current registry state — and records the dissmodel version
    installed now. When the run ends, the worker compares its output with
    the original and stores the result in ``metrics['reproduction']``
    (see GET /experiments/{id}). The verdict is ``identical``,
    ``values_identical``, ``equivalent`` or ``differs``; ``equivalent`` only
    exists when the caller declares an absolute tolerance with ``?atol=``.
    """
    original   = _load_record(experiment_id)
    new_record = build_reproduction(original, atol=atol)
    _enqueue(new_record)
    return _to_response(new_record)


@app.get("/experiments/{experiment_id}", dependencies=AUTH)
async def get_experiment(experiment_id: str):
    """Full ExperimentRecord: provenance, artifacts, metrics and logs."""
    record = _load_record(experiment_id)
    return {**record.model_dump(mode="json"), "output_sha256": record.output_sha256}


@app.post("/experiments/{experiment_id}/publish", dependencies=AUTH)
async def publish(experiment_id: str):
    """
    Export a reproducibility package (spec + record + output path).
    Full Zenodo deposit is post-MVP — returns the package as JSON for now.
    """
    record = _load_record(experiment_id)
    if record.status != "completed":
        raise HTTPException(status_code=400, detail="Only completed experiments can be published")

    return {
        "experiment_id": record.experiment_id,
        "model_name":    record.model_name,
        "model_commit":  record.model_commit,
        "code_version":  record.code_version,
        "input":         record.source.model_dump(),
        "column_map":    record.column_map,
        "band_map":      record.band_map,
        "parameters":    record.parameters,
        "resolved_spec": record.resolved_spec,
        "period":        record.period,
        "output_path":   record.output_path,
        "output_sha256": record.output_sha256,
        "artifacts":     record.artifacts,
        "metrics":       record.metrics,
        "logs":          record.logs,
        "note":          "Zenodo deposit not yet implemented — save this JSON for reproducibility",
    }


# ── Data upload ───────────────────────────────────────────────────────────────

_UNSAFE_CHARS = re.compile(r"[^A-Za-z0-9._-]")


def _safe_segment(value: str) -> str:
    """One path segment with only letters, digits, '.', '_' and '-'."""
    segment = _UNSAFE_CHARS.sub("_", value.strip())
    if segment in ("", ".", ".."):
        raise HTTPException(status_code=400, detail=f"Invalid name: {value!r}")
    return segment


def _upload_max_bytes() -> int:
    try:
        return max(1, int(os.getenv("DISSMODEL_UPLOAD_MAX_MB", "512"))) * 1024 * 1024
    except ValueError:
        return 512 * 1024 * 1024


@app.post("/data/upload", dependencies=AUTH)
async def upload_dataset(
    file:  Annotated[UploadFile, File()],
    label: Annotated[str, Form()],
):
    """
    Upload a dataset to MinIO, up to DISSMODEL_UPLOAD_MAX_MB (default 512).
    For larger files, use mc directly.

    ``label`` may have several segments (``acre/lab1``); each segment and the
    file name keep only letters, digits, '.', '_' and '-'.
    """
    label_path = "/".join(_safe_segment(part) for part in label.split("/") if part.strip())
    if not label_path:
        raise HTTPException(status_code=400, detail="label is empty")
    filename = _safe_segment(posixpath.basename((file.filename or "").replace("\\", "/")))
    path     = f"inputs/{label_path}/{filename}"

    # Starlette keeps the upload in a temporary file; hash and measure it in
    # chunks and hand the file to MinIO, instead of reading it all into memory.
    max_bytes = _upload_max_bytes()
    digest    = hashlib.sha256()
    size      = 0
    while chunk := await file.read(1024 * 1024):
        size += len(chunk)
        if size > max_bytes:
            raise HTTPException(
                status_code=413,
                detail=f"File larger than {max_bytes // (1024 * 1024)} MB; copy it with mc instead",
            )
        digest.update(chunk)
    await file.seek(0)

    minio_client.put_object(
        bucket_name  = "dissmodel-inputs",
        object_name  = path,
        data         = file.file,
        length       = size,
        content_type = file.content_type or "application/octet-stream",
    )

    logger.info(f"Uploaded {path} ({size/1e6:.1f} MB)")

    return {
        "uri":      f"s3://dissmodel-inputs/{path}",
        "label":    label_path,
        "checksum": digest.hexdigest(),
        "size_mb":  round(size / 1e6, 2),
    }


def _presign_url(bucket: str, key: str, expires_seconds: int = 3600) -> str:
    """Gera presigned URL sem conexão de rede — cálculo local puro."""
    server_url = os.getenv("MINIO_URL", "http://localhost:19000").rstrip("/")
    access_key = os.getenv("MINIO_ACCESS_KEY", "inpe_admin")
    secret_key = os.getenv("MINIO_SECRET_KEY", "inpe_secret_2024")

    now        = datetime.now(UTC)
    date_stamp = now.strftime("%Y%m%d")
    amz_date   = now.strftime("%Y%m%dT%H%M%SZ")
    region     = "us-east-1"
    service    = "s3"

    credential = f"{access_key}/{date_stamp}/{region}/{service}/aws4_request"

    params = {
        "X-Amz-Algorithm":     "AWS4-HMAC-SHA256",
        "X-Amz-Credential":    credential,
        "X-Amz-Date":          amz_date,
        "X-Amz-Expires":       str(expires_seconds),
        "X-Amz-SignedHeaders": "host",
    }

    host        = urlparse(server_url).netloc
    canonical   = f"GET\n/{bucket}/{quote(key, safe='/')}\n{urlencode(sorted(params.items()))}\nhost:{host}\n\nhost\nUNSIGNED-PAYLOAD"
    string2sign = f"AWS4-HMAC-SHA256\n{amz_date}\n{date_stamp}/{region}/{service}/aws4_request\n{hashlib.sha256(canonical.encode()).hexdigest()}"

    def _sign(key: bytes, msg: str) -> bytes:
        return hmac.new(key, msg.encode(), hashlib.sha256).digest()

    signing_key = _sign(
        _sign(_sign(_sign(f"AWS4{secret_key}".encode(), date_stamp), region), service),
        "aws4_request",
    )
    signature = hmac.new(signing_key, string2sign.encode(), hashlib.sha256).hexdigest()

    params["X-Amz-Signature"] = signature
    return f"{server_url}/{bucket}/{quote(key, safe='/')  }?{urlencode(sorted(params.items()))}"

# Buckets a download link may point to, and the longest validity (hours).
DOWNLOAD_BUCKETS = frozenset({"dissmodel-inputs", "dissmodel-outputs"})


def _download_max_hours() -> int:
    try:
        return max(1, int(os.getenv("DISSMODEL_DOWNLOAD_MAX_HOURS", "24")))
    except ValueError:
        return 24


@app.get("/download", dependencies=AUTH)
async def get_presigned_url(uri: str, expires_hours: int = 1):
    if not uri.startswith("s3://"):
        raise HTTPException(status_code=400, detail="URI deve começar com s3://")

    clean = uri.removeprefix("s3://")
    if "/" not in clean:
        raise HTTPException(status_code=400, detail="Formato inválido — esperado s3://bucket/objeto")

    bucket, key = clean.split("/", 1)

    if bucket not in DOWNLOAD_BUCKETS:
        raise HTTPException(
            status_code=403,
            detail=f"Bucket não permitido; use {' ou '.join(sorted(DOWNLOAD_BUCKETS))}",
        )
    if not key or key.startswith("/") or ".." in key.split("/"):
        raise HTTPException(status_code=400, detail="Nome de objeto inválido")

    max_hours = _download_max_hours()
    if not 1 <= expires_hours <= max_hours:
        raise HTTPException(status_code=400, detail=f"expires_hours deve estar entre 1 e {max_hours}")

    try:
        url = _presign_url(bucket, key, expires_seconds=expires_hours * 3600)
    except Exception as e:
        logger.exception("Could not presign %s", uri)
        raise HTTPException(status_code=500, detail="Não foi possível gerar o link") from e

    return {"url": url, "expires_in_hours": expires_hours}

# ── Admin ─────────────────────────────────────────────────────────────────────

@app.post("/admin/sync", dependencies=AUTH)
async def admin_sync():
    """
    Try a ``git pull`` of dissmodel-configs and report the commit new jobs will record.

    In the Docker stack the checkout is read-only here and is updated by
    the configs-sync sidecar; specs are read from disk on every request,
    so a pull by the sidecar takes effect immediately.
    """
    return sync_configs()


# ── Error handlers ────────────────────────────────────────────────────────────

@app.exception_handler(HTTPException)
async def http_exception_handler(request, exc):
    return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})


@app.exception_handler(Exception)
async def general_exception_handler(request, exc):
    logger.error(f"Unhandled exception: {exc}")
    return JSONResponse(status_code=500, content={"detail": "Internal server error"})


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)  # nosec B104