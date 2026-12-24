# services/worker/pipeline_worker.py
"""
Redis consumer that runs pipelines (see ``worker.pipelines``).

    python -m worker.pipeline_worker

``queue:pipelines`` holds pipeline ids; the state is the JSON in
``pipeline:<id>``. For each pipeline the worker reads the cube from the
cubes volume (in the layout ``disscube export`` writes, see
``worker.cubes.export_input``), runs each registered step in its own
folder (``worker.steps.run_step``), copies every output to
``s3://dissmodel-outputs/pipelines/<id>/<step>/<file>`` with its SHA-256,
and finally queues the model as an ordinary job, whose record carries the
chain in ``metrics["pipeline"]``. The model worker runs that job; the API
follows it when GET /pipelines/{id} is asked.
"""
from __future__ import annotations

import json
import logging
import os
import socket
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path

import redis

from worker.api_registry import configs_head, configs_path
from worker.cubes import export_input, parse_cube_uri
from worker.pipelines import PIPELINE_KEY_PREFIX, PIPELINE_QUEUE, chain
from worker.steps import StepError, load_step, run_step

logging.basicConfig(
    level  = os.getenv("DISSMODEL_LOG_LEVEL", "INFO"),
    format = "%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

WORKER_ID = os.getenv("WORKER_ID") or socket.gethostname()
PROCESSING = f"queue:processing:pipelines:{WORKER_ID}"
CANCEL_PREFIX = "cancel:pipeline:"

redis_client = redis.Redis(
    host             = os.getenv("REDIS_HOST", "redis"),
    port             = int(os.getenv("REDIS_PORT", "6379")),
    password         = os.getenv("REDIS_PASSWORD") or None,
    decode_responses = True,
)


class PipelineCancelled(Exception):
    pass


def now() -> str:
    return datetime.now(UTC).isoformat()


def load(pid: str) -> dict | None:
    raw = redis_client.get(f"{PIPELINE_KEY_PREFIX}{pid}")
    return json.loads(str(raw)) if raw else None


def save(state: dict) -> None:
    redis_client.set(f"{PIPELINE_KEY_PREFIX}{state['id']}", json.dumps(state, default=str))


def _stage(state: dict, sid: str) -> dict:
    return next(st for st in state["stages"] if st["id"] == sid)


def _check_cancel(pid: str) -> None:
    if redis_client.exists(f"{CANCEL_PREFIX}{pid}"):
        raise PipelineCancelled()


def _upload(local: str, key: str) -> str:
    from worker.storage import upload_file

    return upload_file(local, key)


def _cube_file(cube_uri: str, work: Path) -> tuple[str, dict]:
    """The cube for the first step, in DisSCube's export layout (a subset of bands if vars was given)."""
    cid, names = parse_cube_uri(cube_uri)
    path, info = export_input(cid, str(work))
    if not names:
        return path, info
    import rasterio

    out = work / f"export_{cid[:12]}_vars.tif"
    with rasterio.open(path) as src:
        index = {d: i for i, d in enumerate(src.descriptions, start=1) if d}
        profile = src.profile.copy()
        profile.update(count=len(names))
        with rasterio.open(out, "w", **profile) as dst:
            dst.update_tags(**src.tags())
            for j, name in enumerate(names, start=1):
                dst.write(src.read(index[name]), j)
                dst.set_band_description(j, name)
                dst.update_tags(j, **src.tags(index[name]))
    info["variables"] = names
    return str(out), info


def _queue_model(state: dict, artifacts: dict) -> str:
    from worker.runner import build_record_from_spec

    planned = state["plan"]
    model = planned["model"]
    params = dict(model["parameters"])
    params.update({p: artifacts[ref]["uri"] for p, ref in model["files"].items()})
    record = build_record_from_spec(
        model_name    = model["name"],
        spec          = model["resolved_spec"],
        model_commit  = state.get("configs_commit") or "unknown",
        input_dataset = artifacts[model["input"]]["uri"],
        parameters    = params,
        band_map      = model["band_map"],
    )
    record.metrics["pipeline"] = chain(state)
    if model["input"] == "cube" and state.get("cube_request"):
        record.metrics["cube_request"] = state["cube_request"]
    record.add_log(f"Inputs made by pipeline {state['id'][:8]} ({planned['name']})")
    redis_client.set(f"experiment:{record.experiment_id}", record.model_dump_json())
    redis_client.lpush(f"queue:{state.get('priority') or 'normal'}", record.experiment_id)
    return record.experiment_id


def process(pid: str) -> None:
    state = load(pid)
    if state is None:
        logger.error(f"[{WORKER_ID}] Unknown pipeline {pid}")
        return
    if state.get("status") != "pending":
        logger.info(f"[{WORKER_ID}] Skipping pipeline {pid} ({state.get('status')})")
        return
    state.update(status="running", started_at=now(), worker=WORKER_ID)
    save(state)
    configs = configs_path()
    current = "cube"
    try:
        with tempfile.TemporaryDirectory(prefix=f"pipeline-{pid[:8]}-") as tmp:
            work = Path(tmp)
            st = _stage(state, "cube")
            st.update(status="running", started_at=now())
            save(state)
            path, info = _cube_file(state["cube_uri"], work)
            artifacts = {"cube": {"path": path, "uri": state["cube_uri"], "sha256": info["export_sha256"]}}
            info["cube_id"] = info.pop("id")
            st.update(status="done", finished_at=now(), uri=state["cube_uri"], **info)
            save(state)

            for planned in state["plan"]["steps"]:
                current = planned["id"]
                _check_cancel(pid)
                st = _stage(state, current)
                st.update(status="running", started_at=now())
                save(state)
                step = load_step(configs, planned["use"])
                if step["_toml_sha256"] != planned["step"]["step_toml_sha256"]:
                    raise StepError(f"step '{planned['use']}' changed in the registry since the pipeline was sent")
                inputs = {k: artifacts[ref]["path"] for k, ref in planned["inputs"].items()}
                result = run_step(step, inputs, work / current)
                outputs = {}
                for name, out in result["outputs"].items():
                    uri = _upload(out["path"], f"pipelines/{pid}/{current}/{out['file']}")
                    artifacts[f"{current}.{name}"] = {"path": out["path"], "uri": uri, "sha256": out["sha256"]}
                    outputs[name] = {"uri": uri, "file": out["file"], "sha256": out["sha256"]}
                checks = {}
                for name, out in outputs.items():
                    want = state["plan"]["expected"].get(f"{current}.{name}")
                    if want:
                        checks[name] = {"expected": want, "matches": want == out["sha256"]}
                st.update(status="done", finished_at=now(), seconds=result["seconds"], outputs=outputs,
                          inputs=result["inputs"], log=result["log"], checks=checks or None)
                save(state)

            current = "model"
            _check_cancel(pid)
            st = _stage(state, "model")
            experiment_id = _queue_model(state, artifacts)
            st.update(status="queued", experiment_id=experiment_id, queued_at=now())
            state.update(status="model", experiment_id=experiment_id)
            save(state)
            logger.info(f"[{WORKER_ID}] Pipeline {pid[:8]}: model queued as {experiment_id}")
    except PipelineCancelled:
        _stage(state, current)["status"] = "cancelled"
        state.update(status="cancelled", finished_at=now())
        save(state)
        redis_client.delete(f"{CANCEL_PREFIX}{pid}")
    except Exception as exc:  # noqa: BLE001 — any failure is recorded on the pipeline
        lines = str(exc).strip().splitlines()
        message = lines[-1] if lines else repr(exc)
        _stage(state, current).update(status="failed", finished_at=now(), error=message)
        state.update(status="failed", finished_at=now(), error=f"{current}: {message}")
        save(state)
        logger.error(f"[{WORKER_ID}] Pipeline {pid[:8]} failed at {current}: {exc}")


def recover() -> None:
    """Put back in the queue what this worker left in its processing list (its state goes back to pending)."""
    while (pid := redis_client.rpop(PROCESSING)) is not None:
        state = load(str(pid))
        if state and state.get("status") == "running":
            state["status"] = "pending"
            for st in state["stages"]:
                if st["status"] == "running":
                    st["status"] = "pending"
            save(state)
        redis_client.rpush(PIPELINE_QUEUE, str(pid))
        logger.warning(f"[{WORKER_ID}] Requeued pipeline {pid}")


def main() -> None:
    logger.info(f"Pipeline worker {WORKER_ID} starting (registry {configs_path()}, {configs_head()})")
    recover()
    while True:
        try:
            pid = redis_client.blmove(PIPELINE_QUEUE, PROCESSING, 5, "RIGHT", "LEFT")
            if pid is None:
                continue
            try:
                process(str(pid))
            finally:
                redis_client.lrem(PROCESSING, 0, str(pid))
        except KeyboardInterrupt:
            break
        except Exception as exc:  # noqa: BLE001 — keep the consumer alive
            logger.error(f"[{WORKER_ID}] Unexpected error: {exc}")
            time.sleep(5)


if __name__ == "__main__":
    main()
