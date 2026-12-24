# services/worker/cube_worker.py
"""
Redis consumer that builds and deletes cubes (see ``worker.cubes``).

    python -m worker.cube_worker

``queue:cubes`` holds ``build:<id>`` and ``delete:<id>`` items. As in the
model worker, an item is moved (not popped) to this worker's processing
list and removed when it ends; at start-up whatever this worker left there
goes back to the queue. The cube's state is the JSON in ``cube:<id>``.
"""
from __future__ import annotations

import json
import logging
import os
import socket
import time
from datetime import UTC, datetime

import redis

from worker.cubes import (
    CUBE_KEY_PREFIX,
    CUBE_QUEUE,
    CUBE_TIF,
    MANIFEST,
    build_cube,
    cube_dir,
    delete_cube,
)

logging.basicConfig(
    level  = os.getenv("DISSMODEL_LOG_LEVEL", "INFO"),
    format = "%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

WORKER_ID = os.getenv("WORKER_ID") or socket.gethostname()
PROCESSING = f"queue:processing:cubes:{WORKER_ID}"

redis_client = redis.Redis(
    host             = os.getenv("REDIS_HOST", "redis"),
    port             = int(os.getenv("REDIS_PORT", "6379")),
    password         = os.getenv("REDIS_PASSWORD") or None,
    decode_responses = True,
)


def now() -> str:
    return datetime.now(UTC).isoformat()


def load(cid: str) -> dict | None:
    raw = redis_client.get(f"{CUBE_KEY_PREFIX}{cid}")
    return json.loads(str(raw)) if raw else None


def save(state: dict) -> None:
    redis_client.set(f"{CUBE_KEY_PREFIX}{state['id']}", json.dumps(state))


def publish(cid: str) -> str | None:
    """
    Copy cube.tif and manifest.json to s3://dissmodel-outputs/cubes/<id>/,
    so they can be downloaded with GET /download (the volume is not
    reachable from outside). DISSMODEL_CUBES_PUBLISH=0 turns it off.
    """
    from worker.storage import env_flag, upload_file

    if not env_flag("DISSMODEL_CUBES_PUBLISH", True):
        return None
    folder = cube_dir(cid)
    upload_file(str(folder / MANIFEST), f"cubes/{cid}/{MANIFEST}", "application/json")
    return upload_file(str(folder / CUBE_TIF), f"cubes/{cid}/{CUBE_TIF}", "image/tiff")


def process(item: str) -> None:
    op, _, cid = item.partition(":")
    state = load(cid)
    if op == "delete":
        removed = delete_cube(cid)
        redis_client.delete(f"{CUBE_KEY_PREFIX}{cid}")
        logger.info(f"[{WORKER_ID}] Deleted cube {cid[:12]} (files removed: {removed})")
        return
    if op != "build" or state is None:
        logger.error(f"[{WORKER_ID}] Ignoring queue item {item!r}")
        return

    state.update(status="building", started_at=now(), worker=WORKER_ID, error=None)
    save(state)
    logger.info(f"[{WORKER_ID}] Building cube {cid[:12]}")
    try:
        manifest = build_cube(cid, state["pipeline_toml"], state.get("sources_toml"))
    except Exception as exc:  # noqa: BLE001 — any failure is recorded on the cube
        lines = str(exc).strip().splitlines()
        state.update(status="failed", finished_at=now(), error=lines[-1] if lines else repr(exc))
        save(state)
        logger.error(f"[{WORKER_ID}] Cube {cid[:12]} failed: {exc}")
        return
    try:
        state["s3_uri"] = publish(cid)
    except Exception as exc:  # noqa: BLE001 — the cube is usable on the volume anyway
        state["publish_error"] = str(exc)
        logger.warning(f"[{WORKER_ID}] Cube {cid[:12]} not copied to MinIO: {exc}")
    state.update(
        status      = "ready",
        finished_at = now(),
        variables   = manifest["variables"],
        cube_sha256 = manifest["cube_sha256"],
        values_sha256 = manifest["values_sha256"],
        disscube    = manifest["disscube"],
        grid        = manifest["grid"],
        bands       = manifest["bands"],
        bbox_wgs84  = manifest["bbox_wgs84"],
        built_at    = manifest["built_at"],
    )
    save(state)
    logger.info(f"[{WORKER_ID}] Cube {cid[:12]} ready: {len(manifest['variables'])} variables")


def recover() -> None:
    """Put back in the queue what this worker left in its processing list."""
    while (item := redis_client.rpop(PROCESSING)) is not None:
        redis_client.rpush(CUBE_QUEUE, str(item))
        logger.warning(f"[{WORKER_ID}] Requeued {item}")


def main() -> None:
    logger.info(f"Cube worker {WORKER_ID} starting")
    recover()
    while True:
        try:
            item = redis_client.blmove(CUBE_QUEUE, PROCESSING, 5, "RIGHT", "LEFT")
            if item is None:
                continue
            try:
                process(str(item))
            finally:
                redis_client.lrem(PROCESSING, 0, str(item))
        except KeyboardInterrupt:
            break
        except Exception as exc:  # noqa: BLE001 — keep the consumer alive
            logger.error(f"[{WORKER_ID}] Unexpected error: {exc}")
            time.sleep(5)


if __name__ == "__main__":
    main()
