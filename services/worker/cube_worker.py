# services/worker/cube_worker.py
"""
Redis consumer that builds and deletes cubes (see ``worker.cubes``).

    python -m worker.cube_worker

``queue:cubes`` holds ``build:<id>`` and ``delete:<id>`` items. As in the
model worker, an item is moved (not popped) to this worker's processing
list and removed when it ends; at start-up whatever this worker left there
goes back to the queue. The cube's state is the JSON in ``cube:<id>``.

Each cube worker keeps a heartbeat key, ``cube-worker:alive:<WORKER_ID>``,
alive while it runs (also during a build that takes an hour). A worker id is
the container's host name, so a container recreated by ``up --build`` comes
back with another id and would never see what the old one left behind. At
start, and every minute, a worker therefore also takes back what workers
without a heartbeat left: their processing lists, and the cubes they left
``building`` (back to ``pending``, the half-built folder removed). The
sources already downloaded stay in DisSCube's cache.
"""
from __future__ import annotations

import json
import logging
import os
import socket
import threading
import time
from datetime import UTC, datetime
from pathlib import Path

import redis

from worker.cubes import (
    CUBE_KEY_PREFIX,
    CUBE_PROCESSING_PREFIX,
    CUBE_QUEUE,
    CUBE_TIF,
    CUBE_WORKER_ALIVE_PREFIX,
    HEARTBEAT_TTL,
    MANIFEST,
    build_cube,
    cube_dir,
    delete_cube,
    remove_partial_builds,
    worker_alive,
)

logging.basicConfig(
    level  = os.getenv("DISSMODEL_LOG_LEVEL", "INFO"),
    format = "%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

WORKER_ID = os.getenv("WORKER_ID") or socket.gethostname()
PROCESSING = f"{CUBE_PROCESSING_PREFIX}{WORKER_ID}"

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
    if state.get("status") == "ready":
        logger.info(f"[{WORKER_ID}] Cube {cid[:12]} is already built: second queue item skipped")
        return
    if (state.get("status") == "building" and state.get("worker") != WORKER_ID
            and worker_alive(redis_client, state.get("worker"))):
        logger.info(f"[{WORKER_ID}] Cube {cid[:12]} is being built by {state['worker']}: skipped")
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
    expected = state.get("expected_values_sha256")
    if expected and manifest["values_sha256"] != expected:
        # An official recipe that gave other content: kept on the volume to
        # look at, never served to a job (only ``ready`` cubes are read).
        state.update(status="failed", finished_at=now(), values_sha256=manifest["values_sha256"],
                     variables=manifest["variables"], disscube=manifest["disscube"],
                     environment=manifest.get("environment"),
                     error=(f"content differs from the official recipe '{state.get('official')}': "
                            f"values_sha256 {manifest['values_sha256'][:12]}, expected {expected[:12]} "
                            "(other library versions change the last bits: is the worker image built "
                            "from requirements.lock? see docs/cubes.md)"))
        save(state)
        logger.error(f"[{WORKER_ID}] Cube {cid[:12]}: {state['error']}")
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


def heartbeat(stop: threading.Event) -> None:
    """Keep ``cube-worker:alive:<WORKER_ID>`` alive until ``stop`` is set."""
    key = f"{CUBE_WORKER_ALIVE_PREFIX}{WORKER_ID}"
    while True:
        try:
            redis_client.set(key, now(), ex=HEARTBEAT_TTL)
        except Exception as exc:  # noqa: BLE001 — Redis back later: try again
            logger.warning(f"[{WORKER_ID}] Heartbeat not saved: {exc}")
        if stop.wait(HEARTBEAT_TTL / 4):
            redis_client.delete(key)
            return


def _queued(cid: str) -> bool:
    return redis_client.lpos(CUBE_QUEUE, f"build:{cid}") is not None


def recover() -> None:
    """
    Put back in the queue what this worker left in its processing list,
    what workers without a heartbeat left in theirs, and the cubes left
    ``building`` by a worker that is gone (or by this one, before it
    restarted: this runs between builds, never during one).
    """
    while (item := redis_client.rpop(PROCESSING)) is not None:
        redis_client.rpush(CUBE_QUEUE, str(item))
        logger.warning(f"[{WORKER_ID}] Requeued {item}")
    for key in list(redis_client.scan_iter(f"{CUBE_PROCESSING_PREFIX}*")):
        other = str(key)[len(CUBE_PROCESSING_PREFIX):]
        if other == WORKER_ID or worker_alive(redis_client, other):
            continue
        while (item := redis_client.rpop(key)) is not None:
            redis_client.rpush(CUBE_QUEUE, str(item))
            logger.warning(f"[{WORKER_ID}] Requeued {item}, left by worker {other} (no heartbeat)")
    for key in list(redis_client.scan_iter(f"{CUBE_KEY_PREFIX}*")):
        raw = redis_client.get(key)
        try:
            state = json.loads(str(raw)) if raw else None
        except ValueError:
            continue
        if not isinstance(state, dict) or state.get("status") != "building" or "id" not in state:
            continue
        left_by = state.get("worker")
        if left_by != WORKER_ID and worker_alive(redis_client, left_by):
            continue
        cid = state["id"]
        state.update(status="pending", worker=None, started_at=None,
                     error=f"build interrupted (worker {left_by} stopped); queued again at {now()}")
        save(state)
        if not _queued(cid):
            redis_client.rpush(CUBE_QUEUE, f"build:{cid}")
        removed = remove_partial_builds(cid)
        logger.warning(f"[{WORKER_ID}] Cube {cid[:12]} was left building by {left_by}: queued again"
                       + (f", {removed} half-built folder(s) removed" if removed else ""))


def official_interval() -> float | None:
    """Seconds between looks at the registry for new official cubes; None when turned off."""
    from worker.storage import env_flag

    if not env_flag("DISSMODEL_OFFICIAL_AUTOBUILD", True):
        return None
    try:
        return max(30.0, float(os.getenv("DISSMODEL_OFFICIAL_SYNC_INTERVAL", "300")))
    except ValueError:
        return 300.0


def queue_official() -> None:
    """Queue the official cubes of the registry that this server has not built yet."""
    from worker.official_cubes import queue_missing

    try:
        names = queue_missing(redis_client)
    except Exception as exc:  # noqa: BLE001 — a broken registry must not stop the worker
        logger.warning(f"[{WORKER_ID}] Could not read the official cubes: {exc}")
        return
    for name in names:
        logger.info(f"[{WORKER_ID}] Official cube '{name}' is new in the registry: queued")


def check_cache_layout() -> None:
    """
    DisSCube 0.6.1 looks for network_cost targets in its default cache
    (pooch.os_cache("disscube")/raw), not in DISSCUBE_CACHE_DIR. When the two
    differ, a variable such as Open LUCC's e_connport comes out all NaN.
    The compose files set XDG_CACHE_HOME so that they are the same folder.
    """
    custom = os.getenv("DISSCUBE_CACHE_DIR") or os.getenv("DISSCUBE_CACHE")
    if not custom:
        return
    try:
        import pooch

        default = Path(pooch.os_cache("disscube")).resolve()
    except Exception:  # noqa: BLE001
        return
    if Path(custom).resolve() != default:
        logger.warning(
            f"[{WORKER_ID}] DISSCUBE_CACHE_DIR={custom} differs from DisSCube's default cache {default}; "
            "network_cost targets are read from the default one. Set XDG_CACHE_HOME so that "
            "$XDG_CACHE_HOME/disscube is DISSCUBE_CACHE_DIR (see docs/deployment.md)."
        )


def main() -> None:
    logger.info(f"Cube worker {WORKER_ID} starting")
    check_cache_layout()
    stop = threading.Event()
    threading.Thread(target=heartbeat, args=(stop,), name="heartbeat", daemon=True).start()
    interval = official_interval()
    next_look = 0.0
    next_recover = 0.0
    while True:
        try:
            if time.monotonic() >= next_recover:
                recover()
                next_recover = time.monotonic() + HEARTBEAT_TTL
            if interval is not None and time.monotonic() >= next_look:
                queue_official()
                next_look = time.monotonic() + interval
            item = redis_client.blmove(CUBE_QUEUE, PROCESSING, 5, "RIGHT", "LEFT")
            if item is None:
                continue
            try:
                process(str(item))
            finally:
                redis_client.lrem(PROCESSING, 0, str(item))
        except KeyboardInterrupt:
            stop.set()
            break
        except Exception as exc:  # noqa: BLE001 — keep the consumer alive
            logger.error(f"[{WORKER_ID}] Unexpected error: {exc}")
            time.sleep(5)


if __name__ == "__main__":
    main()
