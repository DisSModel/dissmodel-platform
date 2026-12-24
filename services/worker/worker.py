# services/worker/worker.py
"""Redis queue consumer: takes experiment ids and runs them."""
from __future__ import annotations

import json
import logging
import os
import socket
import time
from datetime import UTC, datetime

import redis
from dissmodel.executor.schemas import ExperimentRecord

from worker.compare import compare_outputs, summary
from worker.cubes import CUBE_KEY_PREFIX, is_cube_uri, parse_cube_uri
from worker.runner import (
    REPRODUCES_KEY,
    REPRODUCTION_ATOL_KEY,
    JobCancelled,
    JobTimedOut,
    run_experiment,
)
from worker.storage import ensure_buckets

# ── Logging ───────────────────────────────────────────────────────────────────

logging.basicConfig(
    level  = os.getenv("DISSMODEL_LOG_LEVEL", "INFO"),
    format = "%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────

# Unique per container, so several workers can run side by side
# (docker compose up --scale worker=N). WORKER_ID overrides it.
WORKER_ID = os.getenv("WORKER_ID") or socket.gethostname()
QUEUES    = ["queue:high", "queue:normal", "queue:low"]

# A job is moved, not popped, from its queue to this worker's processing
# list, and removed from it only when the job has ended. If the worker dies
# in between, another worker (or this one after a restart) finds the id
# there with no live heartbeat and puts it back in its queue.
PROCESSING_PREFIX = "queue:processing:"
HEARTBEAT_PREFIX  = "worker:alive:"
HEARTBEAT_TTL     = 60      # seconds
CLAIM_PREFIX      = "claim:"    # claim:<id> -> queue the job came from
CANCEL_PREFIX     = "cancel:"   # set by DELETE /job/{id} for a running job
IDLE_SLEEP        = 1.0

# ── Redis ─────────────────────────────────────────────────────────────────────

redis_client = redis.Redis(
    host             = os.getenv("REDIS_HOST", "redis"),
    port             = int(os.getenv("REDIS_PORT", "6379")),
    password         = os.getenv("REDIS_PASSWORD") or None,
    decode_responses = True,
)

# ── Record persistence ────────────────────────────────────────────────────────

def _load_record(experiment_id: str) -> ExperimentRecord:
    raw = redis_client.get(f"experiment:{experiment_id}")
    if not raw:
        raise ValueError(f"Experiment '{experiment_id}' not found in Redis")
    return ExperimentRecord.model_validate_json(raw)


def _save_record(record: ExperimentRecord) -> None:
    redis_client.set(f"experiment:{record.experiment_id}", record.model_dump_json())


# ── Job processing ────────────────────────────────────────────────────────────

def _compare_with_original(record: ExperimentRecord) -> None:
    """For a reproduction, store the comparison with the original run on the record."""
    original_id = record.metrics.get(REPRODUCES_KEY)
    if not original_id or record.status != "completed":
        return
    try:
        original = _load_record(original_id)
    except ValueError as exc:
        record.add_log(f"Warning: cannot compare with the original: {exc}")
        return
    result = compare_outputs(original, record, record.metrics.get(REPRODUCTION_ATOL_KEY))
    changed = aux_inputs_changed(original, record)
    if changed is not None:
        result["aux_inputs_identical"] = not changed
        if changed:
            record.add_log(f"Warning: auxiliary inputs differ from the original: {', '.join(changed)}")
    record.metrics["reproduction"] = result
    record.add_log(summary(result))


def aux_inputs_changed(original: ExperimentRecord, record: ExperimentRecord) -> list[str] | None:
    """
    Keys of ``metrics['aux_inputs']`` whose checksum differs between the two
    runs (missing on one side counts as different); None when the original
    recorded none.
    """
    before = original.metrics.get("aux_inputs") or {}
    if not before:
        return None
    after = record.metrics.get("aux_inputs") or {}
    keys = sorted(set(before) | set(after))
    return [k for k in keys if (before.get(k) or {}).get("sha256") != (after.get(k) or {}).get("sha256")]


def _processing_key(worker_id: str = WORKER_ID) -> str:
    return f"{PROCESSING_PREFIX}{worker_id}"


def heartbeat() -> None:
    redis_client.set(f"{HEARTBEAT_PREFIX}{WORKER_ID}", datetime.now(UTC).isoformat(), ex=HEARTBEAT_TTL)


def claim_next() -> str | None:
    """Move the next job id, in priority order, to this worker's processing list."""
    for queue in QUEUES:
        experiment_id = redis_client.lmove(queue, _processing_key(), "RIGHT", "LEFT")
        if experiment_id:
            redis_client.set(f"{CLAIM_PREFIX}{experiment_id}", queue)
            return str(experiment_id)
    return None


def release(experiment_id: str) -> None:
    redis_client.lrem(_processing_key(), 0, experiment_id)
    redis_client.delete(f"{CLAIM_PREFIX}{experiment_id}")


def recover_orphans(include_self: bool = False) -> list[str]:
    """
    Put back in their queues the jobs of workers that stopped mid-run.

    A processing list belongs to a dead worker when its heartbeat key has
    expired; this worker's own list counts only at start-up
    (``include_self``), when whatever is in it was left by a crash. The
    job goes to the front of its queue and its record says why.
    """
    requeued: list[str] = []
    for key in redis_client.scan_iter(match=f"{PROCESSING_PREFIX}*"):
        worker_id = str(key)[len(PROCESSING_PREFIX):]
        if worker_id == WORKER_ID and not include_self:
            continue
        if worker_id != WORKER_ID and redis_client.exists(f"{HEARTBEAT_PREFIX}{worker_id}"):
            continue
        while True:
            experiment_id = redis_client.rpop(key)
            if not experiment_id:
                break
            experiment_id = str(experiment_id)
            queue = redis_client.get(f"{CLAIM_PREFIX}{experiment_id}") or "queue:normal"
            try:
                record = _load_record(experiment_id)
            except ValueError:
                continue
            if record.status in ("completed", "failed", "cancelled"):
                continue
            record.status = "pending"
            record.add_log(f"Requeued: worker {worker_id} stopped while running it")
            _save_record(record)
            redis_client.rpush(str(queue), experiment_id)   # front of the line
            requeued.append(experiment_id)
            logger.warning(f"[{WORKER_ID}] Requeued experiment={experiment_id} from {worker_id}")
    return requeued


def _cancel_requested(experiment_id: str) -> bool:
    heartbeat()   # called every poll while a job runs
    return bool(redis_client.exists(f"{CANCEL_PREFIX}{experiment_id}"))


def _cube_problem(uri: str) -> str | None:
    """Why a cube:// input cannot be read now, or None."""
    try:
        cid, _ = parse_cube_uri(uri)
    except ValueError as exc:
        return str(exc)
    raw = redis_client.get(f"{CUBE_KEY_PREFIX}{cid}")
    status = json.loads(str(raw)).get("status") if raw else "unknown"
    return None if status == "ready" else f"cube {cid[:12]} is {status}, not ready"


def process_job(experiment_id: str) -> None:
    """Run one queued experiment and store the updated record."""
    logger.info(f"[{WORKER_ID}] Processing experiment={experiment_id}")

    try:
        record = _load_record(experiment_id)
    except ValueError as exc:
        logger.error(f"[{WORKER_ID}] {exc}")
        return

    # DELETE /job/{id} removes queued ids; this covers one claimed meanwhile.
    if record.status == "cancelled":
        logger.info(f"[{WORKER_ID}] Skipping cancelled experiment={experiment_id}")
        return

    # A cube read by reference must be built (the API checks it too, but a
    # cube can be deleted or rebuilt while the job waits in the queue).
    if is_cube_uri(record.source.uri):
        problem = _cube_problem(record.source.uri)
        if problem:
            record.status = "failed"
            record.add_log(f"Failed: {problem}")
            _save_record(record)
            logger.error(f"[{WORKER_ID}] {experiment_id}: {problem}")
            return

    # Visible to GET /job/{id} while the job runs (it stayed "pending" before).
    record.status = "running"
    record.metrics["started_at"] = datetime.now(UTC).isoformat()
    record.metrics["worker"] = WORKER_ID
    record.add_log(f"Started on {WORKER_ID}")
    _save_record(record)

    def on_progress(phase: str) -> None:
        record.metrics["phase"] = phase
        _save_record(record)

    try:
        completed = run_experiment(
            record,
            on_progress   = on_progress,
            should_cancel = lambda: _cancel_requested(experiment_id),
        )
    except JobCancelled:
        record.status = "cancelled"
        _save_record(record)
        redis_client.delete(f"{CANCEL_PREFIX}{experiment_id}")
        logger.info(f"[{WORKER_ID}] Cancelled experiment={experiment_id} while running")
        return
    except Exception as exc:  # noqa: BLE001 — any failure is recorded on the job
        record.status = "failed"
        if not isinstance(exc, JobTimedOut):
            # The full stderr is already in the logs (run_experiment); keep the last line here.
            lines = str(exc).strip().splitlines()
            record.add_log(f"Failed: {lines[-1] if lines else repr(exc)}")
        _save_record(record)
        logger.error(f"[{WORKER_ID}] Failed experiment={experiment_id}: {exc}")
        return

    completed.metrics["started_at"] = record.metrics["started_at"]
    completed.metrics["finished_at"] = datetime.now(UTC).isoformat()
    completed.metrics["worker"] = WORKER_ID
    completed.metrics["phase"] = "done"
    _compare_with_original(completed)
    _save_record(completed)
    logger.info(
        f"[{WORKER_ID}] Completed experiment={experiment_id} output={completed.output_path}"
    )


# ── Main loop ─────────────────────────────────────────────────────────────────

def main() -> None:
    logger.info(f"Worker {WORKER_ID} starting")
    logger.info(f"Redis: {os.getenv('REDIS_HOST', 'redis')}:{os.getenv('REDIS_PORT', '6379')}")
    logger.info(f"Queues: {QUEUES}")

    ensure_buckets()
    heartbeat()
    recover_orphans(include_self=True)
    last_recovery = time.monotonic()

    while True:
        try:
            heartbeat()
            if time.monotonic() - last_recovery > HEARTBEAT_TTL:
                recover_orphans()
                last_recovery = time.monotonic()

            experiment_id = claim_next()
            if not experiment_id:
                time.sleep(IDLE_SLEEP)
                continue
            try:
                process_job(experiment_id)
            finally:
                release(experiment_id)

        except KeyboardInterrupt:
            logger.info(f"Worker {WORKER_ID} shutting down")
            break

        except Exception as exc:  # noqa: BLE001 — keep the consumer alive
            logger.error(f"[{WORKER_ID}] Unexpected error: {exc}")
            time.sleep(5)


if __name__ == "__main__":
    main()
