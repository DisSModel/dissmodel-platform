"""Cubes as a resource: build once, read by reference with cube://."""
from __future__ import annotations

import json
from pathlib import Path

import fakeredis
import pytest
from dissmodel.executor.schemas import JobRequest

from worker.runner import build_record, run_experiment
from worker.tests.test_runner import QUICKSTART, _quickstart_pipeline


@pytest.fixture
def cubes_env(platform_env, tmp_path, monkeypatch):
    monkeypatch.setenv("DISSMODEL_CUBES_ROOT", str(tmp_path / "cubes"))
    monkeypatch.setenv("DISSMODEL_CUBE_FILE_ROOTS", str(QUICKSTART))
    monkeypatch.setenv("DISSCUBE_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setattr("worker.storage.upload_file",
                        lambda local, key, *a: f"s3://dissmodel-outputs/{key}")
    return Path(_quickstart_pipeline(tmp_path, QUICKSTART)).read_text()


def test_cube_id_and_uri():
    from worker.cubes import cube_id, parse_cube_uri

    a = cube_id("x")
    assert a == cube_id("x") != cube_id("x", "y")
    assert parse_cube_uri(f"cube://{a}") == (a, None)
    assert parse_cube_uri(f"cube://{a}?vars=f,d") == (a, ["f", "d"])
    for bad in ("cube://../../etc", "cube://ABC", "s3://x"):
        with pytest.raises(ValueError):
            parse_cube_uri(bad)


def test_pipeline_checks():
    from worker.cubes import check_pipeline

    with pytest.raises(ValueError, match="sha256"):
        check_pipeline('[[source]]\nid = "x"\ntype = "file"\npath = "a.nc"\nurl = "https://e.org/a.nc"\n',
                       need_cache=False)
    with pytest.raises(ValueError, match="url"):
        check_pipeline('[[source]]\nid = "x"\ntype = "file"\npath = "https://e.org/a.tif"\n')
    with pytest.raises(ValueError, match="absolute"):
        check_pipeline('[[source]]\nid = "x"\ntype = "file"\npath = "a.tif"\n')


def test_build_once_and_read_by_reference(cubes_env, tmp_path):
    import rasterio

    from worker import cube_worker
    from worker.cubes import CUBE_KEY_PREFIX, cube_dir, cube_id

    redis = fakeredis.FakeRedis(decode_responses=True)
    cube_worker.redis_client = redis
    cid = cube_id(cubes_env)
    redis.set(f"{CUBE_KEY_PREFIX}{cid}", json.dumps({"id": cid, "status": "pending", "pipeline_toml": cubes_env}))
    cube_worker.process(f"build:{cid}")

    state = json.loads(redis.get(f"{CUBE_KEY_PREFIX}{cid}"))
    assert state["status"] == "ready", state.get("error")
    assert set(state["variables"]) == {"forest_pct", "elev_mean"}
    assert state["s3_uri"] == f"s3://dissmodel-outputs/cubes/{cid}/cube.tif"
    with rasterio.open(cube_dir(cid) / "cube.tif") as ds:
        assert set(ds.descriptions) == {"forest_pct", "elev_mean"}
    assert not [p for p in cube_dir(cid).parent.iterdir() if p.name.startswith(".")]   # no half-built folder

    # Built again: the file differs (export time), the content does not
    from worker.cubes import build_cube
    again = build_cube(cid, cubes_env, None)
    assert again["values_sha256"] == state["values_sha256"]

    # Every variable
    record = run_experiment(build_record(JobRequest(model_name="toy_bands", input_dataset=f"cube://{cid}")))
    assert record.status == "completed", record.logs[-5:]
    assert record.metrics["bands_seen"] == ["elev_mean", "forest_pct"]
    assert record.source.uri == f"cube://{cid}"
    assert record.source.type == "cube"
    assert record.source.checksum == again["cube_sha256"]   # the file of the latest build
    assert record.metrics["cube"]["id"] == cid

    # A subset, renamed for the model with band_map
    req = JobRequest(model_name="toy_bands", input_dataset=f"cube://{cid}?vars=forest_pct",
                     band_map={"f": "forest_pct"})
    record = run_experiment(build_record(req))
    assert record.status == "completed", record.logs[-5:]
    assert record.metrics["bands_seen"] == ["f"]
    assert record.metrics["cube"]["variables"] == ["forest_pct"]
    assert record.source.uri == f"cube://{cid}?vars=forest_pct"

    # Deleting removes files and state
    cube_worker.process(f"delete:{cid}")
    assert not cube_dir(cid).exists() and redis.get(f"{CUBE_KEY_PREFIX}{cid}") is None


def test_failed_build_is_recorded(cubes_env, tmp_path):
    from worker import cube_worker
    from worker.cubes import CUBE_KEY_PREFIX, cube_dir, cube_id

    bad = cubes_env.replace("landuse.tif", "missing.tif")
    redis = fakeredis.FakeRedis(decode_responses=True)
    cube_worker.redis_client = redis
    cid = cube_id(bad)
    redis.set(f"{CUBE_KEY_PREFIX}{cid}", json.dumps({"id": cid, "status": "pending", "pipeline_toml": bad}))
    cube_worker.process(f"build:{cid}")
    state = json.loads(redis.get(f"{CUBE_KEY_PREFIX}{cid}"))
    assert state["status"] == "failed" and state["error"]
    assert not cube_dir(cid).exists()


def test_unknown_cube_fails_the_job(cubes_env):
    record = build_record(JobRequest(model_name="toy_bands", input_dataset="cube://" + "0" * 64))
    with pytest.raises(RuntimeError, match="not built"):
        run_experiment(record)


# ── A cube worker that is gone (container recreated, killed) ─────────────────

def _worker(monkeypatch, redis, worker_id="new-worker"):
    from worker import cube_worker
    from worker.cubes import CUBE_PROCESSING_PREFIX

    monkeypatch.setattr(cube_worker, "redis_client", redis)
    monkeypatch.setattr(cube_worker, "WORKER_ID", worker_id)
    monkeypatch.setattr(cube_worker, "PROCESSING", f"{CUBE_PROCESSING_PREFIX}{worker_id}")
    return cube_worker


def test_recover_takes_back_a_cube_left_building(cubes_env, tmp_path, monkeypatch):
    from worker.cubes import CUBE_KEY_PREFIX, cube_dir, cubes_root

    redis = fakeredis.FakeRedis(decode_responses=True)
    cube_worker = _worker(monkeypatch, redis)
    gone, live = "a" * 64, "b" * 64
    redis.set(f"{CUBE_KEY_PREFIX}{gone}", json.dumps({"id": gone, "status": "building", "worker": "12f326a1c7ad"}))
    redis.set(f"{CUBE_KEY_PREFIX}{live}", json.dumps({"id": live, "status": "building", "worker": "other"}))
    redis.set("cube-worker:alive:other", "now", ex=60)
    redis.rpush("queue:processing:cubes:12f326a1c7ad", f"build:{gone}")
    redis.rpush("queue:processing:cubes:other", f"build:{live}")
    partial = cubes_root() / f".{gone[:12]}-x1y2"
    (partial / "workspace").mkdir(parents=True)
    cache = tmp_path / "cache" / "raw" / "Assentamento_Brasil.zip"
    cache.parent.mkdir(parents=True)
    cache.write_bytes(b"zip")

    cube_worker.recover()

    assert redis.lrange("queue:cubes", 0, -1) == [f"build:{gone}"]
    assert not redis.exists("queue:processing:cubes:12f326a1c7ad")
    state = json.loads(redis.get(f"{CUBE_KEY_PREFIX}{gone}"))
    assert state["status"] == "pending" and state["worker"] is None and "12f326a1c7ad" in state["error"]
    assert not partial.exists() and cache.exists()
    # the cube of a worker that is still running is left alone
    assert json.loads(redis.get(f"{CUBE_KEY_PREFIX}{live}"))["status"] == "building"
    assert redis.lrange("queue:processing:cubes:other", 0, -1) == [f"build:{live}"]
    # a second look queues nothing more
    cube_worker.recover()
    assert redis.lrange("queue:cubes", 0, -1) == [f"build:{gone}"]
    assert not cube_dir(gone).exists()


def test_recover_after_a_restart_with_the_same_id(cubes_env, monkeypatch):
    from worker.cubes import CUBE_KEY_PREFIX

    redis = fakeredis.FakeRedis(decode_responses=True)
    cube_worker = _worker(monkeypatch, redis, "same")
    cid = "c" * 64
    redis.set("cube-worker:alive:same", "now", ex=60)  # this worker's own heartbeat, just started
    redis.set(f"{CUBE_KEY_PREFIX}{cid}", json.dumps({"id": cid, "status": "building", "worker": "same"}))
    redis.rpush("queue:processing:cubes:same", f"build:{cid}")
    cube_worker.recover()
    assert redis.lrange("queue:cubes", 0, -1) == [f"build:{cid}"]
    assert json.loads(redis.get(f"{CUBE_KEY_PREFIX}{cid}"))["status"] == "pending"


def test_second_queue_items_are_skipped(cubes_env, monkeypatch):
    from worker.cubes import CUBE_KEY_PREFIX

    redis = fakeredis.FakeRedis(decode_responses=True)
    cube_worker = _worker(monkeypatch, redis)
    monkeypatch.setattr(cube_worker, "build_cube", lambda *a: pytest.fail("built twice"))
    ready, busy = "d" * 64, "e" * 64
    redis.set(f"{CUBE_KEY_PREFIX}{ready}", json.dumps({"id": ready, "status": "ready"}))
    redis.set(f"{CUBE_KEY_PREFIX}{busy}", json.dumps({"id": busy, "status": "building", "worker": "other"}))
    redis.set("cube-worker:alive:other", "now", ex=60)
    cube_worker.process(f"build:{ready}")
    cube_worker.process(f"build:{busy}")
    assert json.loads(redis.get(f"{CUBE_KEY_PREFIX}{busy}"))["worker"] == "other"


def test_heartbeat_lives_while_the_worker_runs(monkeypatch):
    import threading
    import time

    redis = fakeredis.FakeRedis(decode_responses=True)
    cube_worker = _worker(monkeypatch, redis, "hb")
    stop = threading.Event()
    thread = threading.Thread(target=cube_worker.heartbeat, args=(stop,))
    thread.start()
    for _ in range(100):
        if redis.exists("cube-worker:alive:hb"):
            break
        time.sleep(0.01)
    assert 0 < redis.ttl("cube-worker:alive:hb") <= 60
    stop.set()
    thread.join(5)
    assert not redis.exists("cube-worker:alive:hb")


def test_delete_keeps_the_downloaded_sources(cubes_env, tmp_path):
    from worker.cubes import cube_dir, cubes_root, delete_cube

    cid = "f" * 64
    cube_dir(cid).mkdir(parents=True)
    partial = cubes_root() / f".{cid[:12]}-old"
    partial.mkdir()
    cache = cubes_root() / "_cache" / "disscube" / "raw" / "incra" / "Assentamento_Brasil.zip"
    cache.parent.mkdir(parents=True)
    cache.write_bytes(b"zip")
    assert delete_cube(cid)
    assert not cube_dir(cid).exists() and not partial.exists() and cache.exists()


def test_manifest_names_the_environment():
    from worker.cubes import build_environment

    env = build_environment()
    assert env["python"] and env["numpy"] and env["rasterio"]
    assert env["gdal"] and env["proj"] and env["geos"]


def test_cube_compare_tells_noise_from_change(tmp_path):
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    from worker import cube_compare

    def write(path, forest, roads):
        with rasterio.open(path, "w", driver="GTiff", width=3, height=2, count=2, dtype="float64",
                           crs="EPSG:5880", transform=from_origin(0, 0, 10, 10)) as ds:
            ds.write(forest, 1)
            ds.write(roads, 2)
            ds.descriptions = ("forest", "roads")

    forest = np.array([[0.5, 0.25, np.nan], [1.0, 0.0, 0.75]])
    roads = np.array([[100.0, 200.0, np.nan], [300.0, 400.0, 500.0]])
    write(tmp_path / "a.tif", forest, roads)
    write(tmp_path / "b.tif", forest, roads * (1 + 1e-12))
    listing = cube_compare.describe(str(tmp_path / "a.tif"))
    assert listing[1].split()[0] == "forest" and listing[1].split()[2] == "1"
    rows = {line.split()[0]: line.split() for line in cube_compare.compare(str(tmp_path / "a.tif"),
                                                                           str(tmp_path / "b.tif"))[1:]}
    assert rows["forest"][1:3] == ["True", "0"]
    assert rows["roads"][1] == "True" and int(rows["roads"][2]) > 0 and float(rows["roads"][4]) < 1e-9
    assert cube_compare.main([]) == 2
