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
