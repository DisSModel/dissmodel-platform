"""Official cubes, key roles, registered steps and pipelines (API side)."""
from __future__ import annotations

import hashlib
import json

ADMIN = {"X-API-Key": "admin-key"}
PIPELINE = 'schema = 1\nname = "demo"\n[[source]]\nid = "a"\ntype = "file"\npath = "a.nc"\n' \
           'url = "https://zenodo.org/a.nc"\nsha256 = "' + "d" * 64 + '"\n'
VALUES = "c" * 64
STEP_PY = "import sys, shutil\nshutil.copyfile(sys.argv[1], sys.argv[2])\n"


def _registry(main, monkeypatch, tmp_path):
    from worker.api_registry import configs_path

    root = configs_path()
    cube = root / "cubes" / "demo"
    cube.mkdir(parents=True)
    (cube / "pipeline.toml").write_text(PIPELINE)
    (cube / "cube.toml").write_text(
        '[cube]\nname = "demo"\ntitle = "Demo"\ndescription = "d"\nvariables = ["forest"]\n'
        f'values_sha256 = "{VALUES}"\n')
    step = root / "steps" / "copy"
    step.mkdir(parents=True)
    (step / "copy.py").write_text(STEP_PY)
    sha = hashlib.sha256(STEP_PY.encode()).hexdigest()
    (step / "step.toml").write_text(
        '[step]\nname = "copy"\ntitle = "Copy"\nentry = "copy.py"\nargs = ["{in:src}", "{out:dst}"]\n'
        '[step.inputs]\nsrc = "any file"\n[step.outputs]\ndst = "copy.tif"\n'
        f'[[step.file]]\npath = "copy.py"\nsha256 = "{sha}"\n')
    pipe = root / "pipelines" / "demo_run"
    pipe.mkdir(parents=True)
    (pipe / "pipeline.toml").write_text(PIPELINE_TOML)
    from worker.cubes import cube_id

    return cube_id(PIPELINE)


PIPELINE_TOML = '''[pipeline]
name = "demo_run"
title = "Demo"
[input]
cube = "demo"
[[step]]
id = "c1"
use = "copy"
[step.inputs]
src = "cube"
[model]
name = "toy"
input = "c1.dst"
[model.parameters]
k = 3
[expected]
"c1.dst" = "''' + "e" * 64 + '''"
'''


def _ready(redis, cid, values=VALUES):
    redis.set(f"cube:{cid}", json.dumps({
        "id": cid, "status": "ready", "variables": ["forest"], "values_sha256": values,
        "cube_sha256": "b" * 64, "built_at": "2026-12-24T00:00:00+00:00", "bbox_wgs84": [-1, -1, 1, 1],
        "grid": {"epsg": 4326}, "bands": [], "pipeline_toml": PIPELINE}))


def test_roles(api):
    client, _, _ = api
    assert client.get("/whoami").json() == {"role": "user"}
    assert client.get("/whoami", headers=ADMIN).json() == {"role": "admin"}
    assert client.get("/models", headers=ADMIN).status_code == 200      # admin opens every route
    assert client.post("/cubes/official/demo").status_code == 403


def test_official_cube_build_and_listing(api, monkeypatch, tmp_path):
    client, redis, main = api
    cid = _registry(main, monkeypatch, tmp_path)
    listed = client.get("/cubes/official").json()["cubes"]
    assert [(c["name"], c["id"], c["status"]) for c in listed] == [("demo", cid, "not built")]
    assert listed[0]["uri"] == "cube://demo" and listed[0]["values_sha256"] == VALUES

    r = client.post("/cubes/official/demo", headers=ADMIN)
    assert r.status_code == 200 and r.json()["id"] == cid and r.json()["official"] == "demo"
    state = json.loads(redis.get(f"cube:{cid}"))
    assert state["expected_values_sha256"] == VALUES and state["official"] == "demo"
    assert redis.lrange("queue:cubes", 0, -1) == [f"build:{cid}"]
    # The same files sent to POST /cubes are the same official cube
    assert client.post("/cubes", json={"pipeline_toml": PIPELINE}, headers=ADMIN).json()["id"] == cid
    assert client.post("/cubes/official/none", headers=ADMIN).status_code == 404


def test_job_reads_official_cube_by_name(api, monkeypatch, tmp_path):
    client, redis, main = api
    cid = _registry(main, monkeypatch, tmp_path)
    job = {"model_name": "toy", "input_dataset": "cube://demo?vars=forest"}
    r = client.post("/submit_job", json=job)
    assert r.status_code == 409 and "POST /cubes/official/demo" in r.json()["detail"]

    _ready(redis, cid, values="f" * 64)          # built, but other content
    r = client.post("/submit_job", json=job)
    assert r.status_code == 409 and "not the" in r.json()["detail"]

    _ready(redis, cid)
    r = client.post("/submit_job", json=job)
    assert r.status_code == 200, r.text
    record = client.get(f"/experiments/{r.json()['experiment_id']}").json()
    assert record["source"]["uri"] == f"cube://{cid}?vars=forest&values_sha256={VALUES}"
    assert record["metrics"]["cube_request"] == {"asked": "cube://demo?vars=forest", "id": cid,
                                                 "official": "demo", "values_sha256_expected": VALUES}
    # A client may declare the content it expects; another value is refused
    bad = {"model_name": "toy", "input_dataset": f"cube://{cid}?values_sha256={'a' * 64}"}
    assert client.post("/submit_job", json=bad).status_code == 409
    assert client.post("/submit_job", json={"model_name": "toy",
                                            "input_dataset": f"cube://{cid}?other=1"}).status_code == 400


def test_stac_names_official_cubes(api, monkeypatch, tmp_path):
    client, redis, main = api
    cid = _registry(main, monkeypatch, tmp_path)
    _ready(redis, cid)
    it = client.get(f"/stac/collections/cubes/items/{cid}").json()
    assert it["properties"]["dissmodel:official"] == "demo"
    assert it["properties"]["dissmodel:uri"] == "cube://demo"
    assert it["properties"]["title"] == "demo"
    assert client.get("/cubes").json()["cubes"][0]["official"] == "demo"


def test_registered_steps_and_pipelines(api, monkeypatch, tmp_path):
    client, redis, main = api
    cid = _registry(main, monkeypatch, tmp_path)
    steps = client.get("/steps").json()["steps"]
    assert [s["name"] for s in steps] == ["copy"] and steps[0]["files"][0]["path"] == "copy.py"
    reg = client.get("/pipelines/registry").json()["pipelines"]
    assert reg[0]["name"] == "demo_run" and reg[0]["model"]["files"] == {}

    # The cube must be built before a pipeline is accepted
    assert client.post("/pipelines", json={"name": "demo_run"}).status_code == 409
    _ready(redis, cid)
    r = client.post("/pipelines", json={"name": "demo_run"})
    assert r.status_code == 200, r.text
    run = r.json()
    assert [s["id"] for s in run["stages"]] == ["cube", "c1", "model"]
    assert run["status"] == "pending" and run["cube_uri"] == f"cube://{cid}?values_sha256={VALUES}"
    assert redis.lrange("queue:pipelines", 0, -1) == [run["id"]]
    assert client.get(f"/pipelines/{run['id']}/plan").json()["steps"][0]["step"]["step_toml_sha256"]
    assert client.delete(f"/pipelines/{run['id']}").json()["message"] == "Pipeline cancelled"
    assert redis.lrange("queue:pipelines", 0, -1) == []


def test_pipeline_from_a_request_only_names_registered_parts(api, monkeypatch, tmp_path):
    client, redis, main = api
    cid = _registry(main, monkeypatch, tmp_path)
    _ready(redis, cid)
    ok = PIPELINE_TOML.replace('name = "demo_run"', 'name = "mine"')
    assert client.post("/pipelines", json={"pipeline_toml": ok}).status_code == 200
    for bad, why in (
        (ok.replace('use = "copy"', 'use = "rm_rf"'), "not found"),
        (ok.replace('name = "toy"', 'spec = "model.toml"'), "only for registered"),
        (ok.replace('input = "c1.dst"', 'input = "c9.dst"'), "not the cube"),
        (ok.replace('src = "cube"', 'src = "c1.dst"'), "earlier step"),
        (ok + '\n[step]\n', "Invalid TOML"),
    ):
        r = client.post("/pipelines", json={"pipeline_toml": bad})
        assert r.status_code == 400 and why in r.json()["detail"], (why, r.text)
    assert client.post("/pipelines", json={"name": "demo_run", "pipeline_toml": ok}).status_code == 400
