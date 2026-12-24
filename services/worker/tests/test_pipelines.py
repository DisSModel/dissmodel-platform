"""Official cubes, registered steps and pipelines: cube -> steps -> model, end to end without MinIO."""
from __future__ import annotations

import hashlib
import json
import shutil
from pathlib import Path

import fakeredis
import pytest

from worker.tests.test_runner import QUICKSTART, _quickstart_pipeline

# A step that copies its input with the input's own profile, as Open LUCC's
# complete_input.py does: its output file depends on the input's layout.
COPY_PY = """import sys
import rasterio
with rasterio.open(sys.argv[1]) as src:
    profile = src.profile.copy()
    data = src.read()
    names = src.descriptions
with rasterio.open(sys.argv[2], "w", **profile) as dst:
    dst.write(data)
    for i, n in enumerate(names, 1):
        dst.set_band_description(i, n)
"""
COUNT_PY = """import sys
from pathlib import Path
import rasterio
from helpers.fmt import line
with rasterio.open(sys.argv[1]) as src:
    Path(sys.argv[2]).write_text(line(src.count))
"""
FMT_PY = "def line(n):\n    return f'bands,{n}\\n'\n"


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _step(root: Path, name: str, toml: str, files: dict[str, str]) -> None:
    folder = root / "steps" / name
    folder.mkdir(parents=True)
    entries = ""
    for path, text in files.items():
        (folder / path).parent.mkdir(parents=True, exist_ok=True)
        (folder / path).write_text(text)
        entries += f'[[step.file]]\npath = "{path}"\nsha256 = "{_sha(text)}"\n'
    (folder / "step.toml").write_text(toml + entries)


@pytest.fixture
def env(platform_env, tmp_path, monkeypatch):
    monkeypatch.setenv("DISSMODEL_CUBES_ROOT", str(tmp_path / "cubes"))
    monkeypatch.setenv("DISSMODEL_CUBE_FILE_ROOTS", str(QUICKSTART))
    monkeypatch.setenv("DISSCUBE_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("DISSMODEL_STEPS_CACHE", str(tmp_path / "steps-cache"))
    monkeypatch.setattr("worker.storage.upload_file", lambda local, key, *a: f"s3://dissmodel-outputs/{key}")
    root = platform_env["configs"]
    _step(root, "copy", '[step]\nname = "copy"\ntitle = "Copy"\nentry = "copy_raster.py"\n'
          'args = ["{in:src}", "{out:dst}"]\nrequires = ["rasterio"]\n'
          '[step.inputs]\nsrc = "GeoTIFF"\n[step.outputs]\ndst = "copy.tif"\n', {"copy_raster.py": COPY_PY})
    _step(root, "count", '[step]\nname = "count"\ntitle = "Count"\nentry = "bin/count.py"\n'
          'args = ["{in:raster}", "{out:table}"]\n[step.inputs]\nraster = "GeoTIFF"\n'
          '[step.outputs]\ntable = "out/count.csv"\n',
          {"bin/count.py": COUNT_PY, "bin/helpers/fmt.py": FMT_PY, "bin/helpers/__init__.py": ""})

    from worker import cube_worker
    from worker.cubes import CUBE_KEY_PREFIX, cube_id

    redis = fakeredis.FakeRedis(decode_responses=True)
    cube_worker.redis_client = redis
    text = Path(_quickstart_pipeline(tmp_path, QUICKSTART)).read_text()
    cid = cube_id(text)
    redis.set(f"{CUBE_KEY_PREFIX}{cid}", json.dumps({"id": cid, "status": "pending", "pipeline_toml": text}))
    cube_worker.process(f"build:{cid}")
    state = json.loads(redis.get(f"{CUBE_KEY_PREFIX}{cid}"))
    assert state["status"] == "ready", state.get("error")
    return {**platform_env, "redis": redis, "cid": cid, "cube": state, "pipeline_text": text}


PIPELINE = """[pipeline]
name = "demo"
[input]
cube = "{cid}"
[[step]]
id = "copy"
use = "copy"
[step.inputs]
src = "cube"
[[step]]
id = "count"
use = "count"
[step.inputs]
raster = "copy.dst"
[model]
name = "toy_bands"
input = "copy.dst"
[model.files]
table = "count.table"
[expected]
"count.table" = "{table_sha}"
"""


def test_step_checks_and_runs(env, tmp_path):
    from worker.steps import StepError, load_step, run_step

    step = load_step(env["configs"], "count")
    src = tmp_path / "x.tif"
    shutil.copyfile(Path(env["tmp"]) / "cubes" / env["cid"] / "cube.tif", src)
    out = run_step(step, {"raster": str(src)}, tmp_path / "run")
    assert Path(out["outputs"]["table"]["path"]).read_text() == "bands,2\n"
    assert out["files"][0]["path"] == "bin/count.py"

    # A file that no longer matches its sha256 is refused; so is a missing input or a bad path
    (env["configs"] / "steps" / "count" / "bin" / "count.py").write_text(COUNT_PY + "#\n")
    with pytest.raises(StepError, match="does not match its sha256"):
        run_step(load_step(env["configs"], "count"), {"raster": str(src)}, tmp_path / "run2")
    with pytest.raises(StepError, match="were not given"):
        run_step(step, {}, tmp_path / "run3")
    bad = env["configs"] / "steps" / "evil"
    bad.mkdir()
    (bad / "step.toml").write_text('[step]\nname = "evil"\ntitle = "x"\nentry = "../x.py"\nargs = ["a"]\n'
                                   '[[step.file]]\npath = "../x.py"\nurl = "http://e.org/x.py"\nsha256 = "x"\n')
    with pytest.raises(StepError, match="inside the run folder"):
        load_step(env["configs"], "evil")
    with pytest.raises(StepError, match="not found"):
        load_step(env["configs"], "none")


def test_export_layout_for_steps(env, tmp_path):
    """Steps read DisSCube's export, so a step that copies the profile writes the same file as locally."""
    from worker.cubes import EXPORT_TIF, cube_dir, export_input
    from worker.steps import load_step, run_step

    cid = env["cid"]
    path, info = export_input(cid, str(tmp_path))
    assert path.endswith(EXPORT_TIF) and info["layout"] == "export.tif"
    copy = load_step(env["configs"], "copy")
    from_export = run_step(copy, {"src": path}, tmp_path / "a")["outputs"]["dst"]["sha256"]
    from_cog = run_step(copy, {"src": str(cube_dir(cid) / "cube.tif")}, tmp_path / "b")["outputs"]["dst"]["sha256"]
    assert from_export != from_cog                      # the COG layout changes the step's file

    # A cube built before export.tif was kept: rewritten in DisSCube's layout, same file out of the step
    (cube_dir(cid) / EXPORT_TIF).unlink()
    path2, info2 = export_input(cid, str(tmp_path / "w"))
    assert info2["layout"] == "rewritten from cube.tif"
    assert run_step(copy, {"src": path2}, tmp_path / "c")["outputs"]["dst"]["sha256"] == from_export


def test_pipeline_end_to_end(env, monkeypatch):
    from dissmodel.executor.schemas import ExperimentRecord

    from worker import pipeline_worker
    from worker.pipelines import PIPELINE_KEY_PREFIX, plan, refresh, stages, summary
    from worker.runner import run_experiment

    redis = env["redis"]
    pipeline_worker.redis_client = redis
    stored: dict[str, str] = {}

    def upload(local, key):                              # MinIO stand-in: keep a local copy
        dest = Path(env["tmp"]) / "s3" / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(local, dest)
        stored[f"s3://dissmodel-outputs/{key}"] = str(dest)
        return str(dest)

    monkeypatch.setattr(pipeline_worker, "_upload", upload)
    text = PIPELINE.format(cid=env["cid"], table_sha=_sha("bands,2\n"))
    planned = plan(text, env["configs"])
    cube_uri = f"cube://{env['cid']}"
    state = {"id": "p" * 32, "status": "pending", "plan": planned, "stages": stages(planned),
             "cube_uri": cube_uri, "configs_commit": "local-dev", "priority": "normal"}
    redis.set(f"{PIPELINE_KEY_PREFIX}{state['id']}", json.dumps(state))

    pipeline_worker.process(state["id"])
    state = json.loads(redis.get(f"{PIPELINE_KEY_PREFIX}{state['id']}"))
    assert state["status"] == "model", state.get("error")
    by = {s["id"]: s for s in state["stages"]}
    assert by["cube"]["layout"] == "export.tif" and by["cube"]["values_sha256"] == env["cube"]["values_sha256"]
    assert by["count"]["checks"] == {"table": {"expected": _sha("bands,2\n"), "matches": True}}
    assert by["count"]["inputs"]["raster"]["sha256"] == by["copy"]["outputs"]["dst"]["sha256"]
    assert redis.lrange("queue:normal", 0, -1) == [state["experiment_id"]]

    record = ExperimentRecord.model_validate_json(redis.get(f"experiment:{state['experiment_id']}"))
    chain = record.metrics["pipeline"]
    assert [s["id"] for s in chain["steps"]] == ["copy", "count"]
    assert chain["steps"][1]["files"][1] == {"path": "bin/helpers/fmt.py", "sha256": _sha(FMT_PY), "url": None}
    assert record.parameters["table"] == by["count"]["outputs"]["table"]["uri"]

    done = run_experiment(record)
    assert done.status == "completed", done.logs[-5:]
    assert done.metrics["pipeline"]["id"] == state["id"]            # the chain survives the run
    assert done.metrics["aux_inputs"]["table"]["sha256"] == _sha("bands,2\n")
    state, changed = refresh(state, {**done.model_dump(mode="json"), "output_sha256": done.output_sha256})
    assert changed and state["status"] == "completed"
    assert summary(state)["checks_ok"] is True


def test_pipeline_step_failure_and_registry_change(env, monkeypatch):
    from worker import pipeline_worker
    from worker.pipelines import PIPELINE_KEY_PREFIX, plan, stages

    redis = env["redis"]
    pipeline_worker.redis_client = redis
    planned = plan(PIPELINE.format(cid=env["cid"], table_sha="0" * 64), env["configs"])
    state = {"id": "q" * 32, "status": "pending", "plan": planned, "stages": stages(planned),
             "cube_uri": f"cube://{env['cid']}", "configs_commit": "x", "priority": "normal"}
    redis.set(f"{PIPELINE_KEY_PREFIX}{state['id']}", json.dumps(state))
    # The step changes in the registry after the pipeline was sent
    toml = env["configs"] / "steps" / "count" / "step.toml"
    toml.write_text(toml.read_text().replace('title = "Count"', 'title = "Count rows"'))
    pipeline_worker.process(state["id"])
    state = json.loads(redis.get(f"{PIPELINE_KEY_PREFIX}{state['id']}"))
    assert state["status"] == "failed" and "changed in the registry" in state["error"]
    assert {s["id"]: s["status"] for s in state["stages"]} == {
        "cube": "done", "copy": "done", "count": "failed", "model": "pending"}
    assert redis.lrange("queue:normal", 0, -1) == []


def test_official_cube_checks_its_content(env, monkeypatch):
    """A recipe of the registry is built by itself, and refused when its content is not the declared one."""
    from worker import cube_worker
    from worker.cubes import CUBE_KEY_PREFIX
    from worker.official_cubes import list_official, queue_missing

    folder = env["configs"] / "cubes" / "quick"
    folder.mkdir(parents=True)
    (folder / "pipeline.toml").write_text(env["pipeline_text"].replace('name = "quickstart"', 'name = "q2"'))
    (folder / "cube.toml").write_text('[cube]\nname = "quick"\ntitle = "Q"\ndescription = "d"\n'
                                      f'variables = ["forest_pct"]\nvalues_sha256 = "{"a" * 64}"\n')
    redis = env["redis"]
    assert queue_missing(redis) == ["quick"]
    assert queue_missing(redis) == []                    # queued once
    recipe = list_official()[0]
    cube_worker.process(redis.lpop("queue:cubes"))
    state = json.loads(redis.get(f"{CUBE_KEY_PREFIX}{recipe['id']}"))
    assert state["status"] == "failed" and "differs from the official recipe 'quick'" in state["error"]
    assert state["values_sha256"] == env["cube"]["values_sha256"]   # same data, other name only in TOML
