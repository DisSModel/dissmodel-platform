"""
Worker tests. Each one fails on the code of v0.1.0 (commit 5239341):
the comment on top of the test says how.
"""
from __future__ import annotations

import sys
from pathlib import Path

import fakeredis
import pytest
from dissmodel.executor.schemas import JobRequest

from worker import worker as worker_mod
from worker.api_registry import load_model_spec
from worker.job_runner import artifact_dir
from worker.runner import (
    REPRODUCES_KEY,
    _code_version,
    build_record,
    build_reproduction,
    run_experiment,
)
from worker.storage import env_flag


def _submit(name: str, **kw):
    return build_record(JobRequest(model_name=name, input_dataset="/nowhere", **kw))


# ── Job execution ─────────────────────────────────────────────────────────────

# v0.1.0: ZeroDivisionError in the profiling report after the output was
# written; the job ended as "failed".
def test_fast_job_completes(platform_env):
    record = run_experiment(_submit("toy_bytes"))
    assert record.status == "completed"
    assert record.parameters == {"k": 2}


# v0.1.0: output_path stayed None and the executor wrote to the worker's
# working directory (inside the container).
def test_output_goes_under_output_root(platform_env):
    submitted = _submit("toy_bytes")
    expected = f"{platform_env['outputs']}/{submitted.experiment_id}/output.bin"
    assert submitted.output_path == expected

    record = run_experiment(submitted)
    assert record.output_path == expected
    assert Path(expected).exists()
    assert not list(platform_env["tmp"].glob("output_*"))


# v0.1.0: with a bare file name as output_path, both side artifacts were
# written "inside" the output file and lost with only a warning.
def test_side_artifacts_are_saved_next_to_output(platform_env):
    record = run_experiment(_submit("toy_bytes"))
    folder = Path(record.output_path).parent
    short = record.experiment_id[:8]

    assert {"output", "profiling", "record_json"} <= set(record.artifacts)
    assert (folder / f"profiling_{short}.md").exists()
    assert (folder / f"{short}.record.json").exists()
    assert not any("Warning: Could not save" in line for line in record.logs)


def test_artifact_dir():
    assert artifact_dir("output_ab12.tif") == "."
    assert artifact_dir(None) == "."
    assert artifact_dir("/data/out/x.tif") == "/data/out"
    assert artifact_dir("s3://bucket/exp/123/output.tif") == "s3://bucket/exp/123"


# v0.1.0: only the dissmodel version was recorded.
def test_environment_is_recorded(platform_env):
    record = run_experiment(_submit("toy_bytes"))
    env = record.metrics["environment"]
    assert env["packages"]["dissmodel"] == _code_version()
    assert env["executor"].endswith("ToyBytesExecutor")
    assert env["python"]


# ── Registry ──────────────────────────────────────────────────────────────────

# v0.1.0: lru_cache kept the first version of the spec until the API restarted;
# the sidecar's git pull never cleared it.
def test_registry_reads_current_spec(platform_env):
    path = platform_env["configs"] / "models" / "toy_bytes.toml"
    assert load_model_spec("toy_bytes")["model"]["parameters"]["k"] == 2
    path.write_text(path.read_text().replace("k = 2", "k = 3"))
    assert load_model_spec("toy_bytes")["model"]["parameters"]["k"] == 3


def test_registry_rejects_names_outside_models(platform_env):
    with pytest.raises(FileNotFoundError):
        load_model_spec("../models/toy_bytes")


def test_unpinned_package_is_flagged(platform_env):
    path = platform_env["configs"] / "models" / "toy_bytes.toml"
    path.write_text(path.read_text().replace('output_suffix', 'package = "/opt/x"\noutput_suffix'))
    record = _submit("toy_bytes")
    assert any("not pinned" in line for line in record.logs)


# ── Queue ─────────────────────────────────────────────────────────────────────

@pytest.fixture
def fake_redis(monkeypatch):
    client = fakeredis.FakeRedis(decode_responses=True)
    monkeypatch.setattr(worker_mod, "redis_client", client)
    return client


# v0.1.0: DELETE /job/{id} marked the record but the worker ran it anyway.
def test_cancelled_job_is_not_run(platform_env, fake_redis):
    record = _submit("toy_bytes")
    record.status = "cancelled"
    worker_mod._save_record(record)

    worker_mod.process_job(record.experiment_id)

    assert worker_mod._load_record(record.experiment_id).status == "cancelled"
    assert not Path(record.output_path).exists()


def test_failed_job_is_recorded(platform_env, fake_redis):
    path = platform_env["configs"] / "models" / "toy_bytes.toml"
    path.write_text(path.read_text().replace('class = "toy_bytes"', 'class = "missing"'))
    record = _submit("toy_bytes")
    worker_mod._save_record(record)

    worker_mod.process_job(record.experiment_id)

    stored = worker_mod._load_record(record.experiment_id)
    assert stored.status == "failed"
    assert any(line.startswith("Failed:") for line in stored.logs)


# ── Reproduction ──────────────────────────────────────────────────────────────

# v0.1.0 (API): the reproduction copied the original code_version even when
# a different dissmodel was installed.
def test_reproduction_records_installed_version(platform_env):
    original = _submit("toy_bytes")
    original.code_version = "0.0.1"
    repro = build_reproduction(original)

    assert repro.code_version == _code_version()
    assert repro.metrics[REPRODUCES_KEY] == original.experiment_id
    assert repro.resolved_spec == original.resolved_spec
    assert repro.output_path != original.output_path
    assert any("original ran with 0.0.1" in line for line in repro.logs)


def _run_and_reproduce(fake_redis, monkeypatch, *, compress=None, offset=None, atol=None):
    original = _submit("toy_tiff")
    worker_mod._save_record(original)
    worker_mod.process_job(original.experiment_id)
    original = worker_mod._load_record(original.experiment_id)
    assert original.status == "completed"

    if compress:
        monkeypatch.setenv("TOY_COMPRESS", compress)
    if offset:
        monkeypatch.setenv("TOY_OFFSET", offset)

    repro = build_reproduction(original, atol=atol)
    worker_mod._save_record(repro)
    worker_mod.process_job(repro.experiment_id)
    return worker_mod._load_record(repro.experiment_id).metrics["reproduction"]


# v0.1.0: /reproduce never compared the outputs.
def test_reproduction_identical(platform_env, fake_redis, monkeypatch):
    result = _run_and_reproduce(fake_redis, monkeypatch)
    assert result["file_identical"] is True
    assert result["values_identical"] is True
    assert result["verdict"] == "identical"


def test_reproduction_same_values_different_file(platform_env, fake_redis, monkeypatch):
    # Same data, different encoding: the case of the GeoTIFF written on macOS ARM.
    result = _run_and_reproduce(fake_redis, monkeypatch, compress="lzw")
    assert result["file_identical"] is False
    assert result["values_identical"] is True
    assert result["verdict"] == "values_identical"


def test_reproduction_detects_different_values(platform_env, fake_redis, monkeypatch):
    result = _run_and_reproduce(fake_redis, monkeypatch, offset="1e-6")
    assert result["values_identical"] is False
    assert result["verdict"] == "differs"      # no tolerance declared: never "equivalent"


def test_reproduction_equivalent_only_with_declared_tolerance(platform_env, fake_redis, monkeypatch):
    result = _run_and_reproduce(fake_redis, monkeypatch, offset="1e-6", atol=1e-3)
    assert result["verdict"] == "equivalent"
    assert result["levels"]["tolerance"] is True
    assert 0 < result["max_abs_diff"] < 1e-5      # float32 rounds the 1e-6 offset


def test_reproduction_tolerance_too_tight_still_differs(platform_env, fake_redis, monkeypatch):
    result = _run_and_reproduce(fake_redis, monkeypatch, offset="1e-6", atol=1e-9)
    assert result["verdict"] == "differs"


def test_reproduction_records_environment_with_native_libs(platform_env):
    record = run_experiment(_submit("toy_tiff"))
    native = record.metrics["environment"]["native"]
    assert set(native) == {"gdal", "geos", "proj"}
    assert "peak_rss_mb" in record.metrics or sys.platform == "win32"


# ── Settings ──────────────────────────────────────────────────────────────────

# v0.1.0: bool(os.getenv("MINIO_SECURE")) made MINIO_SECURE=false turn TLS on.
@pytest.mark.parametrize(("value", "expected"), [
    ("false", False), ("0", False), ("", False), ("true", True), ("1", True), ("YES", True),
])
def test_env_flag(monkeypatch, value, expected):
    monkeypatch.setenv("X_FLAG", value)
    assert env_flag("X_FLAG") is expected


# ── Spec layout of the ecosystem packages ─────────────────────────────────────

# v0.1.0: only [model.parameters] reached record.parameters, so the DisSLUCC
# executors (land_use_types, coefficients at the [model] level) failed validate().
def test_parameters_match_dissmodel_cli(platform_env):
    from dissmodel.executor.cli import _load_toml

    path = platform_env["configs"] / "models" / "toy_spec_fields.toml"
    cli_params, _ = _load_toml(str(path))
    record = _submit("toy_spec_fields")

    # output_suffix is platform metadata; dissmodel 0.6.6 does not know it.
    expected = {k: v for k, v in cli_params.items() if k != "output_suffix"}
    assert record.parameters == expected
    assert record.parameters["land_use_types"] == ["f", "d", "outros"]
    assert record.parameters["resolution"] == 1000.0     # [model.parameters] wins
    assert record.parameters["potential"][0]["lu"] == "f"


def test_request_parameters_win(platform_env):
    record = _submit("toy_spec_fields", parameters={"resolution": 250.0})
    assert record.parameters["resolution"] == 250.0


def test_metadata_keys_cover_dissmodel_cli():
    from dissmodel.executor.cli import _SPEC_METADATA_KEYS

    from worker.runner import SPEC_METADATA_KEYS
    assert _SPEC_METADATA_KEYS <= SPEC_METADATA_KEYS


def test_dissmodel_requirement_is_checked(platform_env):
    record = _submit("toy_spec_fields")
    assert not any("requires dissmodel" in line for line in record.logs)

    path = platform_env["configs"] / "models" / "toy_spec_fields.toml"
    path.write_text(path.read_text().replace(">=0.6.0,<0.8.0", ">=9"))
    record = _submit("toy_spec_fields")
    assert any("requires dissmodel >=9" in line for line in record.logs)


# v0.1.0: executor_module = "disslucc.executors" registered nothing, because
# that package re-exports its executors lazily.
def test_executor_in_lazy_package_is_found(platform_env):
    record = run_experiment(_submit("toy_lazy"))
    assert record.status == "completed"


# ── Inline spec policy ────────────────────────────────────────────────────────

def test_worker_refuses_inline_package_before_installing(platform_env, monkeypatch):
    from worker import runner

    installed = []
    monkeypatch.setattr(runner, "_ensure_package", lambda spec: installed.append(spec))
    record = runner.build_record(JobRequest(model_name="toy_bytes", input_dataset="/nowhere"))
    record.model_commit = "local-inline"
    record.resolved_spec["model"]["package"] = "git+https://example.org/evil.git"

    with pytest.raises(RuntimeError, match="model.package"):
        runner.run_experiment(record)
    assert installed == []
    assert record.status == "failed"


def test_inline_check_allows_configured_modules(monkeypatch):
    from worker.runner import InlineSpecRejected, check_inline_spec

    spec = {"model": {"executor_module": "worker.tests.toy_executors"}}
    with pytest.raises(InlineSpecRejected):
        check_inline_spec(spec)
    monkeypatch.setenv("DISSMODEL_INLINE_MODULES", "worker.tests")
    check_inline_spec(spec)


# ── Package installation ──────────────────────────────────────────────────────

def test_image_constraints_pin_the_core():
    from worker.runner import image_constraints

    pins = image_constraints()
    assert any(p.startswith("dissmodel==") for p in pins)
    assert not any(p.startswith(("pip==", "setuptools==")) for p in pins)


def test_package_install_uses_constraints(monkeypatch):
    import subprocess as sp

    from worker import runner

    seen = {}

    def fake_run(cmd, **kwargs):
        seen["cmd"] = cmd
        seen["constraints"] = Path(cmd[cmd.index("-c") + 1]).read_text()
        return sp.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(runner.subprocess, "run", fake_run)
    runner._ensure_package({"model": {"package": "pkg==1.0"}})
    assert "-c" in seen["cmd"]
    assert "dissmodel==" in seen["constraints"]


def test_package_conflict_explains_the_image(monkeypatch):
    import subprocess as sp

    from worker import runner

    def fake_run(cmd, **kwargs):
        return sp.CompletedProcess(cmd, 1, "", "ERROR: ResolutionImpossible: dissmodel<0.7")

    monkeypatch.setattr(runner.subprocess, "run", fake_run)
    with pytest.raises(RuntimeError, match="worker image"):
        runner._ensure_package({"model": {"package": "old==0.1"}})


def test_package_constraints_can_be_turned_off(monkeypatch):
    import subprocess as sp

    from worker import runner

    seen = {}
    monkeypatch.setenv("DISSMODEL_PACKAGE_CONSTRAINTS", "0")
    monkeypatch.setattr(runner.subprocess, "run",
                        lambda cmd, **kw: seen.setdefault("cmd", cmd) and sp.CompletedProcess(cmd, 0, "", ""))
    runner._ensure_package({"model": {"package": "pkg==1.0"}})
    assert "-c" not in seen["cmd"]


# ── Long jobs: state, progress, timeout, cancel, queue ────────────────────────

def test_running_state_and_phases_are_saved(platform_env, fake_redis, monkeypatch):
    from worker import runner

    states = []
    original = worker_mod._save_record

    def spy(record):
        states.append((record.status, record.metrics.get("phase")))
        original(record)

    monkeypatch.setattr(worker_mod, "_save_record", spy)
    monkeypatch.setattr(runner, "POLL_SECONDS", 0.2)
    record = _submit("toy_sleep", parameters={"seconds": 1.5})
    original(record)

    worker_mod.process_job(record.experiment_id)

    assert states[0] == ("running", None)
    assert ("running", "run") in states
    final = worker_mod._load_record(record.experiment_id)
    assert final.status == "completed"
    assert final.metrics["started_at"] and final.metrics["finished_at"]
    assert final.metrics["worker"] == worker_mod.WORKER_ID


def test_job_timeout_stops_the_subprocess(platform_env, monkeypatch):
    from worker import runner

    record = _submit("toy_sleep", parameters={"seconds": 30})
    with pytest.raises(runner.JobTimedOut):
        runner.run_experiment(record, timeout=1, poll_seconds=0.2)
    assert record.status == "failed"
    assert any("Timed out" in line for line in record.logs)


def test_timeout_setting(monkeypatch):
    from worker.runner import DEFAULT_JOB_TIMEOUT, job_timeout

    monkeypatch.delenv("DISSMODEL_JOB_TIMEOUT", raising=False)
    assert job_timeout() == DEFAULT_JOB_TIMEOUT
    monkeypatch.setenv("DISSMODEL_JOB_TIMEOUT", "0")
    assert job_timeout() is None
    monkeypatch.setenv("DISSMODEL_JOB_TIMEOUT", "90")
    assert job_timeout() == 90


def test_running_job_can_be_cancelled(platform_env, fake_redis, monkeypatch):
    from worker import runner

    monkeypatch.setattr(runner, "POLL_SECONDS", 0.2)
    record = _submit("toy_sleep", parameters={"seconds": 30})
    worker_mod._save_record(record)
    fake_redis.set(f"cancel:{record.experiment_id}", "1")

    worker_mod.process_job(record.experiment_id)

    final = worker_mod._load_record(record.experiment_id)
    assert final.status == "cancelled"
    assert not fake_redis.exists(f"cancel:{record.experiment_id}")


def test_claim_moves_and_release_removes(fake_redis):
    fake_redis.lpush("queue:low", "c")
    fake_redis.lpush("queue:normal", "b")
    fake_redis.lpush("queue:high", "a")
    assert worker_mod.claim_next() == "a"
    assert fake_redis.lrange(worker_mod._processing_key(), 0, -1) == ["a"]
    worker_mod.release("a")
    assert fake_redis.lrange(worker_mod._processing_key(), 0, -1) == []
    assert [worker_mod.claim_next(), worker_mod.claim_next(), worker_mod.claim_next()] == ["b", "c", None]


def test_job_of_a_dead_worker_is_requeued(platform_env, fake_redis):
    record = _submit("toy_bytes")
    record.status = "running"
    worker_mod._save_record(record)
    fake_redis.lpush("queue:processing:dead-worker", record.experiment_id)
    fake_redis.set(f"claim:{record.experiment_id}", "queue:high")

    # A live worker's list is left alone.
    fake_redis.lpush("queue:processing:busy-worker", "other")
    fake_redis.set("worker:alive:busy-worker", "now", ex=60)

    assert worker_mod.recover_orphans() == [record.experiment_id]
    assert fake_redis.lrange("queue:high", 0, -1) == [record.experiment_id]
    assert fake_redis.lrange("queue:processing:busy-worker", 0, -1) == ["other"]
    again = worker_mod._load_record(record.experiment_id)
    assert again.status == "pending"
    assert any("Requeued" in line for line in again.logs)


# ── Auxiliary inputs ──────────────────────────────────────────────────────────

def test_local_aux_input_is_hashed(platform_env, tmp_path):
    table = tmp_path / "demand.csv"
    table.write_text("year,f\n2000,1\n")
    record = run_experiment(_submit("toy_bytes", parameters={"table": str(table)}))
    aux = record.metrics["aux_inputs"]["table"]
    assert aux["uri"] == str(table)
    import hashlib
    assert aux["sha256"] == hashlib.sha256(table.read_bytes()).hexdigest()
    assert record.parameters["table"] == str(table)


def test_s3_aux_input_is_downloaded_and_restored(tmp_path, monkeypatch):
    import dissmodel.io._utils as io_utils
    from dissmodel.executor.schemas import ExperimentRecord

    from worker.job_runner import restore_parameters, stage_aux_inputs

    monkeypatch.setattr(io_utils, "resolve_uri", lambda uri, *a: (b"year,f\n", "abc123"))
    record = ExperimentRecord(model_name="m", parameters={"demand_csv": "s3://dissmodel-inputs/d.csv", "n": 3})
    originals = stage_aux_inputs(record, str(tmp_path))
    local = record.parameters["demand_csv"]
    assert local.startswith(str(tmp_path)) and Path(local).read_text() == "year,f\n"
    assert record.metrics["aux_inputs"]["demand_csv"] == {"uri": "s3://dissmodel-inputs/d.csv", "sha256": "abc123"}
    restore_parameters(record, originals)
    assert record.parameters["demand_csv"] == "s3://dissmodel-inputs/d.csv"


def test_reproduction_flags_changed_aux_inputs():
    from dissmodel.executor.schemas import ExperimentRecord

    a = ExperimentRecord(model_name="m", metrics={"aux_inputs": {"d": {"sha256": "1"}}})
    b = ExperimentRecord(model_name="m", metrics={"aux_inputs": {"d": {"sha256": "2"}}})
    assert worker_mod.aux_inputs_changed(a, b) == ["d"]
    assert worker_mod.aux_inputs_changed(a, a) == []
    assert worker_mod.aux_inputs_changed(ExperimentRecord(model_name="m"), b) is None


# ── GeoTIFF band names (disscube → model) ─────────────────────────────────────

def _cube_like_tiff(path, names, *, descriptions=True, variable=True, name_tag=False):
    """GeoTIFF written the way disscube's export does: description + VARIABLE tag."""
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    with rasterio.open(path, "w", driver="GTiff", height=4, width=4, count=len(names),
                       dtype="float64", crs="EPSG:4326", transform=from_origin(0, 4, 1, 1)) as dst:
        for i, name in enumerate(names, start=1):
            dst.write(np.full((4, 4), float(i)), i)
            if descriptions:
                dst.set_band_description(i, name)
            if variable:
                dst.update_tags(i, VARIABLE=name)
            if name_tag:
                dst.update_tags(i, name=name)
    return str(path)


def test_cube_band_descriptions_reach_the_model(platform_env, tmp_path):
    import hashlib

    tif = _cube_like_tiff(tmp_path / "cube.tif", ["f", "d", "mask"])
    record = run_experiment(build_record(JobRequest(model_name="toy_bands", input_dataset=tif)))
    assert record.status == "completed"
    assert record.metrics["bands_seen"] == ["d", "f", "mask"]
    assert record.metrics["input_bands"]["from"] == ["description"] * 3
    # The record names the user's file and its checksum, not the named copy.
    assert record.source.uri == tif
    assert record.source.checksum == hashlib.sha256(open(tif, "rb").read()).hexdigest()  # noqa: SIM115


def test_variable_tag_and_band_map(platform_env, tmp_path):
    tif = _cube_like_tiff(tmp_path / "v.tif", ["forest", "defor"], descriptions=False)
    req = JobRequest(model_name="toy_bands", input_dataset=tif, band_map={"f": "forest", "d": "defor"})
    record = run_experiment(build_record(req))
    assert record.metrics["bands_seen"] == ["d", "f"]
    assert record.metrics["input_bands"]["from"] == ["band_map", "band_map"]


def test_named_tiff_is_used_as_is(platform_env, tmp_path):
    tif = _cube_like_tiff(tmp_path / "n.tif", ["f", "d"], name_tag=True)
    record = run_experiment(build_record(JobRequest(model_name="toy_bands", input_dataset=tif)))
    assert record.metrics["bands_seen"] == ["d", "f"]
    assert "input_bands" not in record.metrics


# ── QGIS copy of GeoTIFF outputs ──────────────────────────────────────────────

def test_geotiff_output_gets_a_qgis_copy(platform_env):
    import rasterio

    record = run_experiment(_submit("toy_tiff"))
    assert record.status == "completed"
    folder = Path(record.output_path).parent
    assert {"output_qgis", "output_qgis_style"} <= set(record.artifacts)
    with rasterio.open(folder / "output_qgis.tif") as ds:
        assert ds.descriptions == ("band_1",)
        assert ds.profile.get("tiled")
    with rasterio.open(record.output_path) as raw, rasterio.open(folder / "output_qgis.tif") as cog:
        assert (raw.read() == cog.read()).all()
    qml = (folder / "output_qgis.qml").read_text()
    assert '<rasterrenderer type="singlebandpseudocolor" band="1"' in qml


def test_qgis_copy_can_be_turned_off(platform_env, monkeypatch):
    monkeypatch.setenv("DISSMODEL_QGIS_COPY", "0")
    record = run_experiment(_submit("toy_tiff"))
    assert "output_qgis" not in record.artifacts


def test_qgis_style_for_a_class_map(tmp_path):
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    from worker.qgis_output import band_names, style_qml

    p = tmp_path / "classes.tif"
    with rasterio.open(p, "w", driver="GTiff", height=4, width=4, count=1, dtype="uint8",
                       crs="EPSG:4326", transform=from_origin(0, 4, 1, 1)) as dst:
        dst.write(np.array([[1, 2, 3, 1]] * 4, dtype="uint8"), 1)
        dst.update_tags(1, name="uso")
    with rasterio.open(p) as ds:
        assert band_names(ds) == ["uso"]
        qml = style_qml(ds, band_names(ds))
    assert 'type="paletted"' in qml and qml.count("paletteEntry") == 3


# ── DisSCube pipeline jobs ────────────────────────────────────────────────────

QUICKSTART = Path(__file__).parent / "data" / "quickstart"   # from disscube/examples/data (MIT)


def _quickstart_pipeline(tmp_path, data_dir):
    text = (
        'schema = 1\nname = "quickstart"\n'
        '[grid]\nname = "demo/300m"\ncrs = "EPSG:31983"\n'
        "bbox = [570000.0, 9708000.0, 582000.0, 9720000.0]\nresolution = 300\n"
        f'[[source]]\nid = "landuse"\ntype = "file"\npath = "{data_dir}/landuse.tif"\ncrs = "EPSG:31983"\n'
        f'[[source]]\nid = "elevation"\ntype = "file"\npath = "{data_dir}/elevation.tif"\ncrs = "EPSG:31983"\n'
        '[[derive]]\ntarget = "forest_pct"\nsource = "landuse"\noperator = "percentage"\nclass_code = 3\n'
        '[[derive]]\ntarget = "elev_mean"\nsource = "elevation"\noperator = "mean"\n'
    )
    path = tmp_path / "quickstart.toml"
    path.write_text(text)
    return str(path)


def test_disscube_pipeline_job_builds_a_cube(platform_env, tmp_path, monkeypatch):
    import rasterio

    monkeypatch.setenv("DISSMODEL_CUBE_FILE_ROOTS", str(QUICKSTART))
    monkeypatch.setenv("DISSCUBE_CACHE_DIR", str(tmp_path / "cache"))
    pipeline = _quickstart_pipeline(tmp_path, QUICKSTART)
    record = run_experiment(build_record(JobRequest(model_name="disscube_pipeline", input_dataset=pipeline)))
    assert record.status == "completed", record.logs[-5:]
    with rasterio.open(record.output_path) as ds:
        assert set(ds.descriptions) == {"forest_pct", "elev_mean"}
    assert "disscube_run" in record.artifacts
    assert record.metrics["disscube_run"]


def test_disscube_pipeline_refuses_files_outside_the_roots(platform_env, tmp_path, monkeypatch):
    from worker.executors.disscube_pipeline import check_file_sources

    monkeypatch.setenv("DISSMODEL_CUBE_FILE_ROOTS", str(QUICKSTART))
    with pytest.raises(ValueError, match="outside"):
        check_file_sources('[[source]]\nid = "x"\ntype = "file"\npath = "/etc/passwd"\n')
    with pytest.raises(ValueError, match="absolute"):
        check_file_sources('[[source]]\nid = "x"\ntype = "file"\npath = "../x.tif"\n')
    with pytest.raises(ValueError, match="outside"):
        check_file_sources(f'[[source]]\nid = "x"\ntype = "file"\npath = "{QUICKSTART}/../../x.tif"\n')
    check_file_sources(f'[[source]]\nid = "x"\ntype = "file"\npath = "{QUICKSTART}/landuse.tif"\n')


# ── Memory limit per job ──────────────────────────────────────────────────────

def test_job_memory_limit(platform_env, monkeypatch):
    from worker import runner

    record = run_experiment(_submit("toy_hungry", parameters={"mb": 50}))
    assert record.status == "completed"

    # The job's own imports (numpy, rasterio, GDAL) take a few hundred MB of
    # address space; 2 GB leaves room for them but not for a 4 GB array.
    monkeypatch.setenv("DISSMODEL_JOB_MAX_MEMORY_MB", "2048")
    record = _submit("toy_hungry", parameters={"mb": 4096})
    with pytest.raises(RuntimeError):
        runner.run_experiment(record)
    assert any("Out of memory" in line for line in record.logs)


def test_qgis_copy_declares_disslucc_nodata(tmp_path):
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    from worker.qgis_output import make_qgis_copy

    p = tmp_path / "lucc.tif"
    with rasterio.open(p, "w", driver="GTiff", height=2, width=2, count=1, dtype="float32",
                       crs="EPSG:4326", transform=from_origin(0, 2, 1, 1)) as dst:
        dst.write(np.array([[-1, 0.2], [0.5, 1.0]], dtype="float32"), 1)
        dst.update_tags(1, name="f")
    data, qml = make_qgis_copy(str(p), str(tmp_path))
    (tmp_path / "copy.tif").write_bytes(data)
    with rasterio.open(tmp_path / "copy.tif") as ds:
        assert ds.nodata == -1 and ds.descriptions == ("f",)
    assert 'classificationMin="0.0"' in qml


def test_disscube_downloaded_file_sources(monkeypatch, tmp_path):
    from worker.executors.disscube_pipeline import check_file_sources

    monkeypatch.setenv("DISSCUBE_CACHE_DIR", str(tmp_path))
    url = 'url = "https://example.org/a.nc"\nsha256 = "00"\n'
    check_file_sources(f'[[source]]\nid = "x"\ntype = "file"\npath = "netcdfs/a.nc"\n{url}')
    for bad in ("../../etc/passwd", "/etc/passwd"):
        with pytest.raises(ValueError, match="cache"):
            check_file_sources(f'[[source]]\nid = "x"\ntype = "file"\npath = "{bad}"\n{url}')


def test_admin_sync_asks_the_sidecar(tmp_path, monkeypatch):
    """The API leaves a request; the configs-sync container pulls and answers (simulated here)."""
    import threading
    import time

    from worker.api_registry import sync_configs

    configs, state = tmp_path / "configs", tmp_path / "sync"
    configs.mkdir()
    state.mkdir()
    monkeypatch.setenv("CONFIGS_PATH", str(configs))
    monkeypatch.setenv("DISSMODEL_CONFIGS_SYNC_DIR", str(state))

    def sidecar():
        for _ in range(100):
            if (state / "request").exists():
                (state / "last.log").write_text("Registry at abc1234 (repo, main)\n")
                (state / "last").write_text("status=0\nat=2026-12-24T17:00:00Z\nrepo=https://e.org/r.git\n"
                                            "branch=main\nhead=abc1234\n")
                (state / "request").unlink()
                return
            time.sleep(0.05)

    threading.Thread(target=sidecar).start()
    out = sync_configs(wait=5)
    assert out["pulled"] is True and out["repo"] == "https://e.org/r.git" and out["branch"] == "main"
    assert "abc1234" in out["detail"]
    # Nobody answers: a clear message, not a hang
    out = sync_configs(wait=1)
    assert out["pulled"] is False and "did not answer" in out["detail"]
