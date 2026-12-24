# services/worker/job_runner.py
"""
Subprocess entry point: run one ExperimentRecord and print it as JSON.

Called by ``worker.runner.run_experiment`` as
``python -m worker.job_runner <record.json>``. Anything the executor
prints goes to stderr; stdout carries only the final record.
"""
from __future__ import annotations

import importlib
import os
import pkgutil
import posixpath
import shutil
import sys
import tempfile
from pathlib import Path


def artifact_dir(output_path: str | None) -> str:
    """
    Folder for the side artifacts (profiling report, record JSON): the
    folder of ``output_path``, or ``.`` when it has none.

    The earlier code took ``output_path.rsplit("/", 1)[0]``, which for a
    bare file name returns the file name itself, so both artifacts were
    written "inside" the output file and silently lost.
    """
    if not output_path:
        return "."
    return posixpath.dirname(output_path) or "."


def _pct(part: float, total: float) -> str:
    # Fast executors finish in less than the 1 ms the timings are rounded
    # to; dividing by that zero used to fail the job after it had already
    # written its output.
    return f"{(part / total) * 100:.1f}%" if total > 0 else "—"


def profiling_report(name: str, record, timings: dict[str, float]) -> str:
    rows = [
        ("Validate", timings["time_validate_sec"]),
        ("Load",     timings["time_load_sec"]),
        ("Run",      timings["time_run_sec"]),
        ("Save",     timings["time_save_sec"]),
    ]
    total = timings["time_total_sec"]
    lines = [
        f"# Profiling Report: {name}\n",
        f"**Experiment ID:** `{record.experiment_id}`",
        f"**Date:** `{record.created_at.isoformat()}`",
        "**Execution Node:** `Cloud Worker`\n",
        "## Execution Times\n",
        "| Phase | Time (seconds) | % of Total |",
        "|---|---|---|",
    ]
    lines += [f"| **{label}** | {t:.3f} | {_pct(t, total)} |" for label, t in rows]
    lines.append(f"| **Total** | **{total:.3f}** | **100%** |")
    return "\n".join(lines) + "\n"


def import_executor_module(name: str) -> None:
    """
    Import ``model.executor_module`` so its executors register themselves.

    When the name is a package, its direct submodules are imported too:
    executors register on class creation (``__init_subclass__``), and a
    package that re-exports them lazily — as ``disslucc.executors`` does,
    to keep ``python -m disslucc.executors.continuous`` warning-free —
    defines no executor class just by being imported.
    """
    mod = importlib.import_module(name)
    if not hasattr(mod, "__path__"):
        return
    for info in pkgutil.iter_modules(mod.__path__):
        if not info.name.startswith("_"):
            importlib.import_module(f"{name}.{info.name}")


AUX_INPUTS_KEY = "aux_inputs"


def stage_aux_inputs(record, workdir: str) -> dict:
    """
    Make the files named in ``record.parameters`` readable by any executor
    and put their checksums in the record.

    A top-level parameter whose value is an ``s3://`` URI is downloaded to
    ``workdir`` and the parameter points to the local copy while the job
    runs; a value that is an existing local file is only hashed. Either way
    ``record.metrics['aux_inputs'][key]`` gets ``{"uri", "sha256"}``.

    Executors read side files such as DisSLUCC's ``demand_csv`` with plain
    ``Path.read_text()``, so an ``s3://`` value failed, and neither kind
    of file was in the record. Returns the original values, to put back
    with ``restore_parameters`` after the run.
    """
    from dissmodel.io._utils import resolve_uri, sha256_file

    originals: dict = {}
    aux: dict = {}
    for key, value in list(record.parameters.items()):
        if not isinstance(value, str):
            continue
        if value.startswith("s3://"):
            content, sha = resolve_uri(value)
            local = Path(workdir) / f"{key}__{posixpath.basename(value) or 'file'}"
            local.write_bytes(content)
            originals[key] = value
            record.parameters[key] = str(local)
            aux[key] = {"uri": value, "sha256": sha}
        elif os.path.isfile(value):
            aux[key] = {"uri": value, "sha256": sha256_file(value)}
    if aux:
        record.metrics[AUX_INPUTS_KEY] = aux
        record.add_log("Auxiliary inputs: " + ", ".join(f"{k}={v['sha256'][:12]}" for k, v in aux.items()))
    return originals


def restore_parameters(record, originals: dict) -> None:
    """Put the ``s3://`` URIs back in ``record.parameters`` (the record keeps what was asked)."""
    record.parameters.update(originals)


RASTER_SUFFIXES = (".tif", ".tiff")


def _band_names(ds, band_map: dict | None) -> tuple[list[str], list[str]]:
    """
    Names the platform gives the bands of an input GeoTIFF, and where each
    came from.

    dissmodel reads a band's name from its ``name`` tag and falls back to
    ``band_<i>``. DisSCube (and most GIS tools) write the name as the band
    description and, in DisSCube's case, the ``VARIABLE`` tag, so its cubes
    reached the model as band_1, band_2... Here the name is the ``name``
    tag, else the description, else ``VARIABLE``, else ``band_<i>``; then
    ``band_map`` (model name -> dataset name) renames.
    """
    inverse = {str(v): str(k) for k, v in (band_map or {}).items()}
    names, sources = [], []
    for i in range(1, ds.count + 1):
        tags = ds.tags(i)
        desc = ds.descriptions[i - 1]
        for source, value in (("name", tags.get("name")), ("description", desc),
                              ("VARIABLE", tags.get("VARIABLE")), ("position", f"band_{i}")):
            if value:
                break
        if value in inverse:
            value, source = inverse[value], "band_map"
        names.append(str(value))
        sources.append(source)
    return names, sources


def normalize_raster_input(record, workdir: str) -> dict | None:
    """
    Give every band of a GeoTIFF input a ``name`` tag the executors read.

    When all bands already have one and ``band_map`` renames nothing, the
    input is used as is and None is returned. Otherwise a copy with the
    tags set (pixels untouched) is written to ``workdir`` and
    ``record.source.uri`` points to it during the run. Returns what
    ``restore_input`` needs to put the original URI and checksum back.
    """
    uri = record.source.uri or ""
    if not uri.lower().endswith(RASTER_SUFFIXES):
        return None

    import rasterio
    from dissmodel.io._utils import resolve_uri, sha256_file

    if uri.startswith(("s3://", "http://", "https://")):
        content, original_sha = resolve_uri(uri)
        local = Path(workdir) / ("input__" + posixpath.basename(uri))
        local.write_bytes(content)
    else:
        local = Path(uri)
        original_sha = sha256_file(uri)

    with rasterio.open(local) as ds:
        names, sources = _band_names(ds, record.band_map)
    if all(src == "name" for src in sources):
        return None

    copy = Path(workdir) / ("named__" + posixpath.basename(uri))
    if copy != local:
        shutil.copyfile(local, copy)
    # The copy is ours: updating its tags may break a COG layout, which is fine.
    with rasterio.open(copy, "r+", IGNORE_COG_LAYOUT_BREAK="YES") as ds:
        for i, name in enumerate(names, start=1):
            ds.update_tags(i, name=name)
            if not ds.descriptions[i - 1]:
                ds.set_band_description(i, name)

    record.metrics["input_bands"] = {
        "names": names,
        "from": sources,
        "named_copy_sha256": sha256_file(str(copy)),
    }
    record.add_log("Input band names: " + ", ".join(f"{n} ({s})" for n, s in zip(names, sources)))
    saved = {"uri": uri, "sha256": original_sha}
    record.source.uri = str(copy)
    return saved


def restore_input(record, saved: dict | None) -> None:
    """The record names the file the user gave, with its checksum, not the copy."""
    if saved:
        record.source.uri = saved["uri"]
        record.source.checksum = saved["sha256"]


def resolve_cube(record, workdir: str) -> dict | None:
    """
    For an input ``cube://<id>[?vars=...]``, point the record at the cube's
    GeoTIFF while the job runs and note the cube in ``metrics['cube']``.
    Returns what ``restore_input`` needs: the ``cube://`` URI and the
    checksum of the cube's GeoTIFF, which stay in the record.
    """
    from worker.cubes import is_cube_uri, resolve_cube_input

    uri = record.source.uri or ""
    if not is_cube_uri(uri):
        return None
    path, info = resolve_cube_input(uri, workdir)
    record.metrics["cube"] = info
    record.add_log(f"Input: cube {info['id'][:12]} ({', '.join(info['variables'])})")
    record.source.uri = path
    return {"uri": uri, "sha256": info["cube_sha256"]}


def _phase_writer():
    """
    ``on_phase`` callback that writes the current phase to
    ``DISSMODEL_PROGRESS_FILE``, where the worker reads it while the job
    runs (stdout is reserved for the final record).
    """
    path = os.getenv("DISSMODEL_PROGRESS_FILE")
    if not path:
        return None

    def write(phase: str) -> None:
        try:
            Path(path).write_text(phase)
        except OSError:
            pass

    return write


def main(record_path: str) -> None:
    real_stdout = os.fdopen(os.dup(1), "w")
    sys.stdout  = sys.stderr

    from dissmodel.executor.registry import ExecutorRegistry
    from dissmodel.executor.runner import execute_lifecycle
    from dissmodel.executor.schemas import ExperimentRecord
    from dissmodel.io._utils import write_text

    record = ExperimentRecord.model_validate_json(Path(record_path).read_text())
    model  = record.resolved_spec.get("model", {})

    # The package itself is installed by the parent process (runner._ensure_package).
    module = model.get("executor_module", "")
    if module:
        import_executor_module(module)

    import worker.executors  # noqa: F401  (executors bundled with the platform)

    executor_cls = ExecutorRegistry.get(model.get("class"))
    executor     = executor_cls()

    try:
        # metrics["environment"] and peak_rss_mb are recorded by execute_lifecycle (dissmodel>=0.7).
        with tempfile.TemporaryDirectory(prefix="dissmodel-aux-") as workdir:
            originals = stage_aux_inputs(record, workdir)
            saved_cube = resolve_cube(record, workdir)
            saved_input = normalize_raster_input(record, workdir)
            try:
                record, timings = execute_lifecycle(executor, record, on_phase=_phase_writer())
            finally:
                restore_parameters(record, originals)
                restore_input(record, saved_input)
                restore_input(record, saved_cube)

        base_dir      = artifact_dir(record.output_path)
        short_id      = record.experiment_id[:8]
        profiling_uri = f"{base_dir}/profiling_{short_id}.md"
        record_uri    = f"{base_dir}/{short_id}.record.json"

        if os.getenv("DISSMODEL_QGIS_COPY", "1").strip().lower() not in ("0", "false", "no"):
            try:
                from worker.qgis_output import save_qgis_copy

                save_qgis_copy(record, base_dir)
            except Exception as exc:  # noqa: BLE001 — a side artifact must not fail a finished run
                record.add_log(f"Warning: Could not save the QGIS copy: {exc}")

        report = profiling_report(getattr(executor_cls, "name", "Model"), record, timings)
        try:
            record.add_artifact("profiling", write_text(report, profiling_uri, content_type="text/markdown"))
            record.add_log(f"Saved profiling artifact → {profiling_uri}")
        except Exception as exc:  # noqa: BLE001 — a side artifact must not fail a finished run
            record.add_log(f"Warning: Could not save profiling artifact: {exc}")

        record.add_log(
            "Completed — "
            f"val={timings['time_validate_sec']:.2f}s | load={timings['time_load_sec']:.2f}s | "
            f"run={timings['time_run_sec']:.2f}s | save={timings['time_save_sec']:.2f}s | "
            f"total={timings['time_total_sec']:.2f}s"
        )

        # The record JSON is written last so that it includes every log line
        # above. It cannot contain its own checksum, so that one is only in
        # the record returned to the worker.
        try:
            json_data = record.model_dump_json(indent=2)
            record.add_artifact("record_json", write_text(json_data, record_uri, content_type="application/json"))
            record.add_log(f"Saved record JSON → {record_uri}")
        except Exception as exc:  # noqa: BLE001 — a side artifact must not fail a finished run
            record.add_log(f"Warning: Could not save record JSON: {exc}")

    except Exception as exc:
        record.status = "failed"
        record.add_log(f"Failed: {exc}")
        raise
    finally:
        sys.stdout = real_stdout

    real_stdout.write(record.model_dump_json() + "\n")
    real_stdout.flush()


if __name__ == "__main__":
    main(sys.argv[1])
