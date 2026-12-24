# services/worker/executors/disscube_pipeline.py
"""
Run a DisSCube pipeline file on the worker and keep its GeoTIFF.

    [model]
    executor_module = "worker.executors"
    name  = "disscube_pipeline"
    class = "disscube_pipeline"

The job's ``input_dataset`` is the pipeline TOML (``s3://``, ``https://``
or a local path). Optional parameters:

``sources``
    A second pipeline TOML that only catalogs the sources (the
    ``sources.toml`` of a workflow), run first in the same workspace, as
    ``disscube fetch`` + ``disscube run`` do in the Open LUCC Makefile.
``variables``
    Names to export (default: every derived variable).

The steps are those of the command line: ``fetch`` (download and check
the declared SHA-256 of each remote source), ``run`` (derive the
variables) and ``export`` (GeoTIFF). The output is that GeoTIFF; the
pipeline's ``run.json`` is saved next to it and copied into
``metrics['disscube_run']``, and the version of DisSCube into the
environment, so the record says how the cube was built.

Sources of type ``file`` without ``url`` read files of the worker: their
paths must be absolute and lie under ``DISSMODEL_CUBE_FILE_ROOTS``
(default ``/data/inputs``). With ``url`` they are downloaded into
DisSCube's cache and their path must stay inside it. So a pipeline sent
through the API cannot read other files of the server.
"""
from __future__ import annotations

import json
import os
import posixpath
import tempfile
import tomllib
from pathlib import Path

from dissmodel.executor import ModelExecutor

from worker.downloads import download_timeout, fetch_with_retries

DEFAULT_FILE_ROOTS = "/data/inputs"


def file_roots() -> list[Path]:
    raw = os.getenv("DISSMODEL_CUBE_FILE_ROOTS", DEFAULT_FILE_ROOTS)
    return [Path(p).resolve() for p in raw.split(",") if p.strip()]


def _cache_root() -> Path:
    from disscube.pipeline.runner import _raw_cache_dir

    return Path(_raw_cache_dir()).resolve()


def _inside(path: Path, roots: list[Path]) -> bool:
    real = path.resolve()
    return any(real == r or r in real.parents for r in roots)


def check_file_sources(text: str) -> None:
    """
    Refuse ``type = "file"`` sources that would read files of the worker
    outside the allowed places.

    A file source with ``url`` is downloaded into DisSCube's cache (its
    ``path`` is the name in the cache, checked against the declared
    SHA-256): the path must stay inside the cache. A file source without
    ``url`` reads a file of the worker: the path must be absolute and
    under ``DISSMODEL_CUBE_FILE_ROOTS``.
    """
    spec = tomllib.loads(text)
    roots = file_roots()
    for source in spec.get("source", []):
        if source.get("type") != "file":
            continue
        raw = str(source.get("path", ""))
        if raw.startswith("zip://"):
            raw = raw[len("zip://"):].split("!")[0]
        if "://" in raw:
            continue   # read remotely by GDAL, not from the worker's disk
        path = Path(raw)
        sid = source.get("id")
        if source.get("url"):
            cache = _cache_root()
            if path.is_absolute() or not _inside(cache / path, [cache]):
                raise ValueError(f"source '{sid}': a downloaded file's path must stay inside the DisSCube cache")
            continue
        if not path.is_absolute():
            raise ValueError(
                f"source '{sid}': file paths must be absolute on the platform "
                f"(under {', '.join(map(str, roots))})"
            )
        if not _inside(path, roots):
            raise ValueError(f"source '{sid}': {path} is outside {', '.join(map(str, roots))}")


def _fetch_text(uri: str) -> tuple[str, str]:
    from dissmodel.io._utils import resolve_uri

    content, sha = resolve_uri(uri)
    return content.decode("utf-8"), sha


def _cli(*args: str) -> None:
    from disscube.cli import main

    code = main(list(args))
    if code:
        raise RuntimeError(f"disscube {' '.join(args[:1])} failed with exit code {code}")


class DisscubePipelineExecutor(ModelExecutor):
    name = "disscube_pipeline"

    def validate(self, record):
        import disscube  # noqa: F401  (fails early when the worker lacks it)

    def load(self, record):
        workdir = Path(tempfile.mkdtemp(prefix="disscube-job-"))
        pipeline, sha = _fetch_text(record.source.uri)
        check_file_sources(pipeline)
        record.source.checksum = sha
        files = {"pipeline": workdir / "pipeline.toml"}
        files["pipeline"].write_text(pipeline, encoding="utf-8")

        sources_uri = record.parameters.get("sources")
        if sources_uri:
            text, sources_sha = _fetch_text(str(sources_uri))
            check_file_sources(text)
            files["sources"] = workdir / "sources.toml"
            files["sources"].write_text(text, encoding="utf-8")
            record.metrics.setdefault("aux_inputs", {})["sources"] = {"uri": sources_uri, "sha256": sources_sha}
        record.add_log(f"Pipeline {sha[:12]}" + (f", sources {sources_sha[:12]}" if sources_uri else ""))
        return workdir, files

    def run(self, data, record):
        workdir, files = data
        workspace = workdir / "workspace"
        output = workdir / "cube.tif"
        with download_timeout():
            if "sources" in files:
                fetch_with_retries(lambda: _cli("fetch", str(files["sources"])), "the sources file")
                _cli("run", str(files["sources"]), "--workspace", str(workspace))
            fetch_with_retries(lambda: _cli("fetch", str(files["pipeline"])), "the pipeline file")
            _cli("run", str(files["pipeline"]), "--workspace", str(workspace))
        args = ["export", str(files["pipeline"]), "--workspace", str(workspace), "--output", str(output)]
        variables = record.parameters.get("variables")
        if variables:
            args += ["--variables", *[str(v) for v in variables]]
        _cli(*args)
        run_json = workspace / "run.json"
        if run_json.exists():
            record.metrics["disscube_run"] = json.loads(run_json.read_text(encoding="utf-8"))
        return output, run_json

    def save(self, result, record):
        from importlib.metadata import version

        from dissmodel.io._utils import write_bytes, write_text

        output, run_json = result
        uri = record.output_path or "cube.tif"
        record.artifacts["output"] = write_bytes(output.read_bytes(), uri, content_type="image/tiff")
        record.output_path = uri
        if run_json.exists():
            run_uri = posixpath.join(posixpath.dirname(uri) or ".", "disscube_run.json")
            record.add_artifact("disscube_run", write_text(run_json.read_text(encoding="utf-8"), run_uri,
                                                           content_type="application/json"))
        record.metrics.setdefault("environment", {}).setdefault("packages", {})["disscube"] = version("disscube")
        record.status = "completed"
        return record
