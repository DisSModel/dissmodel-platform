# services/worker/runner.py
"""
Build ExperimentRecords from API requests and run them in a subprocess.

Every record gets an ``output_path`` under ``DISSMODEL_OUTPUT_ROOT``
(``s3://dissmodel-outputs/experiments`` by default), one folder per
experiment. Without it, executors fall back to a file name relative to
the worker's working directory, which lives inside the container and is
lost on restart.
"""
from __future__ import annotations

import importlib.metadata
import logging
import os
import subprocess
import sys
import tempfile
import time
import tomllib
from collections.abc import Callable
from pathlib import Path

from dissmodel.executor.schemas import ExperimentRecord, InlineJobRequest, JobRequest

from worker.api_registry import configs_head, load_model_spec
from worker.storage import env_flag

logger = logging.getLogger(__name__)

DEFAULT_OUTPUT_ROOT = "s3://dissmodel-outputs/experiments"

# Key in record.metrics that links a reproduction to the experiment it repeats.
REPRODUCES_KEY = "reproduces"
# Absolute tolerance declared for a reproduction (enables the "equivalent" verdict).
REPRODUCTION_ATOL_KEY = "reproduction_atol"


# ── Provenance helpers ────────────────────────────────────────────────────────

def _code_version() -> str:
    """Installed dissmodel version, or 'dev' if not installed."""
    try:
        return importlib.metadata.version("dissmodel")
    except importlib.metadata.PackageNotFoundError:
        return "dev"


def output_root() -> str:
    return os.getenv("DISSMODEL_OUTPUT_ROOT", DEFAULT_OUTPUT_ROOT).rstrip("/")


def default_output_path(record: ExperimentRecord) -> str:
    """
    ``<root>/<experiment_id>/output<suffix>``.

    The suffix comes from ``model.output_suffix`` in the spec
    (default ``.tif``, which is what the raster executors write).
    """
    suffix = record.resolved_spec.get("model", {}).get("output_suffix", ".tif")
    return f"{output_root()}/{record.experiment_id}/output{suffix}"


# Keys of [model] that describe the registration, not the run. The same set
# as dissmodel.executor.cli._SPEC_METADATA_KEYS (checked by a test), plus
# the platform's own output_suffix.
SPEC_METADATA_KEYS = frozenset({
    "executor_module", "name", "class", "description", "package", "dissmodel",
    "output_suffix",
})


def _merge_parameters(resolved_spec: dict, overrides: dict) -> dict:
    """
    ``record.parameters`` for a run, in increasing precedence:

    1. every key of ``[model]`` that is not registration metadata or
       ``[model.parameters]`` (e.g. ``land_use_types``, ``[[model.potential]]``,
       ``[model.static]``);
    2. ``[model.parameters]``;
    3. the request's ``parameters``.

    This is what ``dissmodel``'s CLI does with ``--toml`` (``_load_toml``)
    and what ``ModelExecutor.run()`` expects. Taking only layer 2, as
    v0.1.0 did, left the DisSLUCC executors without ``land_use_types``
    and the coefficients, and they failed ``validate()``.
    """
    model = dict(resolved_spec.get("model", {}))

    # land_use_types may be a table ([model.land_use_types] types = [...]).
    land_use_types = model.get("land_use_types")
    if isinstance(land_use_types, dict):
        model["land_use_types"] = land_use_types.get("types", [])

    spec_extra = {k: v for k, v in model.items() if k not in SPEC_METADATA_KEYS and k != "parameters"}
    return {**spec_extra, **model.get("parameters", {}), **overrides}


def _dissmodel_requirement_warning(spec: dict) -> str | None:
    """Warning when the installed dissmodel does not satisfy ``model.dissmodel``."""
    required = spec.get("model", {}).get("dissmodel")
    if not required:
        return None
    from packaging.specifiers import InvalidSpecifier, SpecifierSet

    try:
        ok = _code_version() in SpecifierSet(required)
    except InvalidSpecifier:
        return f"Warning: model.dissmodel '{required}' is not a valid version specifier"
    if ok:
        return None
    return f"Warning: the model requires dissmodel {required}; {_code_version()} is installed"


def _infer_source_type(uri: str) -> str:
    """Infer DataSource.type from the URI scheme."""
    if uri.startswith("cube://"):
        return "cube"
    if uri.startswith("s3://"):
        return "s3"
    if uri.startswith(("http://", "https://")):
        return "http"
    return "local"


def _package_is_pinned(package: str) -> bool:
    """
    True when the package spec names one exact version.

    ``name==1.2.3`` and ``git+https://...@<40-hex commit>`` are pinned;
    a branch, a tag-less git URL, a range or a local path are not, and
    the record then cannot say which code ran.
    """
    if "==" in package:
        return True
    if package.startswith("git+") and "@" in package:
        ref = package.rsplit("@", 1)[1]
        return len(ref) == 40 and all(c in "0123456789abcdef" for c in ref.lower())
    return False


# ── Inline spec policy ────────────────────────────────────────────────────────

# Modules an inline spec may name in ``executor_module`` without
# DISSMODEL_INLINE_ALLOW_PACKAGES: the ecosystem installed in the worker
# image and the executors bundled with the platform.
DEFAULT_INLINE_MODULES = "dissmodel,disslucc,disscube,worker.executors"


class InlineSpecRejected(ValueError):
    """An inline spec asks for code the platform does not run for any API key."""


def _inline_modules() -> list[str]:
    raw = os.getenv("DISSMODEL_INLINE_MODULES", DEFAULT_INLINE_MODULES)
    return [m.strip() for m in raw.split(",") if m.strip()]


def check_inline_spec(spec: dict) -> None:
    """
    Refuse an inline spec that would install or import arbitrary code.

    Anyone with an API key can send an inline spec. By default it may not
    name ``model.package`` (a pip install of any PyPI name, git URL or local
    path) and its ``executor_module`` must be one of
    ``DISSMODEL_INLINE_MODULES`` or a submodule of one. Registered specs are
    not checked: the registry repository is the place for trusted code.
    ``DISSMODEL_INLINE_ALLOW_PACKAGES=1`` lifts both limits, for a server
    where every key holder is trusted to run code in the worker.
    """
    if env_flag("DISSMODEL_INLINE_ALLOW_PACKAGES"):
        return
    model = spec.get("model", {})
    if not isinstance(model, dict):
        raise InlineSpecRejected("[model] must be a table")

    if model.get("package"):
        raise InlineSpecRejected(
            "Inline specs may not set model.package on this server; "
            "register the model in the configs repository instead"
        )

    module = model.get("executor_module")
    if module:
        allowed = _inline_modules()
        if not isinstance(module, str) or not any(
            module == m or module.startswith(f"{m}.") for m in allowed
        ):
            raise InlineSpecRejected(
                f"Inline specs may only import executors from: {', '.join(allowed)}"
            )


# ── Package installation ──────────────────────────────────────────────────────

# Distributions left out of the constraints file: pip's own tooling may
# be upgraded by a package's build requirements without touching the run.
_UNCONSTRAINED = frozenset({"pip", "setuptools", "wheel"})


def _canonical(name: str) -> str:
    return name.lower().replace("_", "-").replace(".", "-")


def image_constraints() -> list[str]:
    """
    ``name==version`` for every distribution installed in the worker.

    Passed to pip as a constraints file (``-c``) when a model package is
    installed, so the package may add what it needs but may not upgrade
    or downgrade anything the image already has, ``dissmodel`` first of
    all. Without it, ``pip install`` of a package that asks for
    ``dissmodel<0.7`` replaced the core for every later job until the
    container restarted.
    """
    import importlib.metadata as md

    pins: dict[str, str] = {}
    for dist in md.distributions():
        name = dist.metadata["Name"]
        if not name or _canonical(name) in _UNCONSTRAINED:
            continue
        pins[_canonical(name)] = f"{_canonical(name)}=={dist.version}"
    return sorted(pins.values())


def _ensure_package(spec: dict) -> None:
    """
    Install the model package declared in the spec (``model.package``).

    Supports ``name==1.2.3`` (PyPI), ``git+https://github.com/org/repo@<commit>``
    and a local path (editable install, development only). No-op if the
    field is absent.

    Every distribution already in the worker is pinned through a
    constraints file (see ``image_constraints``). A package whose
    requirements conflict with the image fails here, with pip's
    explanation, instead of changing the worker for the jobs that follow.
    ``DISSMODEL_PACKAGE_CONSTRAINTS=0`` turns the constraints off.
    """
    package = spec.get("model", {}).get("package")
    if not package:
        return

    logger.info(f"Installing package: {package}")

    if package.startswith("/"):
        cmd = [sys.executable, "-m", "pip", "install", "-e", package, "--quiet", "--disable-pip-version-check"]
    else:
        cmd = [sys.executable, "-m", "pip", "install", package, "--quiet", "--no-cache-dir", "--disable-pip-version-check"]

    constraints_path = None
    if os.getenv("DISSMODEL_PACKAGE_CONSTRAINTS", "1").strip().lower() not in ("0", "false", "no"):
        with tempfile.NamedTemporaryFile(mode="w", suffix=".txt", delete=False) as f:
            f.write("\n".join(image_constraints()) + "\n")
            constraints_path = f.name
        cmd += ["-c", constraints_path]

    try:
        result = subprocess.run(cmd, capture_output=True, text=True, check=False)
    finally:
        if constraints_path:
            os.unlink(constraints_path)

    if result.returncode != 0:
        detail = (result.stderr or result.stdout).strip()
        hint = (
            "The package asks for versions that differ from the worker image "
            "(for example another dissmodel); pin it to a release that accepts "
            "the image's versions."
            if constraints_path and ("conflict" in detail.lower() or "ResolutionImpossible" in detail)
            else "Check the 'package' field in the model TOML."
        )
        raise RuntimeError(f"Failed to install package '{package}':\n{detail}\n{hint}")


# ── Record factories ──────────────────────────────────────────────────────────

def _finish_record(record: ExperimentRecord, input_dataset: str) -> ExperimentRecord:
    record.source.uri  = input_dataset
    record.source.type = _infer_source_type(input_dataset)
    record.output_path = default_output_path(record)

    package = record.resolved_spec.get("model", {}).get("package")
    if package and not _package_is_pinned(package):
        record.add_log(
            f"Warning: model.package '{package}' is not pinned to one version; "
            f"the installed version is recorded in metrics['environment']"
        )
    warning = _dissmodel_requirement_warning(record.resolved_spec)
    if warning:
        record.add_log(warning)
    return record


def build_record(req: JobRequest) -> ExperimentRecord:
    """
    Build an ExperimentRecord from a JobRequest.
    Snapshots the model spec at submission time — immutable from here on.
    """
    spec = load_model_spec(req.model_name)

    record = ExperimentRecord(
        model_name    = req.model_name,
        model_commit  = configs_head(),
        code_version  = _code_version(),
        resolved_spec = spec,
        input_format  = req.input_format,
        column_map    = req.column_map,
        band_map      = req.band_map,
        parameters    = _merge_parameters(spec, req.parameters),
    )
    _finish_record(record, req.input_dataset)
    record.add_log(f"Record created — model={req.model_name} commit={record.model_commit}")
    return record


def build_record_from_spec(
    model_name: str,
    spec: dict,
    model_commit: str,
    input_dataset: str,
    parameters: dict | None = None,
    band_map: dict | None = None,
) -> ExperimentRecord:
    """
    Record for a model run whose spec was already read and checked, as a
    pipeline does (``worker.pipelines``): the spec of the registry, or one
    reviewed beside a registered pipeline.
    """
    record = ExperimentRecord(
        model_name    = model_name,
        model_commit  = model_commit,
        code_version  = _code_version(),
        resolved_spec = spec,
        band_map      = band_map or {},
        parameters    = _merge_parameters(spec, parameters or {}),
    )
    _finish_record(record, input_dataset)
    record.add_log(f"Record created by a pipeline — model={model_name} commit={model_commit}")
    return record


def build_record_inline(req: InlineJobRequest) -> ExperimentRecord:
    """
    Build an ExperimentRecord from an inline TOML spec.
    Marked as not reproducible via the registry (``model_commit='local-inline'``).
    """
    spec = tomllib.loads(req.model_spec_toml)
    check_inline_spec(spec)

    record = ExperimentRecord(
        model_name    = spec.get("model", {}).get("name", "inline"),
        model_commit  = "local-inline",
        code_version  = _code_version(),
        resolved_spec = spec,
        input_format  = req.input_format,
        column_map    = req.column_map,
        band_map      = req.band_map,
        parameters    = _merge_parameters(spec, req.parameters),
    )
    _finish_record(record, req.input_dataset)
    record.add_log("Record created from inline spec — not reproducible via registry")
    return record


def build_reproduction(original: ExperimentRecord, atol: float | None = None) -> ExperimentRecord:
    """
    New record that repeats ``original`` from its stored snapshot.

    Uses the original ``resolved_spec``, input, mappings and parameters,
    so it does not depend on the current state of the registry. The
    ``code_version`` is the one installed now, because that is the code
    that will run; a reproduction under a different version is still
    useful, but the record must say so. ``metrics['reproduces']`` links
    back to the original; the worker compares the outputs when the run
    ends (``metrics['reproduction']``).
    """
    record = ExperimentRecord(
        model_name    = original.model_name,
        model_commit  = original.model_commit,
        code_version  = _code_version(),
        resolved_spec = original.resolved_spec,
        input_format  = original.input_format,
        column_map    = original.column_map,
        band_map      = original.band_map,
        parameters    = original.parameters,
        period        = original.period,
        source        = original.source.model_copy(),
    )
    record.output_path = default_output_path(record)
    record.metrics[REPRODUCES_KEY] = original.experiment_id
    if atol is not None:
        record.metrics[REPRODUCTION_ATOL_KEY] = atol
    record.add_log(f"Reproducing experiment={original.experiment_id}")
    if record.code_version != original.code_version:
        record.add_log(
            f"Warning: dissmodel {record.code_version} installed; "
            f"the original ran with {original.code_version}"
        )
    return record


# ── Execution ─────────────────────────────────────────────────────────────────

DEFAULT_JOB_TIMEOUT = 24 * 3600   # seconds; DISSMODEL_JOB_TIMEOUT=0 removes the limit
POLL_SECONDS = 2.0


class JobCancelled(RuntimeError):
    """The job was cancelled while it ran (DELETE /job/{id})."""


class JobTimedOut(RuntimeError):
    """The job ran longer than DISSMODEL_JOB_TIMEOUT."""


def job_timeout() -> float | None:
    """Seconds a job may run, from ``DISSMODEL_JOB_TIMEOUT``; None means no limit."""
    raw = os.getenv("DISSMODEL_JOB_TIMEOUT", "").strip()
    try:
        value = float(raw) if raw else float(DEFAULT_JOB_TIMEOUT)
    except ValueError:
        logger.warning(f"DISSMODEL_JOB_TIMEOUT={raw!r} is not a number; using {DEFAULT_JOB_TIMEOUT}")
        value = float(DEFAULT_JOB_TIMEOUT)
    return value if value > 0 else None


def job_memory_limit() -> int | None:
    """Bytes of address space a job may use, from ``DISSMODEL_JOB_MAX_MEMORY_MB``; None = no limit."""
    raw = os.getenv("DISSMODEL_JOB_MAX_MEMORY_MB", "").strip()
    try:
        mb = int(raw) if raw else 0
    except ValueError:
        logger.warning(f"DISSMODEL_JOB_MAX_MEMORY_MB={raw!r} is not a whole number; no limit")
        mb = 0
    return mb * 1024 * 1024 if mb > 0 else None


def _limit_memory(limit: int):
    """preexec_fn for the job subprocess: cap its address space (Linux)."""
    def apply() -> None:
        import resource
        resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
    return apply


def _stop(proc: subprocess.Popen) -> tuple[str, str]:
    """Terminate the job subprocess (kill after 10 s) and collect its output."""
    proc.terminate()
    try:
        return proc.communicate(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        return proc.communicate()


def run_experiment(
    record: ExperimentRecord,
    on_progress: Callable[[str], None] | None = None,
    should_cancel: Callable[[], bool] | None = None,
    timeout: float | None = None,
    poll_seconds: float | None = None,
) -> ExperimentRecord:
    """
    Execute a simulation end-to-end in a subprocess.

    The package declared in the spec is installed here, in the parent
    process, so the subprocess starts with it importable and registers
    the executor on import.

    While the subprocess runs, every ``poll_seconds`` (default ``POLL_SECONDS``):

    - ``on_progress(phase)`` is called when the executor enters a new
      lifecycle phase (``validate``, ``load``, ``run``, ``save``), read
      from the file the subprocess writes through dissmodel's ``on_phase``;
    - ``should_cancel()`` is asked; when it answers True the subprocess
      is stopped and ``JobCancelled`` is raised;
    - after ``timeout`` seconds (default ``job_timeout()``) the subprocess
      is stopped and ``JobTimedOut`` is raised.
    """
    # Inline specs (and their reproductions) are checked again here, so a
    # record queued before the policy, or written to Redis by other means,
    # cannot install or import code either.
    if record.model_commit == "local-inline":
        try:
            check_inline_spec(record.resolved_spec)
        except InlineSpecRejected as exc:
            record.status = "failed"
            record.add_log(f"Rejected: {exc}")
            raise RuntimeError(str(exc)) from exc

    record.status = "running"
    record.add_log("Dispatching to subprocess...")

    _ensure_package(record.resolved_spec)

    limit = job_timeout() if timeout is None else (timeout if timeout > 0 else None)
    poll = POLL_SECONDS if poll_seconds is None else poll_seconds

    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
        f.write(record.model_dump_json())
        record_path = f.name
    progress_path = record_path + ".phase"

    env = {**os.environ, "DISSMODEL_PROGRESS_FILE": progress_path}
    started = time.monotonic()
    last_phase = ""

    try:
        memory = job_memory_limit()
        proc = subprocess.Popen(
            [sys.executable, "-m", "worker.job_runner", record_path],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env,
            preexec_fn=_limit_memory(memory) if memory else None,  # noqa: PLW1509
        )
        while True:
            try:
                stdout, stderr = proc.communicate(timeout=poll)
                break
            except subprocess.TimeoutExpired:
                pass

            try:
                phase = Path(progress_path).read_text().strip()
            except OSError:
                phase = ""
            if phase and phase != last_phase:
                last_phase = phase
                if on_progress:
                    on_progress(phase)

            if should_cancel and should_cancel():
                _stop(proc)
                record.status = "cancelled"
                record.add_log("Cancelled while running")
                raise JobCancelled("cancelled while running")

            elapsed = time.monotonic() - started
            if limit is not None and elapsed > limit:
                _stop(proc)
                record.status = "failed"
                record.add_log(f"Timed out after {elapsed:.0f} s (DISSMODEL_JOB_TIMEOUT={limit:.0f})")
                raise JobTimedOut(f"timed out after {elapsed:.0f} s")

        if proc.returncode != 0:
            record.status = "failed"
            if memory and "MemoryError" in stderr:
                record.add_log(f"Out of memory: the job hit DISSMODEL_JOB_MAX_MEMORY_MB={memory // (1024 * 1024)}")
            record.add_log(f"Subprocess failed:\n{stderr}")
            logger.error(f"job_runner stderr:\n{stderr}")
            raise RuntimeError(stderr)

        return ExperimentRecord.model_validate_json(stdout)

    finally:
        for path in (record_path, progress_path):
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass


def reproduce_experiment(original: ExperimentRecord) -> ExperimentRecord:
    """Re-run an experiment from its stored snapshot (synchronously)."""
    return run_experiment(build_reproduction(original))
