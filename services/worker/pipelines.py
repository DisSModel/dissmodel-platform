# services/worker/pipelines.py
"""
Pipelines: an official cube, registered steps and a model, in one request.

A pipeline file chains the three parts of an experiment::

    [pipeline]
    name  = "open_lucc_br_10km"
    title = "..."

    [input]                       # the cube: official name or id
    cube = "br_10km"
    # values_sha256 = "..."       # optional; an official cube brings its own

    [[step]]                      # registered steps, in order
    id  = "complete"
    use = "olucc_complete_input"  # steps/<use>/step.toml of the registry
    [step.inputs]
    raw = "cube"                  # "cube" or "<step id>.<output>"

    [[step]]
    id  = "demand"
    use = "olucc_make_demand"
    [step.inputs]
    input = "complete.input"

    [model]
    name  = "lucc_continuous_saturation"   # models/<name>.toml of the registry, or
    # spec = "model.toml"                  # a spec beside a registered pipeline file
    input = "complete.input"               # what becomes input_dataset
    [model.parameters]
    n_steps = 15
    [model.files]                          # parameters that take a file of the chain
    demand_csv = "demand.demand"

    [expected]                             # optional SHA-256 checks, reported per stage
    "complete.input" = "..."
    model = "..."

Registered pipelines live in ``pipelines/<name>/pipeline.toml`` of
dissmodel-configs; a client may also send a pipeline file of its own, but
it can only name cubes, steps and models of the registry, so the server
only runs code someone reviewed. Each step runs isolated (see
``worker.steps``), its outputs are stored in MinIO with their SHA-256 and
passed to the next; the model runs as an ordinary job whose record carries
the whole chain in ``metrics["pipeline"]``.
"""
from __future__ import annotations

import hashlib
import re
import tomllib
from pathlib import Path

from worker.steps import NAME, StepError, describe_step, load_step

PIPELINE_QUEUE = "queue:pipelines"
PIPELINE_KEY_PREFIX = "pipeline:"
REF = re.compile(r"^(cube|[a-z0-9][a-z0-9_-]{0,63}\.[A-Za-z0-9_]+)$")
HEX64 = re.compile(r"^[0-9a-f]{64}$")


class PipelineError(ValueError):
    """A pipeline file that cannot run, with the reason."""


def pipelines_dir(configs: Path) -> Path:
    return configs / "pipelines"


def registered_names(configs: Path) -> list[str]:
    root = pipelines_dir(configs)
    if not root.is_dir():
        return []
    return sorted(p.name for p in root.iterdir() if (p / "pipeline.toml").is_file() and NAME.match(p.name))


def load_registered(configs: Path, name: str) -> tuple[str, Path]:
    """Text and folder of ``pipelines/<name>/pipeline.toml``; raises FileNotFoundError."""
    folder = pipelines_dir(configs) / name
    path = folder / "pipeline.toml"
    if not NAME.match(name) or not path.is_file():
        raise FileNotFoundError(
            f"Pipeline '{name}' not found in the registry. Available: {registered_names(configs) or 'none'}")
    return path.read_bytes().decode("utf-8"), folder


def _model_spec(model: dict, configs: Path, folder: Path | None) -> tuple[str, dict, str]:
    """(model_name, spec, where the spec came from)."""
    from worker.api_registry import load_model_spec
    from worker.runner import _package_is_pinned

    if model.get("name") and model.get("spec"):
        raise PipelineError("[model] takes either name (a registered model) or spec, not both")
    if model.get("name"):
        try:
            spec = load_model_spec(str(model["name"]))
        except FileNotFoundError as exc:
            raise PipelineError(str(exc)) from exc
        return str(model["name"]), spec, f"models/{model['name']}.toml"
    if not model.get("spec"):
        raise PipelineError("[model] needs name (models/<name>.toml of the registry) or spec")
    if folder is None:
        raise PipelineError("[model].spec is only for registered pipelines; a request names a registered model")
    path = (folder / str(model["spec"])).resolve()
    if path.parent != folder.resolve() or not path.is_file():
        raise PipelineError(f"[model].spec {model['spec']!r} is not a file beside the pipeline")
    spec = tomllib.loads(path.read_text(encoding="utf-8"))
    package = spec.get("model", {}).get("package")
    if package and not _package_is_pinned(package):
        raise PipelineError(f"{path.name}: package {package!r} is not pinned to one version")
    name = spec.get("model", {}).get("name") or "model"
    return name, spec, f"pipelines/{folder.name}/{path.name}"


def plan(text: str, configs: Path, folder: Path | None = None) -> dict:
    """
    Check a pipeline file against the registry and return what the
    pipeline worker needs: the cube reference, each step's registry
    description, the model spec snapshot and how the files connect.
    The cube itself is checked by the API (it must be built and ready).
    """
    try:
        doc = tomllib.loads(text)
    except tomllib.TOMLDecodeError as exc:
        raise PipelineError(f"Invalid TOML: {exc}") from exc
    meta = doc.get("pipeline") or {}
    name = str(meta.get("name") or (folder.name if folder else "pipeline"))
    if folder is not None and name != folder.name:
        raise PipelineError(f"[pipeline].name {name!r} differs from the folder name {folder.name!r}")

    cube = doc.get("input") or {}
    if not cube.get("cube"):
        raise PipelineError("[input].cube is missing: the official cube (name) or a cube id")
    vsha = cube.get("values_sha256")
    if vsha is not None and not HEX64.match(str(vsha)):
        raise PipelineError("[input].values_sha256 must be 64 lowercase hex digits")
    vars_ = cube.get("vars")
    if vars_ is not None and not (isinstance(vars_, list) and all(isinstance(v, str) for v in vars_)):
        raise PipelineError("[input].vars must be a list of band names")

    available = {"cube"}
    steps: list[dict] = []
    for raw in doc.get("step") or []:
        sid = str(raw.get("id") or "")
        if not NAME.match(sid) or sid == "cube" or sid == "model":
            raise PipelineError(f"step id {sid!r} must be lowercase letters, digits, '_' or '-' (not cube/model)")
        if any(s["id"] == sid for s in steps):
            raise PipelineError(f"step id {sid!r} is used twice")
        try:
            step = load_step(configs, str(raw.get("use") or ""))
        except StepError as exc:
            raise PipelineError(f"step {sid}: {exc}") from exc
        inputs = dict(raw.get("inputs") or {})
        declared = set(step.get("inputs") or {})
        if set(inputs) != declared:
            raise PipelineError(f"step {sid}: inputs {sorted(inputs)} but '{step['name']}' takes {sorted(declared)}")
        for key, ref in inputs.items():
            if ref not in available:
                raise PipelineError(f"step {sid}: input {key} = {ref!r} is not the cube or an earlier step's output")
        steps.append({"id": sid, "use": step["name"], "inputs": inputs, "step": describe_step(step)})
        available |= {f"{sid}.{out}" for out in step.get("outputs") or {}}

    model = doc.get("model") or {}
    model_name, spec, spec_source = _model_spec(model, configs, folder)
    model_input = str(model.get("input") or "cube")
    if model_input not in available:
        raise PipelineError(f"[model].input {model_input!r} is not the cube or a step's output")
    files = dict(model.get("files") or {})
    for param, ref in files.items():
        if ref not in available:
            raise PipelineError(f"[model.files].{param} = {ref!r} is not the cube or a step's output")
    parameters = dict(model.get("parameters") or {})
    clash = sorted(set(parameters) & set(files))
    if clash:
        raise PipelineError(f"{clash} are both in [model.parameters] and [model.files]")

    expected = {str(k): str(v) for k, v in (doc.get("expected") or {}).items()}
    for key, value in expected.items():
        if key == "cube":
            raise PipelineError("[expected] cube: the cube's file changes at every build; "
                                "declare its content as [input].values_sha256")
        if key != "model" and key not in available:
            raise PipelineError(f"[expected] {key!r} is not the cube, a step's output or model")
        if not HEX64.match(value):
            raise PipelineError(f"[expected] {key}: must be a SHA-256 (64 lowercase hex digits)")

    return {
        "name": name,
        "title": meta.get("title"),
        "description": (meta.get("description") or "").strip() or None,
        "source": f"pipelines/{folder.name}/pipeline.toml" if folder else "request",
        "pipeline_sha256": hashlib.sha256(text.encode("utf-8")).hexdigest(),
        "cube": {"ref": str(cube["cube"]), "vars": vars_, "values_sha256": vsha},
        "steps": steps,
        "model": {
            "name": model_name,
            "spec_source": spec_source,
            "resolved_spec": spec,
            "input": model_input,
            "parameters": parameters,
            "files": files,
            "band_map": dict(model.get("band_map") or {}),
        },
        "expected": expected,
    }


def stages(planned: dict) -> list[dict]:
    """The stages a pipeline goes through, in order, as GET /pipelines/{id} shows them."""
    out = [{"id": "cube", "kind": "cube", "status": "pending"}]
    out += [{"id": s["id"], "kind": "step", "use": s["use"], "status": "pending"} for s in planned["steps"]]
    out.append({"id": "model", "kind": "model", "model": planned["model"]["name"], "status": "pending"})
    return out


def chain(state: dict) -> dict:
    """What a model record keeps of the pipeline that made its inputs."""
    planned = state["plan"]
    by_id = {st["id"]: st for st in state["stages"]}
    steps = []
    for s in planned["steps"]:
        st = by_id.get(s["id"], {})
        steps.append({
            "id": s["id"], "use": s["use"],
            "step_toml_sha256": s["step"]["step_toml_sha256"],
            "origin": s["step"]["origin"],
            "files": s["step"]["files"],
            "inputs": {k: {"ref": ref, "sha256": (st.get("inputs") or {}).get(k, {}).get("sha256")}
                       for k, ref in s["inputs"].items()},
            "outputs": st.get("outputs") or {},
            "seconds": st.get("seconds"),
        })
    cube = {k: v for k, v in by_id.get("cube", {}).items() if k not in ("kind", "status")}
    return {
        "id": state["id"],
        "name": planned["name"],
        "source": planned["source"],
        "pipeline_sha256": planned["pipeline_sha256"],
        "configs_commit": state.get("configs_commit"),
        "cube": cube,
        "steps": steps,
        "model": {"name": planned["model"]["name"], "spec_source": planned["model"]["spec_source"],
                  "input": planned["model"]["input"], "files": planned["model"]["files"]},
    }


def refresh(state: dict, record: dict | None) -> tuple[dict, bool]:
    """
    Bring the model stage of a pipeline up to date from its experiment
    record (``record`` as GET /experiments/{id} gives it). Returns the
    state and whether it changed.
    """
    if not record or state.get("status") not in ("model",):
        return state, False
    st = next(x for x in state["stages"] if x["id"] == "model")
    before = dict(st), state.get("status")
    status = str(record.get("status") or "")
    metrics = record.get("metrics") or {}
    st["experiment_status"] = status
    st["phase"] = metrics.get("phase")
    st["started_at"] = metrics.get("started_at")
    st["status"] = {"pending": "queued", "running": "running"}.get(status, status)
    if status == "completed":
        st["finished_at"] = metrics.get("finished_at")
        st["output_path"] = record.get("output_path")
        st["output_sha256"] = record.get("output_sha256")
        expected = state["plan"]["expected"].get("model")
        if expected:
            st["checks"] = {"output": {"expected": expected, "matches": expected == st["output_sha256"]}}
        state["status"] = "completed"
        state["finished_at"] = st["finished_at"]
    elif status in ("failed", "cancelled"):
        state["status"] = status
        state["error"] = f"model run {status}"
    return state, (dict(st), state.get("status")) != before


def summary(state: dict) -> dict:
    """GET /pipelines/{id} without the plan's snapshots (spec texts, step files)."""
    current: str | None = next((str(st["id"]) for st in state["stages"]
                                if st["status"] in ("running", "queued")), None)
    checks = [c for st in state["stages"] for c in (st.get("checks") or {}).values()]
    return {
        "id": state["id"],
        "name": state["plan"]["name"],
        "title": state["plan"].get("title"),
        "source": state["plan"]["source"],
        "status": state["status"],
        "current_stage": current,
        "created_at": state.get("created_at"),
        "started_at": state.get("started_at"),
        "finished_at": state.get("finished_at"),
        "error": state.get("error"),
        "cube_uri": state.get("cube_uri"),
        "experiment_id": state.get("experiment_id"),
        "checks_ok": None if not checks else all(c["matches"] for c in checks),
        "stages": state["stages"],
    }
