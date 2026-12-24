# services/worker/steps.py
"""
Registered pipeline steps: scripts reviewed in dissmodel-configs.

A step is a script that turns files into files between the cube and the
model (Open LUCC's ``complete_input.py`` and ``make_demand.py``, for
example). It is not code of the platform nor of a model library: it lives
where it was written (a repository at a tag), and the registry pins each
of its files by SHA-256, in ``steps/<name>/step.toml``::

    [step]
    name    = "olucc_complete_input"
    title   = "..."
    entry   = "scripts/complete_input.py"     # run as: python -E -s <entry> <args>
    args    = ["{in:raw}", "{out:input}"]      # {in:<name>} / {out:<name>} become paths
    requires = ["numpy", "rasterio"]          # modules that must import first
    timeout_minutes = 30

    [step.inputs]                              # name -> what the file must be
    raw = "GeoTIFF with the bands of the cube"

    [step.outputs]                             # name -> file name the step writes
    input  = "input.tif"
    report = "input.report.json"

    [[step.file]]                              # every file the step needs
    path   = "scripts/complete_input.py"       # where it goes in the run folder
    url    = "https://raw.githubusercontent.com/<org>/<repo>/<commit>/scripts/complete_input.py"
    sha256 = "<64 hex>"                        # checked after every download
    # or, without url, a file kept in the step's folder of the registry

The platform only runs steps of the registry, never a script sent by a
client. The same functions run the step on a client's computer (see
``examples/run_pipeline_locally.py``), so a client gets the same files and
checksums. This module uses only the standard library.
"""
from __future__ import annotations

import hashlib
import os
import re
import shutil
import subprocess  # nosec B404 # runs registered steps, pinned by SHA-256
import sys
import tomllib
import urllib.request
from pathlib import Path, PurePosixPath

NAME = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
HEX64 = re.compile(r"^[0-9a-f]{64}$")
PLACEHOLDER = re.compile(r"\{(in|out):([A-Za-z0-9_]+)\}")
# Environment kept for a step: what Python, GDAL and PROJ need, nothing else.
KEEP_ENV = ("PATH", "LANG", "LC_ALL", "TZ", "GDAL_DATA", "PROJ_DATA", "PROJ_LIB", "GDAL_CACHEMAX",
            "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE")
DEFAULT_TIMEOUT_MIN = 60


class StepError(RuntimeError):
    """A step that cannot be loaded, fetched or run, with the reason."""


# ── Loading ───────────────────────────────────────────────────────────────────

def sha256_file(path: str | Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def _relative(path: str) -> str:
    p = PurePosixPath(path)
    if p.is_absolute() or not p.parts or ".." in p.parts or "\\" in path:
        raise StepError(f"file path {path!r} must be relative and stay inside the run folder")
    return str(p)


def check_step(step: dict, folder: Path | None = None) -> list[str]:
    """Problems of a [step] table (empty when it can run)."""
    problems: list[str] = []
    for key in ("name", "title", "entry", "args"):
        if not step.get(key):
            problems.append(f"[step].{key} is missing")
    name = step.get("name", "")
    if name and not NAME.match(name):
        problems.append(f"[step].name {name!r} must be lowercase letters, digits, '_' or '-'")
    files = step.get("file") or []
    if not files:
        problems.append("[step] declares no [[step.file]]")
    paths = []
    for f in files:
        try:
            paths.append(_relative(str(f.get("path", ""))))
        except StepError as exc:
            problems.append(str(exc))
        if not HEX64.match(str(f.get("sha256", ""))):
            problems.append(f"file {f.get('path')!r}: sha256 must be 64 lowercase hex digits")
        url = f.get("url")
        if url and not str(url).startswith("https://"):
            problems.append(f"file {f.get('path')!r}: url must be https")
        if not url and folder is not None and not (folder / str(f.get("path", ""))).is_file():
            problems.append(f"file {f.get('path')!r}: no url and not in the step's folder")
    if step.get("entry") and step["entry"] not in paths:
        problems.append(f"[step].entry {step.get('entry')!r} is not one of the [[step.file]]")
    inputs, outputs = step.get("inputs") or {}, step.get("outputs") or {}
    for out_name, fname in outputs.items():
        try:
            _relative(str(fname))
        except StepError as exc:
            problems.append(f"output {out_name}: {exc}")
    for kind, ref in PLACEHOLDER.findall(" ".join(map(str, step.get("args") or []))):
        if ref not in (inputs if kind == "in" else outputs):
            problems.append(f"args use {{{kind}:{ref}}}, which [step.{kind}puts] does not declare")
    timeout = step.get("timeout_minutes", DEFAULT_TIMEOUT_MIN)
    if not isinstance(timeout, (int, float)) or timeout <= 0:
        problems.append("[step].timeout_minutes must be a positive number")
    return problems


def load_step(configs: Path, name: str) -> dict:
    """``steps/<name>/step.toml`` of the registry, checked; raises StepError."""
    folder = configs / "steps" / name
    path = folder / "step.toml"
    if not NAME.match(name) or not path.is_file():
        available = list_step_names(configs)
        raise StepError(f"Step '{name}' not found in the registry. Available: {available or 'none'}")
    raw = path.read_bytes()
    step = tomllib.loads(raw.decode("utf-8")).get("step") or {}
    problems = check_step(step, folder)
    if step.get("name") and step["name"] != name:
        problems.append(f"[step].name {step['name']!r} differs from the folder name {name!r}")
    if problems:
        raise StepError(f"step '{name}': " + "; ".join(problems))
    step["_folder"] = str(folder)
    step["_toml_sha256"] = hashlib.sha256(raw).hexdigest()
    return step


def list_step_names(configs: Path) -> list[str]:
    root = configs / "steps"
    if not root.is_dir():
        return []
    return sorted(p.name for p in root.iterdir() if (p / "step.toml").is_file() and NAME.match(p.name))


def describe_step(step: dict) -> dict:
    """What the API and the record show of a step."""
    return {
        "name": step["name"],
        "title": step.get("title"),
        "description": (step.get("description") or "").strip() or None,
        "entry": step["entry"],
        "args": step["args"],
        "inputs": step.get("inputs") or {},
        "outputs": step.get("outputs") or {},
        "requires": step.get("requires") or [],
        "files": [{"path": f["path"], "sha256": f["sha256"], "url": f.get("url")} for f in step["file"]],
        "origin": step.get("origin") or {},
        "step_toml_sha256": step.get("_toml_sha256"),
    }


# ── Fetching and running ──────────────────────────────────────────────────────

def cache_dir() -> Path:
    return Path(os.getenv("DISSMODEL_STEPS_CACHE") or Path.home() / ".cache" / "dissmodel-steps")


def _download(url: str, dest: Path) -> None:
    # Only https URLs pinned in the registry by SHA-256 reach here (check_step).
    with urllib.request.urlopen(url, timeout=120) as resp:  # nosec B310
        dest.write_bytes(resp.read())


def fetch_file(step: dict, entry: dict) -> Path:
    """The local copy of one file of the step, checked against its sha256."""
    sha = entry["sha256"]
    if not entry.get("url"):
        local = Path(step["_folder"]) / entry["path"]
        if sha256_file(local) != sha:
            raise StepError(f"step '{step['name']}': {entry['path']} in the registry does not match its sha256")
        return local
    cached = cache_dir() / sha[:2] / sha
    if cached.is_file() and sha256_file(cached) == sha:
        return cached
    cached.parent.mkdir(parents=True, exist_ok=True)
    tmp = cached.with_suffix(".part")
    try:
        _download(entry["url"], tmp)
    except OSError as exc:
        raise StepError(f"step '{step['name']}': could not download {entry['path']}: {exc}") from exc
    got = sha256_file(tmp)
    if got != sha:
        tmp.unlink(missing_ok=True)
        raise StepError(f"step '{step['name']}': {entry['path']} downloaded with sha256 {got[:12]}, "
                        f"the registry pins {sha[:12]}")
    tmp.replace(cached)
    return cached


def _step_env(home: Path) -> dict[str, str]:
    env = {k: os.environ[k] for k in KEEP_ENV if k in os.environ}
    env.update(HOME=str(home), PYTHONDONTWRITEBYTECODE="1", PYTHONHASHSEED="0", MPLBACKEND="Agg")
    return env


def render_args(step: dict, inputs: dict[str, str], outputs: dict[str, str]) -> list[str]:
    def sub(m: re.Match) -> str:
        table = inputs if m.group(1) == "in" else outputs
        return table[m.group(2)]

    return [PLACEHOLDER.sub(sub, str(a)) for a in step["args"]]


def run_step(step: dict, inputs: dict[str, str], workdir: str | Path, python: str | None = None) -> dict:
    """
    Run one registered step on local input files.

    ``workdir`` gets ``code/`` (the step's files at their paths) and
    ``out/`` (its outputs). The step runs as ``python -E -s <entry>``,
    with ``workdir`` as the current folder and home, and only the
    environment of ``KEEP_ENV``. Returns ``{"outputs": {name: {"path",
    "sha256"}}, "files": [...], "log": <last lines>, "seconds"}``;
    raises StepError when it fails or an output is missing.
    """
    import time

    work = Path(workdir)
    code, out = work / "code", work / "out"
    for folder in (code, out):
        if folder.exists():
            shutil.rmtree(folder)
        folder.mkdir(parents=True)
    missing = sorted(set(step.get("inputs") or {}) - set(inputs))
    if missing:
        raise StepError(f"step '{step['name']}': inputs {missing} were not given")
    for entry in step["file"]:
        dest = code / entry["path"]
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(fetch_file(step, entry), dest)
    outputs = {name: str(out / fname) for name, fname in (step.get("outputs") or {}).items()}
    for path in outputs.values():
        Path(path).parent.mkdir(parents=True, exist_ok=True)

    py = python or sys.executable
    env = _step_env(work)
    requires = step.get("requires") or []
    if requires:
        probe = subprocess.run([py, "-E", "-s", "-c", "import " + ", ".join(requires)],
                               cwd=work, env=env, capture_output=True, text=True, check=False)
        if probe.returncode:
            raise StepError(f"step '{step['name']}' needs {requires}: {probe.stderr.strip().splitlines()[-1:]}")

    cmd = [py, "-E", "-s", str(code / step["entry"]), *render_args(step, inputs, outputs)]
    timeout = float(step.get("timeout_minutes", DEFAULT_TIMEOUT_MIN)) * 60
    start = time.monotonic()
    try:
        proc = subprocess.run(cmd, cwd=work, env=env, capture_output=True, text=True,
                              timeout=timeout, check=False)
    except subprocess.TimeoutExpired as exc:
        raise StepError(f"step '{step['name']}' ran past {timeout / 60:.0f} min") from exc
    seconds = round(time.monotonic() - start, 1)
    log = (proc.stdout + proc.stderr).strip().splitlines()[-20:]
    if proc.returncode:
        raise StepError(f"step '{step['name']}' failed (exit {proc.returncode}): " + " | ".join(log[-3:]))
    result = {}
    for name, path in outputs.items():
        if not Path(path).is_file():
            raise StepError(f"step '{step['name']}' did not write its output '{name}' ({Path(path).name})")
        result[name] = {"path": path, "file": Path(path).name, "sha256": sha256_file(path)}
    return {
        "outputs": result,
        "inputs": {name: {"sha256": sha256_file(path)} for name, path in inputs.items()},
        "files": [{"path": f["path"], "sha256": f["sha256"]} for f in step["file"]],
        "log": log,
        "seconds": seconds,
    }
