# services/worker/official_cubes.py
"""
Official cubes: DisSCube recipes reviewed in the dissmodel-configs repository.

Each official cube is a folder of the configs checkout::

    cubes/<name>/
        cube.toml       [cube]: name, title, description, variables,
                        values_sha256 (optional), [cube.origin]
        pipeline.toml   the DisSCube pipeline file
        sources.toml    the file that only catalogs sources (optional)

The cube id is ``worker.cubes.cube_id`` of the two DisSCube files, as for
any cube sent to ``POST /cubes``, so an official cube is an ordinary cube
whose files come from the registry. A client names it ``cube://<name>``;
the API turns the name into the id of the recipe in the registry now.
``values_sha256`` in cube.toml is the content the recipe must give: a
build whose content differs is refused, and a job that reads the cube by
name is refused while the built cube does not match it.

Files are read from disk on every call, like the model specs (see
``worker.api_registry``): the configs-sync sidecar pulls in another
container.
"""
from __future__ import annotations

import re
import tomllib
from pathlib import Path

from worker.api_registry import configs_head, configs_path
from worker.cubes import cube_id

NAME = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")


def cubes_dir() -> Path:
    return configs_path() / "cubes"


def _read(path: Path) -> str:
    # Bytes, not read_text(): universal newlines would change the id of a file with CR.
    return path.read_bytes().decode("utf-8")


def is_official_name(ref: str) -> bool:
    return bool(NAME.match(ref)) and not (len(ref) == 64 and all(c in "0123456789abcdef" for c in ref))


def load_official(name: str) -> dict:
    """
    The recipe of official cube ``name``: its metadata, the two DisSCube
    files and the cube id they give. Raises FileNotFoundError when the
    registry has no such cube.
    """
    folder = cubes_dir() / name
    if not NAME.match(name) or not (folder / "cube.toml").exists() or not (folder / "pipeline.toml").exists():
        raise FileNotFoundError(
            f"Official cube '{name}' not found in the registry. Available: {official_names() or 'none'}"
        )
    meta = tomllib.loads(_read(folder / "cube.toml")).get("cube", {})
    pipeline = _read(folder / "pipeline.toml")
    sources = _read(folder / "sources.toml") if (folder / "sources.toml").exists() else None
    return {
        "name": name,
        "id": cube_id(pipeline, sources),
        "title": meta.get("title"),
        "description": (meta.get("description") or "").strip() or None,
        "variables": list(meta.get("variables") or []),
        "values_sha256": meta.get("values_sha256"),
        "disscube": meta.get("disscube"),
        "license": meta.get("license"),
        "origin": meta.get("origin") or {},
        "configs_commit": configs_head(),
        "pipeline_toml": pipeline,
        "sources_toml": sources,
    }


def official_names() -> list[str]:
    root = cubes_dir()
    if not root.exists():
        return []
    return sorted(p.name for p in root.iterdir() if p.is_dir() and NAME.match(p.name)
                  and (p / "cube.toml").exists())


def list_official() -> list[dict]:
    """Every official cube of the registry; a folder that does not load is listed with its error."""
    out = []
    for name in official_names():
        try:
            out.append(load_official(name))
        except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
            out.append({"name": name, "error": str(exc)})
    return out


def official_by_id() -> dict[str, str]:
    """Cube id -> official name, for the recipes in the registry now."""
    return {c["id"]: c["name"] for c in list_official() if "id" in c}


# ── Building what the registry declares ──────────────────────────────────────

def new_cube_state(recipe: dict) -> dict:
    """The Redis state of an official cube about to be built (see worker.cube_worker)."""
    from datetime import UTC, datetime

    return {
        "id": recipe["id"],
        "name": tomllib.loads(recipe["pipeline_toml"]).get("name"),
        "status": "pending",
        "created_at": datetime.now(UTC).isoformat(),
        "pipeline_toml": recipe["pipeline_toml"],
        "sources_toml": recipe["sources_toml"],
        "official": recipe["name"],
        "expected_values_sha256": recipe.get("values_sha256"),
        "queued_by": "registry",
    }


def queue_missing(redis_client) -> list[str]:
    """
    Queue the build of every official cube of the registry that this
    server does not have yet, and return their names.

    A merge in the configs repository is the authorization: once the
    configs-sync sidecar pulls a new recipe, the cube worker (which calls
    this on a timer) builds it. A cube that failed is not tried again by
    itself; an admin does it with ``POST /cubes/official/<name>?rebuild=true``.
    """
    import json

    from worker.cubes import CUBE_KEY_PREFIX, CUBE_QUEUE, check_pipeline

    queued = []
    for recipe in list_official():
        if "id" not in recipe or redis_client.get(f"{CUBE_KEY_PREFIX}{recipe['id']}"):
            continue
        try:
            for text in filter(None, (recipe["pipeline_toml"], recipe["sources_toml"])):
                check_pipeline(text, need_cache=False)
        except (ValueError, tomllib.TOMLDecodeError):
            continue
        state = new_cube_state(recipe)
        if redis_client.set(f"{CUBE_KEY_PREFIX}{recipe['id']}", json.dumps(state), nx=True):
            redis_client.lpush(CUBE_QUEUE, f"build:{recipe['id']}")
            queued.append(recipe["name"])
    return queued
