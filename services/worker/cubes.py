# services/worker/cubes.py
"""
Cubes as a resource of the platform.

A cube is what a DisSCube pipeline file builds: the variables derived on a
grid from declared sources. Until now the platform only received the
finished GeoTIFF; here a cube is built once on the server, kept, listed by
the API and read by any model job by reference::

    input_dataset = "cube://<cube_id>"                    # every variable
    input_dataset = "cube://<cube_id>?vars=forest,roads"  # a subset of bands

The cube id is the SHA-256 of the pipeline file and of the optional sources
file, so the same files always name the same cube and are never built
twice. A built cube lives in ``DISSMODEL_CUBES_ROOT/<id>/`` (a volume
shared by the cube worker, read-write, and the model workers, read-only):

    workspace/      DisSCube's catalog.db, store/ and run.json
    cube.tif        every derived variable, as `disscube export` writes it,
                    saved as a Cloud Optimized GeoTIFF
    manifest.json   id, checksums, variables, DisSCube version, run.json

The state of each cube (``pending``, ``building``, ``ready``, ``failed``)
is kept in Redis under ``cube:<id>``; ``queue:cubes`` feeds the cube
worker (``python -m worker.cube_worker``), kept apart from the model
queues because building a cube is download and disk work.

This module imports DisSCube only inside the functions that build, so the
API, which has no DisSCube, can import it.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
import tomllib
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import parse_qs, urlparse

CUBE_SCHEME = "cube://"
CUBE_QUEUE = "queue:cubes"
CUBE_KEY_PREFIX = "cube:"
CUBE_TIF = "cube.tif"
MANIFEST = "manifest.json"
DEFAULT_CUBES_ROOT = "/data/cubes"
DEFAULT_FILE_ROOTS = "/data/inputs"


# ── Identity and storage ──────────────────────────────────────────────────────

def cubes_root() -> Path:
    return Path(os.getenv("DISSMODEL_CUBES_ROOT", DEFAULT_CUBES_ROOT))


def cube_id(pipeline_text: str, sources_text: str | None = None) -> str:
    """SHA-256 of the pipeline file and the sources file: the same files, the same cube."""
    h = hashlib.sha256()
    h.update(pipeline_text.encode("utf-8"))
    h.update(b"\0")
    h.update((sources_text or "").encode("utf-8"))
    return h.hexdigest()


def cube_dir(cid: str) -> Path:
    if len(cid) != 64 or any(c not in "0123456789abcdef" for c in cid):
        raise ValueError(f"invalid cube id: {cid!r}")
    return cubes_root() / cid


def is_cube_uri(uri: str | None) -> bool:
    return bool(uri) and str(uri).startswith(CUBE_SCHEME)


def parse_cube_uri(uri: str) -> tuple[str, list[str] | None]:
    """``cube://<id>?vars=a,b`` -> (id, ["a", "b"]); vars is None for every variable."""
    if not is_cube_uri(uri):
        raise ValueError(f"not a cube URI: {uri!r}")
    parsed = urlparse(uri)
    cid = parsed.netloc or parsed.path.strip("/")
    cube_dir(cid)   # validates the id
    raw = parse_qs(parsed.query).get("vars")
    names = [v for part in raw for v in part.split(",") if v] if raw else None
    return cid, names or None


def read_manifest(cid: str) -> dict:
    return json.loads((cube_dir(cid) / MANIFEST).read_text(encoding="utf-8"))


# ── Safety of pipeline files ──────────────────────────────────────────────────

def file_roots() -> list[Path]:
    raw = os.getenv("DISSMODEL_CUBE_FILE_ROOTS", DEFAULT_FILE_ROOTS)
    return [Path(p).resolve() for p in raw.split(",") if p.strip()]


def _cache_root() -> Path:
    from disscube.pipeline.runner import _raw_cache_dir

    return Path(_raw_cache_dir()).resolve()


def _inside(path: Path, roots: list[Path]) -> bool:
    real = path.resolve()
    return any(real == r or r in real.parents for r in roots)


def check_pipeline(text: str, *, need_cache: bool = True) -> None:
    """
    Refuse a pipeline file that would read the server's files or download
    unchecked content.

    - ``type = "file"`` with ``url``: downloaded into DisSCube's cache; it
      must declare ``sha256`` (DisSCube checks the download against it) and
      its ``path`` must stay inside the cache.
    - ``type = "file"`` without ``url``: reads a file of the server; the
      path must be absolute and under ``DISSMODEL_CUBE_FILE_ROOTS``.

    Other source types (BDC, MapBiomas, PRODES, OSM, DEM...) go to the
    services DisSCube itself knows.
    """
    spec = tomllib.loads(text)
    roots = file_roots()
    for source in spec.get("source", []):
        if source.get("type") != "file":
            continue
        sid = source.get("id")
        raw = str(source.get("path", ""))
        if raw.startswith("zip://"):
            raw = raw[len("zip://"):].split("!")[0]
        if source.get("url"):
            if not source.get("sha256"):
                raise ValueError(f"source '{sid}': a downloaded file must declare its sha256")
            if not need_cache:
                continue
            cache = _cache_root()
            path = Path(raw)
            if path.is_absolute() or not _inside(cache / path, [cache]):
                raise ValueError(f"source '{sid}': a downloaded file's path must stay inside the DisSCube cache")
            continue
        if "://" in raw:
            raise ValueError(f"source '{sid}': remote paths need 'url' and 'sha256'")
        path = Path(raw)
        if not path.is_absolute():
            raise ValueError(
                f"source '{sid}': file paths must be absolute on the platform "
                f"(under {', '.join(map(str, roots))})"
            )
        if not _inside(path, roots):
            raise ValueError(f"source '{sid}': {path} is outside {', '.join(map(str, roots))}")


# ── Building ──────────────────────────────────────────────────────────────────

def _cli(*args: str) -> None:
    from disscube.cli import main

    code = main(list(args))
    if code:
        raise RuntimeError(f"disscube {args[0]} failed with exit code {code}")


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def values_sha256(path: Path) -> str:
    """
    SHA-256 of the cube's content: grid and, band by band in order of name,
    the name and the pixel values. The file's own checksum changes at every
    export (DisSCube writes the time in the GeoTIFF, and the order of the
    bands may change), so two builds of the same cube differ by file but
    not by content.
    """
    import numpy as np
    import rasterio

    h = hashlib.sha256()
    with rasterio.open(path) as ds:
        h.update(json.dumps([str(ds.crs), list(ds.transform)[:6], ds.width, ds.height]).encode())
        names = [d or f"band_{i}" for i, d in enumerate(ds.descriptions, start=1)]
        for name, i in sorted(zip(names, range(1, ds.count + 1))):
            band = ds.read(i)
            if band.dtype.kind == "f":
                # One NaN and one zero: NaN payloads and -0.0 may vary between builds.
                band = np.where(np.isnan(band), np.nan, band) + 0.0
            h.update(name.encode() + b"\0" + str(band.dtype).encode())
            h.update(band.tobytes())
    return h.hexdigest()


def to_cog(path: Path) -> None:
    """Rewrite the GeoTIFF as a Cloud Optimized GeoTIFF (same values, names and tags)."""
    import rasterio.shutil

    tmp = path.with_suffix(".cog.tif")
    rasterio.shutil.copy(path, tmp, driver="COG", COMPRESS="DEFLATE")
    tmp.replace(path)


def describe(path: Path) -> dict:
    """Grid, bands and WGS84 bounds of the cube, for the record and the STAC item."""
    import rasterio
    from rasterio.warp import transform_bounds

    with rasterio.open(path) as ds:
        bands = []
        for i in range(1, ds.count + 1):
            tags = ds.tags(i)
            bands.append({
                "name":      ds.descriptions[i - 1] or f"band_{i}",
                "data_type": ds.dtypes[i - 1],
                "nodata":    None if ds.nodata is None else str(ds.nodata),
                "source":    tags.get("SOURCE_ID"),
                "content_hash": tags.get("CONTENT_HASH"),
            })
        crs = ds.crs
        grid = {
            "crs":       str(crs),
            "epsg":      crs.to_epsg() if crs else None,
            "wkt2":      crs.to_wkt() if crs else None,
            "width":     ds.width,
            "height":    ds.height,
            "transform": list(ds.transform)[:6],
            "bounds":    list(ds.bounds),
        }
        bbox = list(transform_bounds(crs, "EPSG:4326", *ds.bounds, densify_pts=21)) if crs else None
        return {"grid": grid, "bands": bands, "bbox_wgs84": bbox, "tags": ds.tags()}


def run_pipeline(pipeline_text: str, sources_text: str | None, workdir: Path) -> tuple[Path, Path]:
    """
    ``disscube fetch``/``run`` on the sources file (if any), then
    ``fetch``/``run``/``export`` on the pipeline file, in ``workdir``.
    Returns the exported GeoTIFF and run.json.
    """
    check_pipeline(pipeline_text)
    if sources_text:
        check_pipeline(sources_text)
    workdir.mkdir(parents=True, exist_ok=True)
    workspace = workdir / "workspace"
    pipeline = workdir / "pipeline.toml"
    pipeline.write_text(pipeline_text, encoding="utf-8")
    if sources_text:
        sources = workdir / "sources.toml"
        sources.write_text(sources_text, encoding="utf-8")
        _cli("fetch", str(sources))
        _cli("run", str(sources), "--workspace", str(workspace))
    _cli("fetch", str(pipeline))
    _cli("run", str(pipeline), "--workspace", str(workspace))
    output = workdir / CUBE_TIF
    _cli("export", str(pipeline), "--workspace", str(workspace), "--output", str(output))
    return output, workspace / "run.json"


def build_cube(cid: str, pipeline_text: str, sources_text: str | None) -> dict:
    """
    Build cube ``cid`` into ``DISSMODEL_CUBES_ROOT/<cid>/`` and return its
    manifest. Built in a temporary folder beside it and moved into place at
    the end, so a half-built cube is never read.
    """
    from importlib.metadata import version

    if cube_id(pipeline_text, sources_text) != cid:
        raise ValueError("the pipeline files do not match the cube id")
    target = cube_dir(cid)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = Path(tempfile.mkdtemp(prefix=f".{cid[:12]}-", dir=target.parent))
    try:
        output, run_json = run_pipeline(pipeline_text, sources_text, tmp)
        to_cog(output)
        info = describe(output)
        variables = [b["name"] for b in info["bands"]]
        manifest = {
            "id": cid,
            "name": tomllib.loads(pipeline_text).get("name"),
            "cube_sha256": _sha256_file(output),
            "values_sha256": values_sha256(output),
            "pipeline_sha256": hashlib.sha256(pipeline_text.encode()).hexdigest(),
            "sources_sha256": hashlib.sha256(sources_text.encode()).hexdigest() if sources_text else None,
            "variables": variables,
            "grid": info["grid"],
            "bands": info["bands"],
            "bbox_wgs84": info["bbox_wgs84"],
            "tags": info["tags"],
            "disscube": version("disscube"),
            "built_at": datetime.now(UTC).isoformat(),
            "run": json.loads(run_json.read_text(encoding="utf-8")) if run_json.exists() else None,
        }
        (tmp / MANIFEST).write_text(json.dumps(manifest, indent=2, default=str), encoding="utf-8")
        if target.exists():
            shutil.rmtree(target)
        tmp.rename(target)
        return manifest
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise


def delete_cube(cid: str) -> bool:
    target = cube_dir(cid)
    if not target.exists():
        return False
    shutil.rmtree(target)
    return True


# ── Reading by reference ──────────────────────────────────────────────────────

def resolve_cube_input(uri: str, workdir: str) -> tuple[str, dict]:
    """
    Local GeoTIFF for ``cube://<id>[?vars=...]`` and what the record should
    say about it: the cube id, the checksum of cube.tif and the variables
    used. With ``vars`` the bands are copied, in that order, to a GeoTIFF in
    ``workdir``; without, cube.tif itself is read (read-only volume).
    """
    import rasterio

    cid, names = parse_cube_uri(uri)
    folder = cube_dir(cid)
    tif = folder / CUBE_TIF
    if not tif.exists():
        raise FileNotFoundError(f"cube {cid[:12]} is not built on this server")
    manifest = read_manifest(cid)
    info = {"id": cid, "cube_sha256": manifest["cube_sha256"], "values_sha256": manifest.get("values_sha256"),
            "variables": names or manifest["variables"],
            "disscube": manifest.get("disscube"), "name": manifest.get("name")}
    if not names:
        return str(tif), info

    with rasterio.open(tif) as src:
        index = {d: i for i, d in enumerate(src.descriptions, start=1) if d}
        missing = [n for n in names if n not in index]
        if missing:
            raise ValueError(f"cube {cid[:12]} has no variables {missing}; it has {sorted(index)}")
        profile = src.profile.copy()
        profile.update(count=len(names))
        out = Path(workdir) / f"cube_{cid[:12]}.tif"
        with rasterio.open(out, "w", **profile) as dst:
            dst.update_tags(**src.tags())
            for j, name in enumerate(names, start=1):
                i = index[name]
                dst.write(src.read(i), j)
                dst.set_band_description(j, name)
                dst.update_tags(j, **src.tags(i))
    return str(out), info
