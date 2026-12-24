# services/worker/cubes.py
"""
Cubes as a resource of the platform.

A cube is what a DisSCube pipeline file builds: the variables derived on a
grid from declared sources. Until now the platform only received the
finished GeoTIFF; here a cube is built once on the server, kept, listed by
the API and read by any model job by reference::

    input_dataset = "cube://<cube_id>"                    # every variable
    input_dataset = "cube://<cube_id>?vars=forest,roads"  # a subset of bands
    input_dataset = "cube://<cube_id>?values_sha256=<hex>" # refused if the content differs

The API also takes the name of an official cube of the registry
(``cube://br_10km``, see ``worker.official_cubes``) and turns it into the
id before the job is queued, so a record always names an id.

The cube id is the SHA-256 of the pipeline file and of the optional sources
file, so the same files always name the same cube and are never built
twice. A built cube lives in ``DISSMODEL_CUBES_ROOT/<id>/`` (a volume
shared by the cube worker, read-write, and the model workers, read-only):

    workspace/      DisSCube's catalog.db, store/ and run.json
    cube.tif        every derived variable, as `disscube export` writes it,
                    saved as a Cloud Optimized GeoTIFF
    export.tif      the file `disscube export` wrote, unchanged: what a
                    client gets from the same recipe on its own computer,
                    and what registered pipeline steps read (their output
                    files depend on the input's layout, see export_input)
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

from worker.downloads import download_timeout, fetch_with_retries

CUBE_SCHEME = "cube://"
CUBE_QUEUE = "queue:cubes"
CUBE_KEY_PREFIX = "cube:"
CUBE_PROCESSING_PREFIX = "queue:processing:cubes:"
CUBE_WORKER_ALIVE_PREFIX = "cube-worker:alive:"
HEARTBEAT_TTL = 60  # seconds a cube worker's heartbeat key lives; refreshed every TTL/4
CUBE_TIF = "cube.tif"
EXPORT_TIF = "export.tif"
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


def worker_alive(redis_client, worker_id: str | None) -> bool:
    """True while the cube worker ``worker_id`` refreshes its heartbeat key."""
    return bool(worker_id) and bool(redis_client.exists(f"{CUBE_WORKER_ALIVE_PREFIX}{worker_id}"))


def is_stale(redis_client, state: dict) -> bool:
    """
    A cube left ``building`` by a cube worker that is no longer running:
    its container was recreated (``up --build``), killed or ran out of
    memory, so nobody will finish it. The cube worker puts such a cube
    back in the queue by itself; the API also lets an admin rebuild or
    delete it.
    """
    return state.get("status") == "building" and not worker_alive(redis_client, state.get("worker"))


def forget_dead_item(redis_client, state: dict, op: str = "build") -> None:
    """Remove ``op:<id>`` from the processing list of the dead worker of a stale cube."""
    if state.get("worker"):
        redis_client.lrem(f"{CUBE_PROCESSING_PREFIX}{state['worker']}", 0, f"{op}:{state['id']}")


def remove_partial_builds(cid: str) -> int:
    """Delete the temporary folders of builds of ``cid`` that never finished; return how many."""
    removed = 0
    root = cubes_root()
    if root.is_dir():
        for folder in root.glob(f".{cid[:12]}-*"):
            shutil.rmtree(folder, ignore_errors=True)
            removed += 1
    return removed


def is_cube_uri(uri: str | None) -> bool:
    return bool(uri) and str(uri).startswith(CUBE_SCHEME)


HEX64 = frozenset("0123456789abcdef")


def is_cube_id(ref: str) -> bool:
    return len(ref) == 64 and all(c in HEX64 for c in ref)


def parse_cube_ref(uri: str) -> tuple[str, list[str] | None, str | None]:
    """
    ``cube://<ref>?vars=a,b&values_sha256=<hex>`` -> (ref, ["a", "b"], hex).
    ``ref`` is an id or the name of an official cube; it is not checked here.
    """
    if not is_cube_uri(uri):
        raise ValueError(f"not a cube URI: {uri!r}")
    parsed = urlparse(uri)
    ref = parsed.netloc or parsed.path.strip("/")
    query = parse_qs(parsed.query)
    unknown = sorted(set(query) - {"vars", "values_sha256"})
    if unknown:
        raise ValueError(f"cube URI {uri!r}: unknown parameters {unknown} (vars, values_sha256)")
    raw = query.get("vars")
    names = [v for part in raw for v in part.split(",") if v] if raw else None
    given = query.get("values_sha256")
    expected = given[-1] if given else None
    if expected is not None and not is_cube_id(expected):
        raise ValueError(f"cube URI {uri!r}: values_sha256 must be 64 lowercase hex digits")
    return ref, names or None, expected


def parse_cube_uri(uri: str) -> tuple[str, list[str] | None]:
    """``cube://<id>?vars=a,b`` -> (id, ["a", "b"]); vars is None for every variable."""
    cid, names, _ = parse_cube_ref(uri)
    cube_dir(cid)   # validates the id
    return cid, names


def make_cube_uri(cid: str, names: list[str] | None = None, values_sha256: str | None = None) -> str:
    """The canonical URI: id, then vars, then values_sha256."""
    cube_dir(cid)
    query = []
    if names:
        query.append("vars=" + ",".join(names))
    if values_sha256:
        query.append(f"values_sha256={values_sha256}")
    return f"{CUBE_SCHEME}{cid}" + ("?" + "&".join(query) if query else "")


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

    Downloads wait longer than pooch's 30 s and are tried again after a
    network error (see ``worker.downloads``).
    """
    check_pipeline(pipeline_text)
    if sources_text:
        check_pipeline(sources_text)
    workdir.mkdir(parents=True, exist_ok=True)
    workspace = workdir / "workspace"
    pipeline = workdir / "pipeline.toml"
    pipeline.write_text(pipeline_text, encoding="utf-8")
    with download_timeout():
        if sources_text:
            sources = workdir / "sources.toml"
            sources.write_text(sources_text, encoding="utf-8")
            fetch_with_retries(lambda: _cli("fetch", str(sources)), "the sources file")
            _cli("run", str(sources), "--workspace", str(workspace))
        fetch_with_retries(lambda: _cli("fetch", str(pipeline)), "the pipeline file")
        _cli("run", str(pipeline), "--workspace", str(workspace))
    output = workdir / CUBE_TIF
    _cli("export", str(pipeline), "--workspace", str(workspace), "--output", str(output))
    return output, workspace / "run.json"


def build_environment() -> dict:
    """
    Versions that decide the last bits of a cube's values: Python and the
    numerical and geographic libraries, with the GDAL, PROJ and GEOS inside
    their wheels. Saved in the manifest, so two builds with different
    ``values_sha256`` can be told apart by their environment.
    """
    import platform
    from importlib.metadata import PackageNotFoundError, version

    env: dict = {"python": platform.python_version()}
    for name in ("numpy", "scipy", "pandas", "xarray", "rioxarray", "zarr", "rasterio",
                 "pyogrio", "pyproj", "shapely", "geopandas"):
        try:
            env[name] = version(name)
        except PackageNotFoundError:
            env[name] = None
    try:
        import pyproj
        import rasterio
        import shapely

        env["gdal"] = rasterio.__gdal_version__
        env["proj"] = pyproj.proj_version_str
        env["geos"] = shapely.geos_version_string
    except ImportError:
        pass
    return env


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
        shutil.copyfile(output, tmp / EXPORT_TIF)
        to_cog(output)
        info = describe(output)
        variables = [b["name"] for b in info["bands"]]
        manifest = {
            "id": cid,
            "name": tomllib.loads(pipeline_text).get("name"),
            "cube_sha256": _sha256_file(output),
            "export_sha256": _sha256_file(tmp / EXPORT_TIF),
            "values_sha256": values_sha256(output),
            "pipeline_sha256": hashlib.sha256(pipeline_text.encode()).hexdigest(),
            "sources_sha256": hashlib.sha256(sources_text.encode()).hexdigest() if sources_text else None,
            "variables": variables,
            "grid": info["grid"],
            "bands": info["bands"],
            "bbox_wgs84": info["bbox_wgs84"],
            "tags": info["tags"],
            "disscube": version("disscube"),
            "environment": build_environment(),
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


def export_input(cid: str, workdir: str) -> tuple[str, dict]:
    """
    The cube as a GeoTIFF in the layout ``disscube export`` writes (striped,
    DEFLATE), for a registered pipeline step.

    A step that copies its input's profile (as Open LUCC's complete_input.py
    does) writes a different file from a COG than from DisSCube's own
    export, with the same values. Reading ``export.tif`` keeps the step's
    output byte-for-byte the one a client gets locally from the same
    recipe. A cube built before export.tif was kept gets one rewritten from
    cube.tif with DisSCube's options (values, names and tags unchanged).
    """
    import rasterio

    folder = cube_dir(cid)
    manifest = read_manifest(cid)
    info = {"id": cid, "cube_sha256": manifest["cube_sha256"], "values_sha256": manifest.get("values_sha256"),
            "variables": manifest["variables"], "disscube": manifest.get("disscube"), "name": manifest.get("name")}
    export = folder / EXPORT_TIF
    if export.exists():
        info["export_sha256"] = manifest.get("export_sha256") or _sha256_file(export)
        info["layout"] = "export.tif"
        return str(export), info

    Path(workdir).mkdir(parents=True, exist_ok=True)
    out = Path(workdir) / f"export_{cid[:12]}.tif"
    with rasterio.open(folder / CUBE_TIF) as src:
        profile = {"driver": "GTiff", "height": src.height, "width": src.width, "count": src.count,
                   "dtype": src.dtypes[0], "crs": src.crs, "transform": src.transform, "nodata": src.nodata,
                   "compress": "deflate"}
        with rasterio.open(out, "w", **profile) as dst:
            dst.update_tags(**src.tags())
            for i in range(1, src.count + 1):
                dst.write(src.read(i), i)
                dst.set_band_description(i, src.descriptions[i - 1])
                dst.update_tags(i, **src.tags(i))
    info["export_sha256"] = _sha256_file(out)
    info["layout"] = "rewritten from cube.tif"
    return str(out), info


def delete_cube(cid: str) -> bool:
    """
    Delete a cube's folder, and what interrupted builds left beside it.
    The downloaded sources (DisSCube's cache, ``_cache/``) stay.
    """
    target = cube_dir(cid)
    remove_partial_builds(cid)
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
    _, _, expected = parse_cube_ref(uri)
    folder = cube_dir(cid)
    tif = folder / CUBE_TIF
    if not tif.exists():
        raise FileNotFoundError(f"cube {cid[:12]} is not built on this server")
    manifest = read_manifest(cid)
    if expected and manifest.get("values_sha256") != expected:
        raise ValueError(
            f"cube {cid[:12]}: its content (values_sha256 {str(manifest.get('values_sha256'))[:12]}) "
            f"is not the one the job expects ({expected[:12]})"
        )
    info = {"id": cid, "cube_sha256": manifest["cube_sha256"], "values_sha256": manifest.get("values_sha256"),
            "variables": names or manifest["variables"],
            "disscube": manifest.get("disscube"), "name": manifest.get("name")}
    if expected:
        info["values_sha256_expected"] = expected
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
