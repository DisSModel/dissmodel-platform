# services/api/stac.py
"""
The platform's cubes as a STAC catalog (STAC 1.1.0), read-only.

    /stac                                   Catalog
    /stac/collections/cubes                 Collection of the ready cubes
    /stac/collections/cubes/items           FeatureCollection
    /stac/collections/cubes/items/{id}      Item

Each Item is built from what the cube worker recorded (``cube:<id>`` in
Redis): grid and projection (proj extension), the bands with their names
(STAC 1.1 ``bands``), the GeoTIFF and the manifest as assets with their
SHA-256 (file extension), the DisSCube version (processing extension) and
a ``derived_from`` link to every downloaded source of the pipeline files,
with its declared SHA-256.

Asset links are presigned MinIO URLs, valid for an hour from the request,
so a STAC client (QGIS, pystac-client) can open the GeoTIFF directly.
"""
from __future__ import annotations

import tomllib
from collections.abc import Callable
from typing import Any

STAC_VERSION = "1.1.0"
CATALOG_ID = "dissmodel"
COLLECTION_ID = "cubes"
EXTENSIONS = [
    "https://stac-extensions.github.io/projection/v2.0.0/schema.json",
    "https://stac-extensions.github.io/file/v2.1.0/schema.json",
    "https://stac-extensions.github.io/processing/v1.1.0/schema.json",
]
WHOLE_WORLD = [-180.0, -90.0, 180.0, 90.0]

Signer = Callable[[str], str | None]     # s3://bucket/key -> https link (or None)


def _multihash(sha256_hex: str | None) -> str | None:
    """file:checksum is a multihash: 0x12 (sha2-256), 0x20 (32 bytes), then the digest."""
    return f"1220{sha256_hex}" if sha256_hex else None


def stac_ready(state: dict) -> bool:
    return state.get("status") == "ready" and bool(state.get("bbox_wgs84"))


def _links(base: str, *extra: dict) -> list[dict]:
    return [
        {"rel": "root", "href": f"{base}/stac", "type": "application/json", "title": "DisSModel platform"},
        *extra,
    ]


def catalog(base: str) -> dict:
    return {
        "type": "Catalog",
        "stac_version": STAC_VERSION,
        "id": CATALOG_ID,
        "title": "DisSModel platform",
        "description": "Cubes built by the platform with DisSCube, read by model runs as cube://<id>.",
        "links": _links(
            base,
            {"rel": "self", "href": f"{base}/stac", "type": "application/json"},
            {"rel": "child", "href": f"{base}/stac/collections/{COLLECTION_ID}", "type": "application/json",
             "title": "Cubes"},
        ),
    }


def collection(base: str, states: list[dict]) -> dict:
    boxes = [s["bbox_wgs84"] for s in states if stac_ready(s)]
    bbox = ([min(b[0] for b in boxes), min(b[1] for b in boxes), max(b[2] for b in boxes), max(b[3] for b in boxes)]
            if boxes else WHOLE_WORLD)
    built = sorted(s.get("built_at") or s.get("finished_at") or "" for s in states if stac_ready(s))
    interval = [[built[0], built[-1]]] if built else [[None, None]]
    href = f"{base}/stac/collections/{COLLECTION_ID}"
    return {
        "type": "Collection",
        "stac_version": STAC_VERSION,
        "id": COLLECTION_ID,
        "title": "Cubes",
        "description": (
            "Variables derived on a grid by a DisSCube pipeline. The id of a cube is the SHA-256 of "
            "its pipeline files. Items have no time of their own: datetime is when the cube was built."
        ),
        "license": "other",
        "extent": {"spatial": {"bbox": [bbox]}, "temporal": {"interval": interval}},
        "links": _links(
            base,
            {"rel": "self", "href": href, "type": "application/json"},
            {"rel": "parent", "href": f"{base}/stac", "type": "application/json"},
            {"rel": "items", "href": f"{href}/items", "type": "application/geo+json"},
        ),
    }


def _sources(state: dict) -> list[dict]:
    """Downloaded sources of the pipeline files, once per URL: the source ids that read it, url, sha256."""
    seen: dict[str, dict] = {}
    for text in (state.get("sources_toml"), state.get("pipeline_toml")):
        if not text:
            continue
        for src in tomllib.loads(text).get("source", []):
            url = src.get("url")
            if not url:
                continue
            entry = seen.setdefault(url, {"ids": [], "url": url, "sha256": src.get("sha256")})
            if src.get("id") not in entry["ids"]:
                entry["ids"].append(src.get("id"))
    return list(seen.values())


def item(base: str, state: dict, sign: Signer, official: str | None = None) -> dict:
    """
    ``official`` is the name of the registry recipe whose cube this is, if
    any: the Item is then titled by that name, ``dissmodel:uri`` is
    ``cube://<name>`` and ``dissmodel:official`` carries it.
    """
    cid = state["id"]
    grid = state.get("grid") or {}
    west, south, east, north = state["bbox_wgs84"]
    geometry = {"type": "Polygon", "coordinates": [[
        [west, south], [east, south], [east, north], [west, north], [west, south]]]}

    properties: dict[str, Any] = {
        "title": official or state.get("name") or cid[:12],
        "datetime": state.get("built_at") or state.get("finished_at"),
        "created": state.get("built_at") or state.get("finished_at"),
        "proj:code": f"EPSG:{grid['epsg']}" if grid.get("epsg") else None,
        "proj:shape": [grid.get("height"), grid.get("width")],
        "proj:transform": grid.get("transform"),
        "proj:bbox": grid.get("bounds"),
        "processing:software": {"disscube": state.get("disscube")},
        "processing:lineage": "Built with disscube fetch, run and export from the pipeline files of this cube.",
        "dissmodel:uri": f"cube://{official or cid}",
        "dissmodel:id": cid,
        "dissmodel:values_sha256": state.get("values_sha256"),
        "dissmodel:official": official,
        "keywords": ["official"] if official else None,
    }
    if not grid.get("epsg") and grid.get("wkt2"):
        properties["proj:wkt2"] = grid["wkt2"]
    properties = {k: v for k, v in properties.items() if v is not None}

    bands = [{k: v for k, v in {
        "name": b.get("name"),
        "data_type": b.get("data_type"),
        "nodata": b.get("nodata"),
        "dissmodel:source": b.get("source"),
    }.items() if v is not None} for b in state.get("bands") or []]

    folder = f"s3://dissmodel-outputs/cubes/{cid}"
    assets: dict[str, dict] = {}
    if state.get("s3_uri"):
        assets["data"] = {
            "href": sign(state["s3_uri"]) or state["s3_uri"],
            "type": "image/tiff; application=geotiff; profile=cloud-optimized",
            "title": "Every variable of the cube, one named band each",
            "roles": ["data"],
            "bands": bands,
            "file:checksum": _multihash(state.get("cube_sha256")),
            "alternate": {"s3": {"href": state["s3_uri"]}},
        }
        assets["manifest"] = {
            "href": sign(f"{folder}/manifest.json") or f"{folder}/manifest.json",
            "type": "application/json",
            "title": "Checksums, grid, bands, DisSCube version and run.json",
            "roles": ["metadata"],
        }

    href = f"{base}/stac/collections/{COLLECTION_ID}/items/{cid}"
    links = _links(
        base,
        {"rel": "self", "href": href, "type": "application/geo+json"},
        {"rel": "parent", "href": f"{base}/stac/collections/{COLLECTION_ID}", "type": "application/json"},
        {"rel": "collection", "href": f"{base}/stac/collections/{COLLECTION_ID}", "type": "application/json"},
        {"rel": "describedby", "href": f"{base}/cubes/{cid}", "type": "application/json",
         "title": "The cube in the platform's API, with its pipeline files"},
    )
    for src in _sources(state):
        link = {"rel": "derived_from", "href": src["url"], "title": ", ".join(map(str, src["ids"]))}
        if src.get("sha256"):
            link["file:checksum"] = _multihash(src["sha256"])
        links.append(link)

    return {
        "type": "Feature",
        "stac_version": STAC_VERSION,
        "stac_extensions": EXTENSIONS,
        "id": cid,
        "collection": COLLECTION_ID,
        "bbox": [west, south, east, north],
        "geometry": geometry,
        "properties": properties,
        "assets": assets,
        "links": links,
    }


def item_collection(base: str, states: list[dict], sign: Signer, official: dict[str, str] | None = None) -> dict:
    """Every ready cube; the official ones (``official``: id -> name) first, by name."""
    href = f"{base}/stac/collections/{COLLECTION_ID}/items"
    names = official or {}
    ready = sorted((s for s in states if stac_ready(s)),
                   key=lambda s: (s["id"] not in names, names.get(s["id"], ""), s.get("built_at") or ""))
    items = [item(base, s, sign, names.get(s["id"])) for s in ready]
    return {
        "type": "FeatureCollection",
        "features": items,
        "numberReturned": len(items),
        "links": _links(
            base,
            {"rel": "self", "href": href, "type": "application/geo+json"},
            {"rel": "collection", "href": f"{base}/stac/collections/{COLLECTION_ID}", "type": "application/json"},
        ),
    }
