# Cubes

A cube is what a [DisSCube](https://github.com/DisSModel/disscube) pipeline file builds: variables derived on a grid from declared sources (land use, roads, protected areas...). The platform builds each cube once, keeps it, and any model job reads it by reference:

```toml
input_dataset = "cube://<id>"                       # every variable
input_dataset = "cube://<id>?vars=forest,roads"     # some bands, in this order
```

Before, the platform only received the finished GeoTIFF: the cube was built on someone's computer and its provenance stopped at the file. Now the record of a model run names the cube, and the cube names its pipeline files, the DisSCube version and DisSCube's `run.json`.

## Building a cube

Official cubes, the recipes reviewed in the registry, are built by themselves; see [Official cubes, steps and pipelines](pipelines.md). Building any other cube is for admin keys (`API_ADMIN_KEYS`):

```json
POST /cubes
{"pipeline_toml": "<text of the pipeline file>",
 "sources_toml":  "<text of a file that only catalogs sources (optional)>"}
```

The answer has the cube's `id` (SHA-256 of the two files), its `status` and its `uri`. The same files always give the same id: a second `POST` with them returns the cube already built (or being built) and nothing runs again. `GET /cubes/{id}` shows the state; when it is `ready`, it also lists the `variables` (band names), the grid, `cube_sha256`, the checksum of the cube's GeoTIFF, and `values_sha256`, the checksum of its content (band names, grid and pixel values). Two builds of the same cube give different files, because DisSCube writes the export time in the GeoTIFF, but the same `values_sha256`.

**`values_sha256` is exact, and so depends on the libraries.** It hashes the float values bit for bit. Other versions of numpy, scipy, GDAL, PROJ or GEOS (the last three come inside the wheels of rasterio, pyogrio, pyproj and shapely) change the last bits of distances and areas, about 1e-8 of the value, and give another `values_sha256` for the same science. The worker image is therefore fixed: Python by digest, every package by version (`services/worker/requirements.lock`). The `values_sha256` of an official cube must come from that image, and changing `requirements.lock` means building the official cubes again and updating their `values_sha256` in the registry. Each manifest keeps the versions it was built with (`environment`). `python -m worker.cube_compare cube.tif [other.tif]` lists a cube band by band (SHA-256, NaN cells, minimum, mean, maximum) or compares two builds: other NaN cells, or differences far above 1e-8, are a real change of content.

The **cube worker** (`python -m worker.cube_worker`, the `cube-worker` service) builds it: `disscube fetch` and `run` on the sources file, then `fetch`, `run` and `export` on the pipeline file, as on the command line. It has its own queue (`queue:cubes`), so a long download never holds up model jobs. The cube goes to `DISSMODEL_CUBES_ROOT/<id>/` (the `cubes-data` volume):

| File | Content |
|---|---|
| `cube.tif` | every derived variable, one named band each, as a Cloud Optimized GeoTIFF (COG) |
| `export.tif` | the file `disscube export` wrote, unchanged; registered pipeline steps read it (see [Official cubes, steps and pipelines](pipelines.md#why-steps-read-exporttif)) |
| `workspace/` | DisSCube's catalog and store, and `run.json` |
| `manifest.json` | id, checksums, variables, grid, DisSCube version, `run.json` |

`cube.tif` and `manifest.json` are also copied to `s3://dissmodel-outputs/cubes/<id>/` (the cube's `s3_uri`), so `GET /download` gives a link to them (`DISSMODEL_CUBES_PUBLISH=0` turns the copy off).

It is built in a temporary folder and moved into place at the end, so a model job never reads half a cube. A failed build keeps `status = "failed"` and the `error`; `POST /cubes?rebuild=true` with the same files tries again.

**A build that nobody finishes.** A cube worker keeps a heartbeat in Redis (`cube-worker:alive:<id>`, 60 s, refreshed every 15 s, also during a long build). Its id is the container's host name, so `docker compose up --build` gives the new container another id. At start and every minute, a cube worker takes back what workers without a heartbeat left: the items of their processing lists go back to the queue, and a cube they left `building` goes back to `pending`, with the half-built folder removed and a note in `error`. `GET /cubes/{id}` shows `"stale": true` for such a cube until then. The sources already downloaded stay in DisSCube's cache, so the new build downloads only what was missing.

## Reading a cube in a model job

`input_dataset = "cube://<id>"`, or `"cube://<name>"` for an official cube, in `/submit_job` or `/submit_job_inline`; `?values_sha256=<hex>` makes the API refuse a cube whose content is another (an official cube brings the value of its recipe). The API refuses the job (409) until the cube is `ready`, and (400) if `vars` names a variable the cube does not have. The model worker reads `cube.tif` from the volume (mounted read-only), or copies the requested bands in order. Band names reach the executor as for any GeoTIFF, so `band_map` renames them for the model (see Variable mapping in [Executors](executors.md)).

The record keeps `source.uri = "cube://<id>?vars=..."`, `source.type = "cube"`, `source.checksum` = the cube's `cube_sha256`, and `metrics["cube"]` with the id, variables, `values_sha256`, DisSCube version and name. `POST /experiments/{id}/reproduce` reads the same cube again.

## Which sources a pipeline may use

A pipeline sent to the API runs on the server, so:

- `type = "file"` with `url`: downloaded into DisSCube's cache; it must declare `sha256` (DisSCube checks the download against it), and its `path` must stay inside the cache.
- `type = "file"` without `url`: a file of the server, with an absolute path under `DISSMODEL_CUBE_FILE_ROOTS` (default `/data/inputs`).
- Other source types (BDC, MapBiomas, PRODES, OSM, DEM...) go to the services DisSCube itself knows.

## STAC

The ready cubes are also a read-only [STAC](https://stacspec.org) catalog (STAC 1.1.0), with the same API key:

| Path | STAC object |
|---|---|
| `GET /stac` | Catalog |
| `GET /stac/collections/cubes` | Collection: every ready cube, with the bounding box of all of them |
| `GET /stac/collections/cubes/items` | FeatureCollection of the Items |
| `GET /stac/collections/cubes/items/{id}` | Item of one cube |

Each Item has:

- the cube's footprint in WGS84 (`bbox`, `geometry`), its grid in its own projection (`proj:code`, `proj:shape`, `proj:transform`, `proj:bbox`, projection extension);
- the asset `data`: `cube.tif`, with a link to MinIO valid for an hour from the request, its bands by name, data type and nodata (STAC 1.1 `bands`), its SHA-256 as `file:checksum` (file extension) and its `s3://` address as `alternate`;
- the asset `manifest`: `manifest.json`, with DisSCube's `run.json`;
- `processing:software` (the DisSCube version), `dissmodel:uri` (`cube://<id>`, for `input_dataset`) and `dissmodel:values_sha256`;
- a `derived_from` link to every source the pipeline files download, with its declared SHA-256, and a `describedby` link to `GET /cubes/{id}`, which has the pipeline files themselves.

`datetime` is when the cube was built: a DisSCube cube has no time of its own. A STAC client such as QGIS (Data Source Manager, STAC) or `pystac-client` opens `https://<server>/dissmodel/api/stac` with the header `X-API-Key`, lists the cubes and opens the GeoTIFF through its link. The Items validate against the STAC 1.1.0 Item schema.

## Removing a cube

`DELETE /cubes/{id}` queues the removal of the files and of the record (409 while it is pending or building, unless the worker building it is gone). The downloaded sources in DisSCube's cache (`_cache/` in the volume) stay. Records of model runs that read it keep its id and checksum; a reproduction then fails until the same files are sent again with `POST /cubes`, which builds it under the same id.

## The `disscube_pipeline` executor

The executor of the same name (see [Executors](executors.md)) still runs a pipeline as a one-off job and returns the GeoTIFF as its output. Use it to try a pipeline; use `POST /cubes` for a cube that model runs will read.

## Open LUCC

The 10.56 km cell space of [open-lucc-workflow](open-lucc.md) is the official cube `br_10km`: `pipeline/grid/sources.toml` and the file `scripts/render_pipeline.py --name br_10km` writes, copied unchanged into `cubes/br_10km/` of the registry. Its two other preparation steps, `complete_input.py` and `make_demand.py`, are registered steps, and the registered pipeline `open_lucc_br_10km` runs the whole chain on the server ([Official cubes, steps and pipelines](pipelines.md)).
