# Open LUCC at 10.56 km, from cube to map (December 2026)

One run of the [Open LUCC workflow](https://github.com/LambdaGeo/open-lucc-workflow) (tag `v1.2.0`) at 10.56 km, from the sources to the land-use map, with the cell space built by the platform as a [cube](../cubes.md) and the model run by the platform. It was made with [`examples/open_lucc_with_cube.py`](https://github.com/DisSModel/dissmodel-platform/blob/main/examples/open_lucc_with_cube.py); the machine-readable summary of every step is [open-lucc-10km-cubes-2026-12.json](open-lucc-10km-cubes-2026-12.json).

**Result:** the input raster and the output map have the SHA-256 of the run reported for the article (`reported/v1.1.0/metrics_br_10km.json`), with newer packages (DisSModel 0.7.0, DisSLUCC 0.6.0, DisSCube 0.6.1 against 0.6.6, 0.5.0 and 0.6.0). 44 minutes in all, 41 of them in the model.

## Where it ran

A test stack on one Linux machine (4 cores, 15 GB): the API, one model worker and one cube worker of branch `feat/servico-cubos` (commit `cf6f7f8`) as processes, Redis 7, and an S3 server in place of MinIO. The cube worker started with an empty source cache, so every source was downloaded again from Zenodo and the ANA catalog. Date: 24/12/2026, 00:06 to 00:50 UTC.

## Steps

| # | Step | Where | Time | Result |
|---|---|---|---|---|
| 1 | `scripts/render_pipeline.py --name br_10km` | computer | 0 s | pipeline file `e0d8d9ec…`; sources file `pipeline/grid/sources.toml` `d0d89259…` |
| 2 | `POST /cubes` with both files, wait for `ready` | cube worker | 175 s | cube `a2d83dbb…`: 17 downloads (228 MB, each checked against its declared SHA-256), 15 variables on 520 × 450 cells, EPSG:10857 |
| 3 | `GET /download` of the cube's `s3_uri` | platform → computer | < 1 s | `raw_br_10km.tif`, same SHA-256 as the cube (`2c8e696c…`) |
| 4 | `scripts/complete_input.py` | computer | 1 s | `br_10km.tif` **`6cf3e522…` = reported**; 77,238 cells kept of 77,612 in the boundary (374 removed: 315 under half covered, 54 with no land use, 5 without data) |
| 5 | `scripts/make_demand.py` | computer | < 1 s | `demand_br_10km.csv` `cc1ecdcc…`, 15 years; the same file as `reported/container-github-amd64-full` |
| 6 | `POST /submit_job_inline` (model `lucc_continuous_saturation`, `verification_model.toml` without `package`; `n_steps` 15, `max_difference` 1000 km², cell area 111.5136 km²), wait | model worker | 2,476 s | experiment `58ace3e8…`; output **`f060cc08…` = reported**; peak memory 387 MB |
| 7 | compare with `reported/v1.1.0/metrics_br_10km.json` | computer | | input and output identical |

Iterations per year, the same as reported: 0, 484, 626, 733, 828, 891, 909, 930, 928, 932, 1050, 1072, 1106, 1144, 1193. Forest at the end: 3,616,338.7 km² (reported: the same).

## What the record keeps

- The cube: id (SHA-256 of the two files), `cube_sha256` of the GeoTIFF, `values_sha256` of its content, the DisSCube version and DisSCube's `run.json` (sources, downloads, derivations) in `manifest.json`, under `s3://dissmodel-outputs/cubes/<id>/`.
- The model run: the input raster and the demand table with their URIs and SHA-256 (`source.checksum`, `metrics.aux_inputs`), the parameters, the versions of every package, the output and its QGIS copy.

## Four builds of the same cube

The cube was built four times: by the workflow on the command line (`make grid-10k`), by the platform on 23/12 (sources already in the cache), in this run (sources downloaded again), and once more after the cubes became Cloud Optimized GeoTIFFs (for the STAC catalog). The four GeoTIFFs have different file checksums, because DisSCube writes the export time in the file and the last one is a COG, and the same `values_sha256` (`e7025a9a…`): the same grid, band names and pixel values.

## What did not run on the platform

Steps 1, 4 and 5 are the workflow's own scripts and ran on the computer. Step 4 decides which coastal and border cells enter the model: read directly as `cube://<id>`, the raw cube keeps the incomplete cells, and the allocation does not converge in the first year (a test on 24/12: maximum error 5,370.7 km² for a limit of 1,000). For the whole run to stay on the platform, `complete_input.py` should become a DisSCube step (a derivation of the cube) and `make_demand.py` a scenario step of DisSLUCC.

## Full hashes

| File | SHA-256 |
|---|---|
| pipeline `br_10km.toml` | `e0d8d9ec1ccab6251f2f8e4cbfd1a51139fbb29c5448ccdad126b84ed163054b` |
| `pipeline/grid/sources.toml` | `d0d892596de4ed0d7e779ba101897c20efe6a7ef25245c88acb92d8224a6af2c` |
| cube id | `a2d83dbb89fc96040a372b62f47fe4afebd9bb43e05912aa2e094161e01f2c42` |
| cube GeoTIFF (this build) | `2c8e696c9b1863c1db7a26701a0fc76c082605f09e6c60b452ed99834e768f21` |
| cube content (`values_sha256`) | `e7025a9a7f585280a80a2c57b54f85382f449b2edd76e6d362c9bcde970a4356` |
| input `br_10km.tif` | `6cf3e5224c1849f31f069a535e659417817e73e9390dd8b7aca36bc424aa0ab0` |
| `demand_br_10km.csv` | `cc1ecdcc2c98231697d801ffcf46de9e7964e8600bca3a27424f1bc11e630cf5` |
| output map | `f060cc08686e5cb7c2f265205d8e2f629aee8f9f6a9b8a06073ead3e3a926224` |
