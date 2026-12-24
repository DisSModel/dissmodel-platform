# Running the Open LUCC model

[LambdaGeo/open-lucc-workflow](https://github.com/LambdaGeo/open-lucc-workflow) (tag `v1.2.0`) builds a land-use input raster for Brazil from open data with DisSCube and runs the DisSLUCC saturation executor on it. Both stages can run on the platform: the cell space as a cube (`POST /cubes`), and the model with `lucc_continuous_saturation`. Two steps of the workflow stay on your computer, because they are the workflow's own scripts: `scripts/complete_input.py` (fills the cells at the coast and borders) and `scripts/make_demand.py` (the demand table, derived from the input raster).


## On the server, in one request

The registry has the whole chain: the official cube `br_10km`, the registered steps `olucc_complete_input` and `olucc_make_demand` (the two scripts at tag `v1.2.0`, pinned by SHA-256) and the registered pipeline `open_lucc_br_10km`, with the verification model's spec and the checksums the workflow reports ([Official cubes, steps and pipelines](pipelines.md)).

```bash
curl -X POST -H "X-API-Key: $KEY" -H "Content-Type: application/json" \
     -d '{"name": "open_lucc_br_10km"}' http://localhost:8000/pipelines
curl -H "X-API-Key: $KEY" http://localhost:8000/pipelines/<id>          # stage by stage
```

On 24 Dec 2026 the pipeline, run with the platform's code in one process (Redis and MinIO replaced by in-memory and local stand-ins), gave the workflow's input (`6cf3e522…`), demand (`cc1ecdcc…`) and output (`f060cc08…`) from the official cube, with every `[expected]` check passing; the model took 2071 s. The rest of this page is the way that came before: the cube on the platform, the two steps on your computer.

## 1. The input raster

On the platform, as a [cube](cubes.md): DisSCube downloads and checks every source declared in `pipeline/grid/sources.toml`.

```json
POST /cubes
{"pipeline_toml": "<text of build/pipelines/br_10km.toml>",
 "sources_toml":  "<text of pipeline/grid/sources.toml>"}
```

`build/pipelines/br_10km.toml` comes from `scripts/render_pipeline.py --name br_10km`. When `GET /cubes/<id>` says `ready`, download the cube's GeoTIFF (`GET /download?uri=<s3_uri of the cube>`) and finish the input on your computer:

```bash
.venv/bin/python scripts/complete_input.py raw_br_10km.tif data/br_10km.tif
.venv/bin/python scripts/make_demand.py --input data/br_10km.tif --out demand_10km.csv
```

These two steps are the workflow's own scripts and do not run on the platform yet: `complete_input.py` is a cell-space step (it belongs in DisSCube), `make_demand.py` a scenario step. A model that reads the raw cube directly, with `input_dataset = "cube://<id>"`, would see the incomplete coastal and border cells inside the mask, so the reported run needs the finished raster.

Or build the raster with the workflow itself (`make grid-10k`).

## All steps in one command

[`examples/open_lucc_with_cube.py`](https://github.com/DisSModel/dissmodel-platform/blob/main/examples/open_lucc_with_cube.py) runs steps 1 and 2 in order: it renders the pipeline, asks the platform for the cube, downloads it, runs `complete_input.py` and `make_demand.py` with the workflow's interpreter, submits the model, waits and compares with the reported run. Every file, checksum and time goes to `run_summary.json`.

```bash
cd open-lucc-workflow && make env && cd -        # the workflow's .venv, for its scripts
DISSMODEL_API=<url> DISSMODEL_API_KEY=<key> \
    python examples/open_lucc_with_cube.py <open-lucc-workflow folder> <work folder>
```

The run of 24/12/2026 is in [Open LUCC from cube to map](reports/open-lucc-10km-cubes-2026-12.md): 44 minutes, input and output with the reported SHA-256.

## 2. The model

```bash
DISSMODEL_API=<url> DISSMODEL_API_KEY=<key> \
    python examples/submit_open_lucc.py <open-lucc-workflow folder> data/br_10km.tif demand_10km.csv
```

The script uploads the raster and the demand table, sends `model/verification_model.toml` inline without its `package` line, with the scenario's `n_steps` (15) and `max_difference` (1000 km²) and the raster's cell area, and prints the output SHA-256.

## What was checked (23/12/2026)

On a test stack (API and worker of this version as processes, Redis, an S3 server in place of MinIO; DisSModel 0.7.0, DisSLUCC 0.6.0, DisSCube 0.6.1), against the reported run of the workflow (`reported/v1.1.0`: DisSModel 0.6.6, DisSLUCC 0.5.0, DisSCube 0.6.0):

| Run | Result |
|---|---|
| Cell space at 10.56 km, `disscube_pipeline` (85 s) | the same values as `disscube` on the command line; after `complete_input.py` the input raster has the reported SHA-256 (`6cf3e522…`) |
| Model at 10.56 km, 77,238 cells (42 min) | output SHA-256 `f060cc08…`, the reported one; the same iterations per year (0, 484, … 1193) |
| Model on the synthetic raster of `make small` | output SHA-256 the same as `make small` writes |

The 5.28 km grid was not run.
