# Official cubes, steps and pipelines

An experiment has three parts, the same for every model:

| Part | What it is | Where it is reviewed |
|---|---|---|
| Data | an **official cube**: a DisSCube recipe, built once per server | `cubes/<name>/` of the registry |
| Preparation | **registered steps**: scripts that turn files into files between the cube and the model (taking incomplete cells out of the mask, writing the demand table...) | `steps/<name>/` |
| Model | a model spec (executor and parameters) | `models/<name>.toml`, or beside a registered pipeline |

A **pipeline** chains them: cube → steps → model. The platform joins the parts and runs them; it holds no code of any model or step. Everything it runs comes from the registry, the git repository the server follows (see [Model registry](registry.md)), where each part enters by a reviewed pull request.

A model stays reproducible through the recipes, not through the server. Without a server, a client builds the cube from the same recipe (`disscube fetch`, `run`, `export`), runs the same steps (`examples/run_pipeline_locally.py`) and gets the same files, checked by their SHA-256.

## Official cubes

```
cubes/br_10km/
    cube.toml       [cube]: name, title, description, variables, values_sha256, [cube.origin]
    pipeline.toml   the DisSCube pipeline file
    sources.toml    the file that only catalogs sources (optional)
```

The cube's id is the SHA-256 of `pipeline.toml` and `sources.toml`, as for any cube (see [Cubes](cubes.md)), so the same recipe is the same cube on every server. `values_sha256` in `cube.toml` is the content the recipe must give: the checksum of the grid, the band names and the pixel values.

- **Built by themselves.** When the registry has a recipe this server has not built, the cube worker queues it (it looks every `DISSMODEL_OFFICIAL_SYNC_INTERVAL` seconds, 300 by default; `DISSMODEL_OFFICIAL_AUTOBUILD=0` turns it off). `POST /admin/sync` also queues them at once. The merge in the registry is the authorization.
- **Checked.** A build whose `values_sha256` differs from the one in `cube.toml` ends `failed`, with both values in `error`; it is kept on the volume to look at, and never served to a job.
- **Read by name.** A job or pipeline names the cube `cube://br_10km`. The API turns the name into `cube://<id>?values_sha256=<value of cube.toml>` before queuing, so the record names an id and the content it expected, never a name that may later point to another recipe. The job is refused (409) while the cube is not built, and if the cube built here has other content.
- **Listed.** `GET /cubes/official` lists the recipes with their state here (`not built`, `pending`, `building`, `ready`, `failed`) and `values_match`. In the STAC catalog, an official cube's Item is titled by its name and has `dissmodel:official` and `dissmodel:uri = cube://<name>`; official cubes come first.

A client may declare the content it expects in any cube URI: `cube://<id or name>?values_sha256=<hex>`. A published model does this: its record cites the recipe (with a DOI, when the registry is deposited) and the `values_sha256`. If the server goes away or the model moves to another institution, the recipe still builds the same cube and the checksum shows it.

**Roles.** Building, rebuilding and deleting cubes by hand (`POST /cubes`, `POST /cubes/official/<name>`, `DELETE /cubes/<id>`) and `POST /admin/sync` need a key of `API_ADMIN_KEYS`. Keys of `API_KEYS` read cubes, run jobs and pipelines. `GET /whoami` says which role a key has.

## Registered steps

```toml
# steps/olucc_complete_input/step.toml
[step]
name    = "olucc_complete_input"
title   = "Open LUCC: keep only complete cells in the mask"
entry   = "scripts/complete_input.py"
args    = ["{in:raw}", "{out:input}"]       # {in:<name>} and {out:<name>} become paths
requires = ["numpy", "rasterio"]          # modules that must import in the worker image
timeout_minutes = 30

[step.inputs]
raw = "GeoTIFF with the 15 bands of cube br_10km"

[step.outputs]
input  = "input.tif"
report = "input.report.json"

[[step.file]]
path   = "scripts/complete_input.py"
url    = "https://raw.githubusercontent.com/LambdaGeo/open-lucc-workflow/28c757ba.../scripts/complete_input.py"
sha256 = "e8ca300c..."

[[step.file]]
path   = "scripts/_common.py"
url    = "https://raw.githubusercontent.com/LambdaGeo/open-lucc-workflow/28c757ba.../scripts/_common.py"
sha256 = "786d1c7f..."

[step.origin]
repository = "https://github.com/LambdaGeo/open-lucc-workflow"
tag        = "v1.2.0"
commit     = "28c757ba12ddf59c7d139c9e54b03263636301cf"
```

A step stays where it was written: the registry pins each of its files by SHA-256 at a commit, and the worker downloads them (once, into `DISSMODEL_STEPS_CACHE`) and refuses one that does not match. A file without `url` is kept in the step's folder of the registry, with its `sha256` too.

The pipeline worker runs a step in its own folder: the files at their paths under `code/`, the outputs under `out/`, as `python -E -s <entry> <args>`, with the folder as current directory and home and only the environment Python, GDAL and PROJ need. The step must write every declared output; it is stopped after `timeout_minutes`. Steps run with the packages of the worker image; `requires` is checked before the step starts.

The platform only runs steps of the registry. A pipeline sent by a client can name steps, never send one.

## Pipelines

```toml
# pipelines/open_lucc_br_10km/pipeline.toml
[pipeline]
name  = "open_lucc_br_10km"
title = "Open LUCC verification model, Brazil at 10.56 km"

[input]
cube = "br_10km"                # official name, or a cube id; values_sha256 optional

[[step]]
id  = "complete"
use = "olucc_complete_input"
[step.inputs]
raw = "cube"                    # "cube" or "<step id>.<output>"

[[step]]
id  = "demand"
use = "olucc_make_demand"
[step.inputs]
input = "complete.input"

[model]
spec  = "model.toml"            # a spec beside the pipeline; or name = "<models/ name>"
input = "complete.input"        # what becomes input_dataset

[model.parameters]
cell_area      = 111.5136
n_steps        = 15
max_difference = 1000.0

[model.files]                   # parameters that take a file of the chain
demand_csv = "demand.demand"

[expected]                      # optional checks, reported per stage
"complete.input" = "6cf3e522..."
"demand.demand"  = "cc1ecdcc..."
model            = "f060cc08..."
```

`POST /pipelines` with `{"name": "open_lucc_br_10km"}` runs a registered pipeline; with `{"pipeline_toml": "..."}` it runs a file of the client's, which may name official cubes, registered steps and a registered model (`[model].name`), but no spec file. The API checks the whole chain before queuing: every step exists, every input points to the cube or to an earlier output, the model exists, the cube is built and its content is the expected one.

The **pipeline worker** (`python -m worker.pipeline_worker`, the `pipeline-worker` service) then:

1. reads the cube in the layout `disscube export` writes (`export.tif`; see below);
2. runs each step, copies every output to `s3://dissmodel-outputs/pipelines/<id>/<step>/<file>` with its SHA-256, and compares it with `[expected]`;
3. queues the model as an ordinary job, with `input_dataset` and the `[model.files]` parameters pointing to those copies.

The model worker runs that job as any other. Its record has `metrics["pipeline"]`: the pipeline id and file checksum, the registry commit, the cube (id, `values_sha256`, the checksum of the file the first step read) and, for each step, its `step.toml` checksum, its files and origin, and the checksums of its inputs and outputs. With `metrics["aux_inputs"]` (the demand table) and the model's own output checksum, the record holds the whole chain.

`GET /pipelines/{id}` shows it stage by stage: `cube`, each step (`pending`, `running`, `done`, `failed`, with outputs, checks, the last lines of its output and the time) and `model` (`queued`, `running` with the phase of the job: `validate`, `load`, `run`, `save`, then `completed`). `checks_ok` sums up the `[expected]` checks. `GET /pipelines/{id}/plan` gives the snapshot the run uses: a step or spec changed in the registry after the request does not change a pipeline in flight; a step whose `step.toml` changed meanwhile makes the pipeline fail rather than run other code. `DELETE /pipelines/{id}` cancels it (queued, between stages, or by cancelling its model job).

### Why steps read `export.tif`

A step may copy its input's profile, as Open LUCC's `complete_input.py` does. From the platform's Cloud Optimized GeoTIFF (`cube.tif`, tiled) it then writes another file than from DisSCube's own export (striped), with the same values. Since December 2026 the cube worker keeps the export as `export.tif` beside `cube.tif`, and steps read it; for a cube built earlier, the worker rewrites one from `cube.tif` with DisSCube's options. Either way the step's output is byte-for-byte the one a client gets on its computer from the same recipe: for Open LUCC, `6cf3e522…`, the input of the article.

## Running the steps locally

```
python examples/run_pipeline_locally.py <registry> open_lucc_br_10km <cube.tif> <work folder>
```

runs the steps of a registered pipeline with the same code as the worker (`worker.steps`, standard library only), on a cube exported locally with `disscube export` from the same recipe, and compares every output with `[expected]`. The model is then run with `dissmodel` as usual.

## Not here yet

- **Preparation inside the model library.** The Doc of 24 Dec 2026 also proposes moving `complete_input` into the DisSLUCC executor (`validate`/`load`) and the scenario (`make_demand`) into the library. Registered steps do the same job without changing any library; moving them later only changes the registry.
- **A step's own parameters.** A step runs with the arguments its `step.toml` declares; a pipeline cannot pass options (such as `--min-coverage`). A variant is a new registered step.
- **Progress inside the model's run.** The model stage shows the job's phase, not the year it is simulating: the executors do not report it yet.
- **Network isolation of steps.** A step runs in the pipeline worker's container; restrict that container's network if the registry may hold steps you do not fully trust.
- **A STAC Item for outputs.** Pipeline and model outputs are in MinIO with their checksums, not yet in the STAC catalog.
