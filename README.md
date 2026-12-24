# DisSModel Platform

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.11](https://img.shields.io/badge/Python-3.11-green.svg)](https://www.python.org/)

A small server for running [DisSModel](https://github.com/DisSModel/dissmodel) executors as queued jobs. You submit a job to a REST API, a worker runs it, and every run leaves an `ExperimentRecord`: the model spec, the input checksum, the package versions, the output and its checksum. A run can be repeated from its record, and the worker reports whether the new output is identical to the original.

> **Status: optional and experimental (MVP).** Reproducing DisSModel, DisSCube and DisSLUCC results does not depend on this platform: the packages run on their own from the command line, with pinned versions and the records they write. The platform is a convenience for running jobs on a shared server. It has not been hardened for exposure to the internet; see [Security](docs/security.md).

## What it runs

Any class that implements DisSModel's `ModelExecutor` and is installed in the worker. The worker image ships with:

| Package | Version | Executors |
|---|---|---|
| `dissmodel` | 0.7.0 | core (`ModelExecutor`, `ExperimentRecord`) |
| `disslucc` | 0.6.0 | `lucc_continuous`, `lucc_discrete`, `lucc_continuous_saturation` |
| `disscube` | 0.6.1 | `disscube_pipeline` (bundled with the platform: builds a cell space from a pipeline file) |

Other executors are installed from the `package` field of a model spec (see [Model registry](docs/registry.md)).

## Cubes

The platform can also build a [DisSCube](https://github.com/DisSModel/disscube) cube itself and keep it, so a model no longer needs a finished GeoTIFF made elsewhere:

- `POST /cubes` with a pipeline file builds the cube in the `cube-worker` service, on its own queue. The same files always give the same cube id, and the cube is built only once.
- A model job reads it by reference, `input_dataset = "cube://<id>"`, and its record names the cube and the cube's checksums.
- `GET /stac` is a read-only STAC 1.1 catalog of the ready cubes (collection `cubes`), with named bands, the GeoTIFF as a COG and each source with its SHA-256.

## Official cubes, steps and pipelines

Each institution runs its own server, which follows its own fork of [dissmodel-configs](https://github.com/DisSModel/dissmodel-configs) (`CONFIGS_REPO` in `.env`). A merged pull request there is what puts a model, a cube, a step or a pipeline on the server:

- **Official cubes** (`cubes/<name>/`): DisSCube recipes the server builds by itself, checked against the `values_sha256` they declare. Jobs read them as `cube://<name>`.
- **Registered steps** (`steps/<name>/`): scripts that prepare files between the cube and the model, pinned by SHA-256 at a commit of the repository they come from. The server runs only these, never code sent by a client.
- **Pipelines** (`POST /pipelines`): cube, steps and model in one request, followed stage by stage; the model's record carries the whole chain.
- **Roles**: keys of `API_ADMIN_KEYS` build and delete cubes by hand; the others read and run.

[Official cubes, steps and pipelines](docs/pipelines.md) explains it; the registered pipeline `open_lucc_br_10km` runs the Open LUCC model at 10.56 km in one request.

[Cubes](docs/cubes.md) explains each step. [Open LUCC](docs/open-lucc.md) and its [10.56 km report](docs/reports/open-lucc-10km-cubes-2026-12.md) run the Open LUCC model from cube to map with the article's checksums (`examples/open_lucc_with_cube.py`).

## Quick start

Requires Docker with Compose v2 and about 4 GB of free memory for the build.

```bash
git clone https://github.com/DisSModel/dissmodel-platform.git
cd dissmodel-platform
deploy/setup.sh             # creates .env with random secrets and builds
docker compose up -d
```

| Service | Address |
|---|---|
| API (OpenAPI docs) | http://localhost:8000/docs |
| JupyterLab | http://localhost:8888 (token: `JUPYTER_TOKEN` in `.env`) |
| MinIO console | http://localhost:19001 |

First job: LuccME Lab 1 with DisSLUCC, a few seconds of computing.

```bash
base=https://raw.githubusercontent.com/DisSModel/disslucc/main/data/input
curl -sLo data/inputs/csAC.zip "$base/csAC.zip"
curl -sLo data/inputs/examples_demand_lab1.csv "$base/examples_demand_lab1.csv"

DISSMODEL_API_KEY=<one of your API_KEYS> python3 examples/submit_lab1.py
```

The script submits the job, waits for it, asks for a reproduction and prints whether the two outputs are identical. [Getting started](docs/getting-started.md) explains each step.

## Documentation

- [Getting started](docs/getting-started.md): install, first job, where the results go
- [Architecture](docs/architecture.md): services and the path of a job
- [ExperimentRecord](docs/experiment-record.md): what is recorded; reproducing and citing a run
- [Model registry](docs/registry.md): model specs in TOML and how parameters are merged
- [Executors](docs/executors.md): writing and testing a `ModelExecutor`
- [Cubes](docs/cubes.md): building DisSCube cubes on the platform, `cube://` inputs and the STAC catalog
- [Official cubes, steps and pipelines](docs/pipelines.md): recipes and steps of the registry, `POST /pipelines`
- [Open LUCC](docs/open-lucc.md): the Open LUCC model on the platform
- [Input and output data](docs/data.md)
- [API reference](docs/api-reference.md)
- [Security](docs/security.md)
- [Deployment](docs/deployment.md): server setup, backups, troubleshooting

The same pages build as a site with MkDocs (`pip install mkdocs-material && mkdocs serve`).

## Development

```bash
pip install -r services/worker/requirements.txt -r services/api/requirements.txt -r requirements-test.txt
PYTHONPATH=services pytest services/worker/tests services/api/tests
```

The tests need neither Docker, Redis nor MinIO. Contribution workflow: [CONTRIBUTING.md](CONTRIBUTING.md); changes: [CHANGELOG.md](CHANGELOG.md).

## Team

- **Sérgio Souza Costa** (UFMA, LambdaGeo) — maintainer
- **Hissa Barbara Oliveira** — PIBIT 2026, Plano 3: Prototipagem de Plataforma Cloud-Native para Simulação Espacial Distribuída com DisSModel

## License

MIT — see [LICENSE](LICENSE).
