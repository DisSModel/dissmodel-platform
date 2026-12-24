# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Downloads of cube sources

- **`Permission denied: '/data/steps/…'` in the first pipeline step.** The worker runs as `appuser` (uid 1000), and the image made `/data/cubes` but not `/data/steps`, so Docker created the `steps-cache` volume owned by root and the pipeline worker could not write a step's files. The image now makes `/data/steps` owned by `appuser` too, and a new volume takes that owner. A volume made before this keeps root: see Troubleshooting in docs/deployment.md.
- **Worker image fixed (official cubes refused on a server).** `br_10km` was built on the server and refused: `values_sha256` 4f110183…, expected e7025a9a…. The cube was right; the image was not the environment the registry's value came from. On `python:3.11-slim`, pip took older wheels (numpy 2.4.6, rasterio 1.4.4 with GDAL 3.10.3, pyproj 3.7.2 with PROJ 9.5.1, scipy 1.17.1), which change distances and areas by about 1e-8 of the value. The worker image is now `python:3.13-slim` by digest with every package fixed by `services/worker/requirements.lock` (the versions that give e7025a9a… and the article's SHA-256 for Open LUCC); CI tests the worker on 3.13 with the same file. Each cube manifest records its `environment` (Python, numpy, scipy, rasterio, GDAL, PROJ, GEOS, …), the refusal message says what to check, and `python -m worker.cube_compare` lists or compares cubes band by band.
- **A cube left `building`.** `up --build` recreated the cube worker during a build; the new container has another id (its host name), so nobody finished the cube, `rebuild=true` returned it unchanged and `DELETE` answered 409. Each cube worker now keeps a heartbeat key (`cube-worker:alive:<id>`, 60 s). At start and every minute it takes back what workers without a heartbeat left: their processing lists, and their `building` cubes (back to `pending`, half-built folder removed). `rebuild=true` and `DELETE /cubes/<id>` accept such a cube, `GET /cubes/<id>` shows `stale`, and a second queue item of a cube already built or being built is skipped. The downloaded sources stay.
- **`Read timed out. (read timeout=30)`** building `br_10km` (settlements, from Zenodo). The 30 s is pooch's default: DisSCube 0.6.1 calls `pooch.retrieve` with no timeout and no `retry_if_failed`. New `worker/downloads.py`, used by the cube worker and the `disscube_pipeline` executor, with no change to DisSCube: pooch waits `DISSMODEL_FETCH_TIMEOUT` seconds (300) while a cube is built, and `disscube fetch` runs again after a network error (timeout, reset, 429, 5xx), up to `DISSMODEL_FETCH_RETRIES` new tries (4), waiting `DISSMODEL_FETCH_RETRY_WAIT` seconds (30) and twice as long each time. A file with another SHA-256 is not tried again.

### Running on a server (fixes found deploying on 24 Dec 2026)

- **MinIO image.** `minio/minio` left Docker Hub and `quay.io/minio` asks for
  a login: both Compose files use `cgr.dev/chainguard/minio`, fixed by digest
  (MinIO `RELEASE.2026-12-21T00-09-29Z`). The development stack's MinIO
  healthcheck is gone (the image has no `mc` or curl).
- **MinIO volume owner.** The image runs as uid 65532; a volume made by root
  gave `Unable to write to the backend`. New one-shot `minio-init` service:
  gives `minio-data` to 65532 when it is not already its owner; `minio` waits
  for it (`service_completed_successfully`).
- **nginx after a restart.** The API, JupyterLab and MinIO locations resolve
  their container per request (`resolver 127.0.0.11`, 10 s), as the Streamlit
  ones did, so a restarted API no longer gives 502 until nginx restarts. The
  `/dissmodel/api` and `/dissmodel/minio` prefixes are cut from `$request_uri`
  by `map`, which keeps a presigned link's encoding byte for byte.
- **`POST /admin/sync`** failed with `Read-only file system`. The API now asks
  the `configs-sync` container to pull, through a new `configs-sync-state`
  volume (`DISSMODEL_CONFIGS_SYNC_DIR`), and reports git's output, repo,
  branch and time; it still never writes the checkout.
- **`configs-sync`** runs `services/configs-sync/sync.sh`: a mirror of
  `CONFIGS_REPO` at `CONFIGS_BRANCH` (fetch and checkout of the branch, the
  remote's address set at every pass). A new `CONFIGS_REPO` in `.env`, such as
  an institution's fork, now takes effect on restart; the old script kept
  pulling the first clone's origin.
- `configs_head()` reads a checkout owned by another user (`safe.directory`).

### Official cubes, registered steps and pipelines

- **Official cubes.** DisSCube recipes reviewed in the registry (`cubes/<name>/`
  of dissmodel-configs: `cube.toml`, `pipeline.toml`, `sources.toml`). The cube
  worker builds the ones this server does not have by itself
  (`DISSMODEL_OFFICIAL_AUTOBUILD`, every `DISSMODEL_OFFICIAL_SYNC_INTERVAL`
  seconds) and refuses a build whose `values_sha256` is not the declared one.
  `GET /cubes/official`, `GET`/`POST /cubes/official/{name}`.
- **Cubes by name and by content.** `cube://<name>` reads an official cube; the
  API turns it into `cube://<id>?values_sha256=<declared>` before queuing.
  Any cube URI may declare `values_sha256`; a cube with other content is
  refused (409), at submission and again in the worker. The record keeps
  `metrics["cube_request"]`.
- **Key roles.** `API_ADMIN_KEYS`: only these build, rebuild and delete cubes
  and call `/admin/sync` (which now also queues new official cubes).
  `GET /whoami`. **Breaking:** `POST /cubes`, `DELETE /cubes/{id}` and
  `/admin/sync` answer 403 to keys of `API_KEYS`; `deploy/setup.sh` fills
  `API_ADMIN_KEYS`.
- **Registered steps** (`steps/<name>/step.toml`, `services/worker/steps.py`):
  scripts pinned file by file by SHA-256 at a commit, fetched and checked by
  the worker, run as `python -E -s` in their own folder with a minimal
  environment and a time limit.
- **Pipelines** (`POST /pipelines`, `GET /pipelines[/{id}[/plan]]`,
  `DELETE /pipelines/{id}`, `GET /pipelines/registry`, `GET /steps`): an official
  cube, registered steps and a model in one request, from a registered pipeline
  (`pipelines/<name>/`) or a file that only names registered parts. New
  `pipeline-worker` service and `steps-cache` volume. Outputs go to
  `s3://dissmodel-outputs/pipelines/<id>/` with their SHA-256 and are checked
  against `[expected]`; the model job's record has `metrics["pipeline"]`.
- **`export.tif`.** Cubes keep DisSCube's export beside the COG `cube.tif`, and
  steps read it: a step that copies its input's profile (Open LUCC's
  `complete_input.py`) wrote another file from the COG. With it the steps give
  the workflow's input `6cf3e522…` and demand `cc1ecdcc…`. Older cubes get one
  rewritten from `cube.tif`.
- **Fix: DisSCube cache.** DisSCube 0.6.1 reads `network_cost` targets from
  `$XDG_CACHE_HOME/disscube`, not from `DISSCUBE_CACHE_DIR`, so the cube
  worker's cache (`/data/cubes/_cache`) gave an all-NaN `e_connport` for Open
  LUCC. The Compose files now set `XDG_CACHE_HOME=/data/cubes/_cache` and
  `DISSCUBE_CACHE_DIR=/data/cubes/_cache/disscube`; the cube worker warns when
  they differ.
- `examples/run_pipeline_locally.py`: the steps of a registered pipeline on a
  client's computer, with the same code and checks.
- Docs: new page *Official cubes, steps and pipelines*; registry (one fork per
  institution, requests by pull request), cubes, API reference, architecture,
  deployment, security, Open LUCC.

### Cubes as a service

- `POST /cubes`, `GET /cubes`, `GET /cubes/{id}`, `DELETE /cubes/{id}`: the
  platform builds a DisSCube cube from a pipeline file (and a sources file),
  keeps it, and lists it. The id is the SHA-256 of the files, so the same
  files are never built twice.
- New `cube-worker` service (`python -m worker.cube_worker`) with its own
  queue (`queue:cubes`) and the `cubes-data` volume, mounted read-only in the
  model workers.
- Model jobs read a cube by reference: `input_dataset = "cube://<id>"` or
  `"cube://<id>?vars=a,b"`. The API refuses the job until the cube is ready;
  the record keeps the `cube://` URI, the cube's checksum and
  `metrics["cube"]`.
- Pipeline files sent to the API: downloaded sources must declare `sha256`;
  server files only under `DISSMODEL_CUBE_FILE_ROOTS`.
- Cubes are saved as Cloud Optimized GeoTIFFs; `values_sha256` identifies their
  content (the file's checksum changes with each export).
- Read-only STAC 1.1.0 catalog of the ready cubes: `GET /stac`,
  `/stac/collections/cubes` and its items, with the projection, file and
  processing extensions, band names, presigned links to the GeoTIFF and the
  manifest, and a `derived_from` link to every downloaded source.
- `examples/open_lucc_with_cube.py` and the report of one Open LUCC run at
  10.56 km from cube to map, with the article's checksums.
- Docs: new page *Cubes*; API reference, architecture, data and deployment.


### Ecosystem (December 2026)

Brings the platform in line with DisSModel 0.7.0, DisSLUCC 0.6.0 and DisSCube 0.6.1
(the security and 0.6.6 work below came first).

- Merged the core 0.7 branch and pinned `disslucc==0.6.0` and `disscube==0.6.1`
  with `dissmodel==0.7.0`: with `disslucc==0.5.0` (which requires
  `dissmodel<0.7`) the images did not build.
- `model.package` is installed with a constraints file that pins every
  distribution of the worker image; a package that asks for other versions
  fails the job instead of downgrading `dissmodel` for every later job
  (`DISSMODEL_PACKAGE_CONSTRAINTS=0` turns it off).
- Streamlit explorers: one Dockerfile for CA, SysDyn and the new ABM app
  (extensions 0.3.0 from PyPI, apps downloaded from the release commit and
  checked by SHA-256, non-root); they did not build since the apps moved to
  `examples/streamlit` in May 2026. nginx resolves them per request and no
  longer depends on them; CI builds the three images.
- Long jobs: the worker saves `running`, `started_at`, the worker id and the
  current phase (`metrics.phase`) while the job runs; `DISSMODEL_JOB_TIMEOUT`
  (default 24 h); `DELETE /job/{id}` stops a running job; jobs move to a
  per-worker processing list and return to their queue if the worker stops
  (heartbeat); `DISSMODEL_WORKERS` runs several workers.
- File parameters (`demand_csv`, ...) given as `s3://` are downloaded before
  the run; every file parameter's SHA-256 goes to `metrics.aux_inputs`, and a
  reproduction reports `aux_inputs_identical`.
- GeoTIFF inputs: band names come from the `name` tag, the band description
  or the `VARIABLE` tag (DisSCube's export), and `band_map` renames them; a
  DisSCube cube reached the model as `band_1`, `band_2`...
- New bundled executor `disscube_pipeline`: builds a cell space from a
  DisSCube pipeline file (fetch, run, export), with `run.json` in the record;
  file sources only under `DISSMODEL_CUBE_FILE_ROOTS`.
- GeoTIFF outputs get a QGIS copy (`output_qgis.tif`, COG with band
  descriptions and nodata) and a style (`output_qgis.qml`); the model's own
  output is unchanged (`DISSMODEL_QGIS_COPY=0` turns it off).
- `DISSMODEL_JOB_MAX_MEMORY_MB`: optional memory limit per job.
- Documentation of all of the above, and of reproducing a platform record
  locally with `dissmodel verify` / `dissmodel reproduce`.

### Core 0.7 (branch feat/0.2.0-core-0.7)
### Changed
- Requires `dissmodel==0.7.0`. Environment recording and output comparison
  now come from the core (`dissmodel.executor.environment`,
  `dissmodel.executor.compare`); `services/worker/compare.py` only turns
  `s3://` URIs into local files. `metrics["environment"]` now includes
  GDAL/GEOS/PROJ and the machine architecture, and `metrics["peak_rss_mb"]`.
- `metrics["reproduction"]` has a `verdict` (`identical`, `values_identical`,
  `equivalent`, `differs`, `unverified`) and `levels` (bytes, values,
  georeference, tolerance); `file_identical` and
  `values_identical` are kept.
- Model specs that declare `dissmodel = ">=0.6.0,<0.7.0"` no longer accept
  the installed version: widen them (the examples and docs now say `<0.8.0`).

### Added
- `POST /experiments/{id}/reproduce?atol=` declares an absolute tolerance;
  without it the verdict is never `equivalent`.
- `GET /job/{id}` and `POST /submit_job` return `code_version`,
  `model_commit`, `resolved_spec` and `parameters` (needs the 0.7.0
  `JobResponse`).

### Security, fixes and DisSModel 0.6.6 (before December 2026)

Brings the platform in line with DisSModel 0.6.6, DisSCube 0.6.0 and DisSLUCC 0.5.0.

### Security

- JupyterLab asks for `JUPYTER_TOKEN`; the production stack published it without a token and redirected `/` to it. `/` now answers a plain page.
- The production stack refuses to start while `MINIO_ROOT_PASSWORD`, `API_KEYS` or `JUPYTER_TOKEN` is empty, instead of falling back to public values. `.env.example` leaves them empty and `deploy/setup.sh` fills them with random values.
- The MinIO console is no longer behind nginx; it listens on `127.0.0.1:19001` of the server. In the development stack Redis and MinIO listen on `127.0.0.1` only.
- Inline specs may not set `model.package`, and their `executor_module` must be in `DISSMODEL_INLINE_MODULES`; the API answers 400 and the worker checks again. `DISSMODEL_INLINE_ALLOW_PACKAGES=1` restores the old behaviour.
- `GET /download` signs links only for `dissmodel-inputs` and `dissmodel-outputs`, for 1 to `DISSMODEL_DOWNLOAD_MAX_HOURS` hours (default 24).
- `POST /data/upload` streams the file instead of reading it into memory, stops at `DISSMODEL_UPLOAD_MAX_MB` (default 512) and sanitizes the object name; nginx limits request bodies to 512 MB (except for the MinIO API).
- API keys are compared in constant time; blank keys and `change-me` are ignored. `/health` no longer returns the exception text.
- CI jobs run with `permissions: contents: read`.

### Fixed

- Jobs that finish in under 1 ms no longer fail in the profiling report after writing their output.
- Every record gets an `output_path` under `DISSMODEL_OUTPUT_ROOT` (default `s3://dissmodel-outputs/experiments/<id>/`); outputs were written inside the worker container and lost on restart.
- The profiling report and the record JSON are saved next to the output (they were silently dropped).
- Cancelled jobs are removed from the queue and skipped by the worker.
- `/reproduce` records the dissmodel version installed now instead of copying the original one.
- Model specs are read from disk on every request; the `lru_cache` was never cleared after the sidecar's `git pull`.
- `MINIO_SECURE=false` no longer turns TLS on.
- `record.parameters` merges the `[model]` spec fields, `[model.parameters]` and the request, as `dissmodel`'s CLI does; the DisSLUCC executors failed `validate()` without `land_use_types` and the coefficients.
- `POST /submit_job_inline` answers 400 for a spec that does not parse (was 500).
- `scripts/backup.sh` copies the MinIO and Redis volumes (it archived `./data/*`, which holds neither); `scripts/health-check.sh` checks MinIO on port 19000.
- MinIO health check uses `mc ready local`; the image has no `curl`, so the container was always reported unhealthy.
- `.env.example` has working values: its placeholders for `MINIO_ENDPOINT` and `REDIS_HOST` overrode the Compose defaults and broke a fresh install.
- `*.sh` files keep LF line endings on Windows checkouts (`.gitattributes`).
- `executor_module` may name a package that re-exports its executors lazily (`disslucc.executors`); its submodules are imported so the executors register.

### Added

- `GET /experiments/{id}` returns the full `ExperimentRecord`.
- `model.dissmodel` (version range in the spec) is checked against the installed `dissmodel`; a mismatch is logged.
- Reproductions are compared with the original when they finish (`metrics['reproduction']`): file checksum and, for GeoTIFF, SHA-256 of the decoded bands.
- Each run records Python, the executor and the versions of the packages involved (`metrics['environment']`); an unpinned `model.package` is flagged.
- Worker and API test suites (`services/*/tests`), run in CI without Docker.
- `disslucc` in the worker and the Jupyter image; `disscube` in the Jupyter image.

### Changed

- `dissmodel` pinned to 0.6.6 in all images (was `>=0.5.0`).
- `CONFIGS_PATH` is read from the environment.

### Documentation

- Rewritten to describe what the platform does: README, getting started with a first job (LuccME Lab 1 with DisSLUCC, `examples/submit_lab1.py`), architecture, ExperimentRecord (reproducing and citing), model registry, executors, data, API reference, security, deployment. English throughout; one flat `docs/` folder.
- Removed descriptions of components that do not exist (`dissmodel-executors`, `CoastalTiffExecutor` and the executor hierarchy, Intake catalogs, scratch directories, read-only root filesystem) and of behaviour that changed (APScheduler sync, `lru_cache`).
- The Windows installation report moved to `docs/reports/`, with the status of each issue it found.

### Removed

- `entrypoint_install.sh` scripts that installed `dissmodel` from an old branch of `LambdaGeo/dissmodel`; the `../dissmodel` volume mounts that went with them.
- APScheduler (the configs-sync sidecar updates the registry) and the unused Intake catalog loader.
- Unused variables `DISSMODEL_CLOUD`, `WORKER_QUEUE` and `WORKER_CONCURRENCY` from the Compose files.

## [0.1.0] - 2026-06-13

First public release of the DisSModel Platform MVP.

### Added

- **REST API** (`services/api`) — FastAPI gateway with `X-API-Key` authentication applied to all routes; endpoints for job submission (async and inline), status polling, reproduction, publishing, model listing, file upload/download, and admin sync.
- **Worker** (`services/worker`) — Redis-queue consumer that delegates execution to `dissmodel.executor.runner.execute_lifecycle`; publishes profiling metrics and `ExperimentRecord` JSON to MinIO.
- **JupyterLab** (`services/jupyter`) — Containerised notebook environment (port 8888) with `dissmodel`, `ipyleaflet`, `ipywidgets`, and `folium` pre-installed.
- **Streamlit CA Explorer** (`services/streamlit-ca`) — Interactive explorer for Cellular Automata models.
- **Streamlit SysDyn Explorer** (`services/streamlit-sysdyn`) — Interactive explorer for System Dynamics models.
- **Nginx reverse proxy** (`services/nginx`) — Routes `/dissmodel/jupyter`, `/dissmodel/api`, `/dissmodel/minio` in production.
- **Docker Compose** — Development (`docker-compose.yml`) and production (`docker-compose.prod.yml`) stacks with Redis, MinIO, config-sync sidecar, and all services.
- **CI pipeline** (`.github/workflows/ci.yml`) — Lint (ruff), type-check (mypy), security scan (bandit), API tests, worker executor validation, and Docker build jobs; all gates are enforced (no `|| true` bypasses).
- **Dependabot** — Automated dependency updates for `services/api`, `services/worker`, and `services/jupyter`.
- **Presigned URL generation** — Local HMAC signing for MinIO download links without extra network round-trips.
- **Config-sync sidecar** — Git-backed model registry auto-pulled into all services at runtime.
- **Executor contract validation** (`scripts/validate_executors.py`) — CI step that checks registered executors comply with the dissmodel interface before tests run.

### Fixed

- Moved mid-file imports (`hmac`, `hashlib`, `urllib.parse`, `datetime.timezone`) to module top in `services/api/main.py`.
- Removed unused imports (`json`, `timedelta`, `S3Error`, `start_sync_scheduler`, `reproduce_experiment`, `run_experiment`) from `services/api/main.py` and `services/worker/storage.py`.
- Added `# type: ignore[misc]` for redis-py sync/async stub ambiguity in `services/worker/worker.py`.
- Added `# nosec B104` and `# nosec B310` for intentional false positives in bandit scan.

### Changed

- Renamed `services/frontend/` → `services/jupyter/` to reflect that the service is JupyterLab, not a generic web frontend.
- Updated all repository URLs from `LambdaGeo/dissmodel-platform` → `DisSModel/dissmodel-platform` in `README.md` and `docs/deployment.md`.
- Updated core library link from `LambdaGeo/dissmodel` → `DisSModel/dissmodel`.
- Updated organisation name from `LambdaGeo / INPE` → `DisSModel / INPE` in `README.md` contact section.
- `typecheck` CI job now sets `PYTHONPATH=$PWD/services` so worker imports resolve correctly without stubs.

[Unreleased]: https://github.com/DisSModel/dissmodel-platform/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/DisSModel/dissmodel-platform/releases/tag/v0.1.0
