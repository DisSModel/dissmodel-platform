# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
