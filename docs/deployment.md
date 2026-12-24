# Deployment

The platform is distributed as two Docker Compose files:

| File | For | Exposes |
|---|---|---|
| `docker-compose.yml` | a workstation or a development server | API on 8000, JupyterLab on 8888; MinIO on 19000 (API) and 19001 (console) and Redis on 6379, on 127.0.0.1 only |
| `docker-compose.prod.yml` | a server behind one port | nginx on port 80, with everything under `/dissmodel/`; MinIO console on 127.0.0.1:19001 |

There are no Kubernetes manifests.

## Production stack

```bash
deploy/setup.sh          # creates .env with random secrets, if there is none
docker compose -f docker-compose.prod.yml up -d --build
```

| Path | Service |
|---|---|
| `/dissmodel/api/` | API (OpenAPI page at `/dissmodel/api/docs`) |
| `/dissmodel/jupyter/` | JupyterLab |
| `/dissmodel/minio/` | MinIO API (presigned download links) |
| `/dissmodel/ca/`, `/dissmodel/sysdyn/`, `/dissmodel/abm/` | Streamlit explorers for `dissmodel-ca`, `dissmodel-sysdyn` and `dissmodel-abm` 0.3.0 (production stack only; nginx starts without them) |

Before exposing it:

- Put TLS in front of nginx (a reverse proxy or a certificate in `services/nginx/nginx.conf`); the stack itself serves plain HTTP.
- The stack does not start while `MINIO_ROOT_PASSWORD`, `API_KEYS` or `JUPYTER_TOKEN` is empty in `.env`. JupyterLab asks for `JUPYTER_TOKEN`; open `/dissmodel/jupyter/?token=<token>` once, or paste it on the login page. See [Security](security.md).
- The MinIO console is not behind nginx. From your machine: `ssh -L 19001:127.0.0.1:19001 <server>`, then http://localhost:19001.
- Set `MINIO_URL` to the public address of the MinIO API (for example `https://host/dissmodel/minio`), so download links work from outside.

## Environment variables

Read from `.env` by Compose. `.env.example` lists them all with their defaults; `MINIO_ROOT_PASSWORD`, `API_KEYS` and `JUPYTER_TOKEN` must be set (the production stack refuses to start without them).

| Variable | Used by | Default |
|---|---|---|
| `MINIO_ROOT_PASSWORD` | MinIO; passed to API and worker as `MINIO_SECRET_KEY` | production: required; development: `inpe_secret_2024` (public) |
| `MINIO_ROOT_USER` | MinIO; passed as `MINIO_ACCESS_KEY` | `inpe_admin` |
| `MINIO_URL` | API, presigned links | `http://localhost:19000` |
| `API_KEYS` | API | production: required; development: `dev-key` (public). `change-me` is ignored |
| `API_ADMIN_KEYS` | API: keys that may also build and delete cubes and call `/admin/sync` | production: empty (nobody); development: `dev-admin-key` (public). `deploy/setup.sh` fills it |
| `DISSMODEL_OFFICIAL_AUTOBUILD`, `DISSMODEL_OFFICIAL_SYNC_INTERVAL` | `cube-worker`: build the official cubes of the registry by themselves, looking every N seconds | on, 300 s |
| `DISSMODEL_STEPS_CACHE` | `pipeline-worker`: where step files are kept, by SHA-256 | `~/.cache/dissmodel-steps`; Compose: `/data/steps` (the `steps-cache` volume) |
| `JUPYTER_TOKEN` | JupyterLab login | production: required; development: random, in the container log |
| `DISSMODEL_INLINE_MODULES` | API, worker | `dissmodel,disslucc,disscube,worker.executors` |
| `DISSMODEL_INLINE_ALLOW_PACKAGES` | API, worker: lets inline specs set `package` and any `executor_module` | off |
| `DISSMODEL_DOWNLOAD_MAX_HOURS` | API, longest `/download` link | 24 |
| `DISSMODEL_UPLOAD_MAX_MB` | API, largest `/data/upload` | 512 |
| `MINIO_ENDPOINT`, `REDIS_HOST`, `REDIS_PORT` | API, worker, JupyterLab (development stack; fixed in the production file) | `minio:9000`, `redis`, `6379` |
| `API_PORT`, `JUPYTER_PORT` | host ports (development stack) | 8000, 8888 |
| `CONFIGS_REPO`, `CONFIGS_BRANCH`, `CONFIGS_SYNC_INTERVAL` | `configs-sync` (`services/configs-sync/sync.sh`): the registry to follow; a change applies when the container restarts, even with the old clone in the volume | empty, `main`, 900 s |
| `DISSMODEL_OUTPUT_ROOT` | API (sets each record's `output_path`) | `s3://dissmodel-outputs/experiments` |
| `DISSMODEL_LOG_LEVEL` | API, worker | `INFO` |
| `DISSMODEL_WORKERS` | Compose: number of worker containers | 1 |
| `DISSMODEL_JOB_TIMEOUT` | worker: seconds a job may run (0 = no limit) | 86400 |
| `DISSMODEL_JOB_MAX_MEMORY_MB` | worker: address space of a job (0 = no limit) | 0 |
| `DISSMODEL_PACKAGE_CONSTRAINTS` | worker: pin the image's versions when installing `package` (0 = off) | on |
| `DISSMODEL_QGIS_COPY` | worker: write `output_qgis.tif`/`.qml` next to GeoTIFF outputs (0 = off) | on |
| `DISSMODEL_CUBE_FILE_ROOTS` | worker: folders that `disscube_pipeline` file sources may read | `/data/inputs` |
| `DISSCUBE_CACHE_DIR` | worker: cache of the sources DisSCube downloads | `~/.cache/disscube`; `cube-worker`: `/data/cubes/_cache/disscube`, with `XDG_CACHE_HOME=/data/cubes/_cache` (see below) |
| `DISSMODEL_FETCH_TIMEOUT`, `DISSMODEL_FETCH_RETRIES`, `DISSMODEL_FETCH_RETRY_WAIT` | `cube-worker`, worker (`disscube_pipeline`): seconds a source download waits for the server to answer or send the next block; new tries after a network error (timeout, reset, 429, 5xx); seconds before the first new try, twice as long each time | 300 s, 4, 30 s |
| `DISSMODEL_CUBES_PUBLISH` | `cube-worker`: copy each built cube to `s3://dissmodel-outputs/cubes/<id>/` (0 = off) | on |
| `DISSMODEL_CUBES_ROOT` | `cube-worker` (writes), worker (reads): where cubes are kept | `/data/cubes` (the `cubes-data` volume) |

**DisSCube's cache.** DisSCube 0.6.1 reads the `targets` of a `network_cost` derivation (Open LUCC's ports, for `e_connport`) from its default cache, `$XDG_CACHE_HOME/disscube/raw`, whatever `DISSCUBE_CACHE_DIR` says. With the two in different places that variable comes out all NaN, and Open LUCC's `complete_input.py` then refuses the cube. The Compose files set `XDG_CACHE_HOME` so that both are the same folder, and the cube worker warns at start when they are not. An official cube's `values_sha256` catches such a build anyway.

Set inside the Compose files: `CONFIGS_PATH` (`/configs`). The code also reads `REDIS_PASSWORD`, `WORKER_ID` (default: the container's host name, unique per worker) and `MINIO_SECURE`. Leave `MINIO_SECURE` unset unless MinIO is served over TLS: `dissmodel` 0.7.0 treats any non-empty value, including `false`, as true.

## Resources

The development stack limits each worker to 2 CPUs and 4 GB of memory (`deploy.resources`). A job that needs more is usually killed by the kernel and recorded as failed; raise the limit in the Compose file. One worker runs one job at a time; add workers with `DISSMODEL_WORKERS=N` in `.env` (or `--scale worker=N`). A job is removed from the queue only when it ends: if a worker stops in the middle, another worker (or the same one after a restart) puts the job back at the front of its queue within a minute, and its log says so.

## Updating

```bash
git pull
docker compose up -d --build
```

The versions of `dissmodel`, `disscube` and `disslucc` are pinned in `services/*/requirements.txt`. Change them together, rebuild, and note the change in `CHANGELOG.md`: records made before and after carry different `code_version` and `metrics['environment']`, and a reproduction across versions is logged as such.

## Backups

What matters is in two Docker volumes and one file:

| Data | Where |
|---|---|
| inputs, outputs, record JSONs | volume `dissmodel-minio-data` (`dissmodel-prod-minio-data` in production) |
| records and queues | volume `dissmodel-redis-data` (`dissmodel-prod-redis-data`) |
| secrets | `.env` |

The record JSON written next to each output in MinIO is a copy of the final record, so the MinIO volume alone is enough to keep the provenance of finished runs.

`scripts/backup.sh` stops the stack, copies both volumes and `.env` to `backups/<date>/` and starts the stack again:

```bash
scripts/backup.sh                                       # development stack
COMPOSE_FILE=docker-compose.prod.yml scripts/backup.sh  # production stack
```

To restore, with the stack stopped, unpack each archive into its volume:

```bash
docker compose down
for v in dissmodel-minio-data dissmodel-redis-data; do
  docker volume create "$v"
  docker run --rm -v "$v":/v -v "$PWD/backups/<date>":/b alpine \
    sh -c "rm -rf /v/* && tar xzf /b/$v.tar.gz -C /v"
done
docker compose up -d
```

## Troubleshooting

**`entrypoint.sh: no such file or directory` (Windows).** The shell scripts were checked out with CRLF line endings. The repository now forces LF (`.gitattributes`); in an older clone, run `git rm --cached -r . && git reset --hard`, or convert with `sed -i 's/\r$//' services/*/entrypoint.sh`, then rebuild.

**The build stops responding.** Not enough memory to build the images in parallel. Use `docker compose --parallel 1 build`.

**MinIO image.** `minio/minio` left Docker Hub at the end of 2026 and `quay.io/minio/minio` asks for a login. The Compose files use Chainguard's build of MinIO, fixed by digest (`cgr.dev/chainguard/minio@sha256:c9932482…`, MinIO `RELEASE.2026-12-21T00-09-29Z`). It runs as uid 65532 and has no shell, curl or `mc`, so the `minio` service has no healthcheck; the API's `/health` checks MinIO. A newer MinIO reads the data of the 2024 release.

**`Permission denied: '/data/steps/…'` (pipeline step).** The `steps-cache` volume belongs to root: it was made by an image without `/data/steps`. Give it to the worker's user once and restart: `docker run --rm -v dissmodel-prod-steps-cache:/s alpine chown -R 1000:1000 /s`, then `docker compose -f docker-compose.prod.yml restart pipeline-worker`. Volumes made by the current image are born with the right owner.

**`Unable to write to the backend` (MinIO).** The volume belongs to root (made by the old image, or by Docker). The one-shot `minio-init` service gives `minio-data` to uid 65532 before `minio` starts, and only when it is not already its owner; `docker compose up -d` runs it. By hand: `docker run --rm --entrypoint chown -v dissmodel-prod-minio-data:/data nginx:alpine -R 65532:65532 /data`.

**502 after the API (or JupyterLab, or MinIO) restarts.** An nginx that resolved `api` once at start kept the old address. `services/nginx/nginx.conf` now resolves every upstream per request through Docker's DNS (`resolver 127.0.0.11`, cached 10 s), so a container that comes back with a new address is found again without restarting nginx. With an older `nginx.conf`, `docker compose restart nginx`.

**`POST /admin/sync` answers `Read-only file system`.** The API mounts the registry read-only. Since this version it does not pull itself: it asks the `configs-sync` container, through the small `configs-sync-state` volume, and reports what it pulled. See [Model registry](registry.md#synchronisation).

**A cube fails with `Read timed out. (read timeout=30)`.** DisSCube 0.6.1 downloads its sources with pooch and passes no timeout, so pooch waited 30 s for Zenodo and gave up at once. The platform now gives pooch `DISSMODEL_FETCH_TIMEOUT` seconds (300) and runs `disscube fetch` again after a network error, up to `DISSMODEL_FETCH_RETRIES` new tries (4) with waits of 30, 60, 120 and 240 s; the `cube-worker` log shows each try. A source already downloaded is kept (pooch keeps a file only once its SHA-256 matches), so a new try downloads only what is missing. A file with another SHA-256 fails at once. A failed official cube is not built again by itself: `POST /cubes/official/<name>?rebuild=true` with an admin key.

**A cube stays `building` after `up --build`.** The cube worker's container was recreated during the build; the new one has another id. Since this version it takes the cube back by itself within a minute of starting (the old worker has no heartbeat), and `POST /cubes/official/<name>?rebuild=true` or `DELETE /cubes/<id>` also accept it. With an older version: `docker compose -f docker-compose.prod.yml exec redis redis-cli del cube:<id>`, and the cube worker queues an official cube again at its next look at the registry (`DISSMODEL_OFFICIAL_SYNC_INTERVAL`, 300 s). The downloaded sources stay.

**An official cube fails with `content differs from the official recipe`.** The worker image was built with other library versions than the ones the registry's `values_sha256` came from. Since this version the image is fixed (`services/worker/requirements.lock`, Python 3.13 by digest): `docker compose -f docker-compose.prod.yml build --no-cache cube-worker worker pipeline-worker`, `up -d`, then `POST /cubes/official/<name>?rebuild=true`. To see what differs: `docker compose -f docker-compose.prod.yml exec cube-worker python -m worker.cube_compare /data/cubes/<id>/cube.tif` (see [Cubes](cubes.md)).

**`GET /models` returns an empty list.** `CONFIGS_REPO` is empty, or the clone failed: `docker compose logs configs-sync`.

**A job stays `pending`.** No worker is consuming the queue: `docker compose ps worker` and `docker compose logs worker`.

**A job fails with `Executor '<name>' not registered`.** `model.class` does not match the `name` of any executor, or `model.executor_module` is missing or wrong. The error lists the executors that are registered.

**A job fails with `Missing parameters`.** The executor's required parameters are not in the spec or the request; the record's `parameters` field shows what it received.

**Health:** `scripts/health-check.sh` checks the containers and the HTTP endpoints of the development stack.
