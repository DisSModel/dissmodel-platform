# Security

The platform is an MVP for a research group's server. Read this page before making it reachable by anyone else.

## What is protected

- **API.** Every route except `/` and `/health` requires an `X-API-Key` header whose value is in `API_KEYS`. Keys are static and compared in constant time; there are no users, roles or expiry. Blank entries and the placeholder `change-me` are ignored. Give each person their own key so one can be removed (edit `.env` and `docker compose up -d api`).
- **JupyterLab** asks for the token in `JUPYTER_TOKEN`. The production stack does not start without it; in the development stack an empty value makes Jupyter generate a random token, printed in `docker compose logs jupyter`.
- **Secrets in production.** `docker-compose.prod.yml` refuses to start while `MINIO_ROOT_PASSWORD`, `API_KEYS` or `JUPYTER_TOKEN` is empty; it has no public fallback. `deploy/setup.sh` fills them with random values when it creates `.env`.
- **MinIO and Redis credentials** are only in `.env` and in the containers' environment. Researchers use the API and presigned links; they do not need them.
- **Network.** The services talk on a private Docker network. In the production stack nginx publishes port 80 (API, JupyterLab, the Streamlit explorers and the MinIO S3 API for presigned links) and the MinIO console listens on the server's loopback only (`127.0.0.1:19001`, for an SSH tunnel). In the development stack Redis and MinIO listen on `127.0.0.1` only.
- **Inline specs** may not install packages: `model.package` is refused, and `executor_module` must be one of `DISSMODEL_INLINE_MODULES` (default `dissmodel,disslucc,disscube,worker.executors`) or below one. The API answers 400 and the worker checks again before it runs the job.
- **Download links** (`GET /download`) are signed only for `dissmodel-inputs` and `dissmodel-outputs`, for 1 to `DISSMODEL_DOWNLOAD_MAX_HOURS` hours (default 24).
- **Uploads** (`POST /data/upload`) stop at `DISSMODEL_UPLOAD_MAX_MB` (default 512) and nginx at 512 MB; object names keep only letters, digits, `.`, `_` and `-`.

## What is not

- **JupyterLab holds the MinIO root credentials.** Whoever has the token runs code with them, and every user shares one workspace. A read-only MinIO user for JupyterLab is not set up yet.
- **Development stack.** `docker-compose.yml` publishes the API and JupyterLab on all interfaces and falls back to the public defaults below. Use it on a workstation or behind a firewall.
- **No TLS.** Both stacks serve plain HTTP; API keys travel in clear. Put a TLS-terminating proxy in front.
- **Model code runs with the worker's rights.** A registered spec's `package` is installed with pip and its executor runs inside the worker, which holds the MinIO credentials. There is no sandbox. Only let people you trust write to the registry repository, and review the packages specs point to. `DISSMODEL_INLINE_ALLOW_PACKAGES=1` gives every key holder the same power through inline specs; set it only where that is acceptable.
- **Input datasets are not checked.** `input_dataset` may be any `s3://` object, an `http(s)://` URL (fetched by the worker, which can reach the internal network) or a path the worker can read.
- **No owner per experiment.** Any key lists, reads, cancels and reproduces every experiment and calls `/admin/sync`; records do not say which key submitted them.
- **Presigned links and the API use the MinIO root user.**
- **Development defaults.** Without `.env`, `docker-compose.yml` falls back to the key `dev-key` and the MinIO credentials `inpe_admin` / `inpe_secret_2024`, which are public.

## Checklist for a shared server

1. `.env` created by `deploy/setup.sh`, or from `.env.example` with `MINIO_ROOT_PASSWORD`, `API_KEYS` and `JUPYTER_TOKEN` set to `openssl rand -hex 32`; `.env` not in git.
2. One API key per person.
3. Production stack (`docker-compose.prod.yml`), with TLS in front of nginx.
4. `JUPYTER_TOKEN` given only to the people who use JupyterLab.
5. Registry repository writable only by people you trust; specs pin `package` to exact versions.
6. Backups of the MinIO and Redis volumes ([Deployment](deployment.md#backups)).

## Reporting a problem

Open an issue at https://github.com/DisSModel/dissmodel-platform/issues, or write to the maintainer for anything that should not be public.
