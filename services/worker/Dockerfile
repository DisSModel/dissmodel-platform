# Python and every package fixed (requirements.lock): an official cube's values_sha256
# is exact, so the image must give the same bits on every server (docs/cubes.md).
FROM python:3.13-slim@sha256:8ecf205d1da0963036b80808e1d91b2a92c6eb305ecf9e663b5b4934e33d0f1f

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    DEBIAN_FRONTEND=noninteractive \
    SAL_ANIMATE=0 \
    MPLCONFIGDIR="/tmp/matplotlib"

# Adicionamos o 'git' nesta lista!
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl build-essential git \
    libgdal-dev gdal-bin \
    libspatialindex-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

RUN pip install --upgrade pip

COPY requirements.txt requirements.lock ./
RUN pip install --no-cache-dir -r requirements.txt -c requirements.lock

# Copy as a package so `from worker.schemas import ...` works
COPY . ./worker/
COPY entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh

RUN useradd -m -u 1000 appuser && chown -R appuser:appuser /app
# Cubes built by the cube worker and outputs of registered pipeline steps.
# A named volume takes the owner of its mount point on first use, so both
# folders must exist here, owned by appuser, or the volume is born root's.
RUN mkdir -p /data/cubes /data/steps && chown appuser:appuser /data/cubes /data/steps
USER appuser

RUN git config --global --add safe.directory /configs

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
CMD ["python", "-m", "worker.worker"]