FROM python:3.11-slim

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

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy as a package so `from worker.schemas import ...` works
COPY . ./worker/
COPY entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh

RUN useradd -m -u 1000 appuser && chown -R appuser:appuser /app
# Cubes built by the cube worker (a named volume takes this owner on first use).
RUN mkdir -p /data/cubes && chown appuser:appuser /data/cubes
USER appuser

RUN git config --global --add safe.directory /configs

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
CMD ["python", "-m", "worker.worker"]