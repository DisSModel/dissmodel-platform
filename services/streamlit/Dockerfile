# syntax=docker/dockerfile:1.7
#
# One image per DisSModel extension app (CA, SysDyn, ABM). The compose files
# pass the build arguments; each app is downloaded from a fixed commit of
# the extension's repository and checked against its SHA-256, and the
# package comes from PyPI at the same release.
#
# Until v0.3.0 the apps lived in src/<pkg>/streamlit/ and were copied from
# the main branch; they moved to examples/streamlit/ in May 2026 and the
# old images stopped building.

FROM python:3.11-slim

ARG EXTENSION            # PyPI requirement, e.g. dissmodel-ca==0.3.0
ARG APP_URL              # raw URL of the app at a fixed commit
ARG APP_SHA256           # checksum of that file
ARG BASE_PATH            # URL path behind nginx, e.g. /dissmodel/ca

ENV BASE_PATH=${BASE_PATH}

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt "${EXTENSION}"

ADD --checksum=sha256:${APP_SHA256} ${APP_URL} /app/app.py

RUN useradd --create-home --uid 10001 app && chmod 0444 /app/app.py
USER app
WORKDIR /app

EXPOSE 8501

CMD streamlit run app.py \
    --server.address 0.0.0.0 \
    --server.port 8501 \
    --server.headless true \
    --server.baseUrlPath "${BASE_PATH}" \
    --browser.gatherUsageStats false
