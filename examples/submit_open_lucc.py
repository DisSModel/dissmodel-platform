"""
Run the model of the Open LUCC workflow (LambdaGeo/open-lucc-workflow) on the
platform: the DisSLUCC saturation executor with the workflow's verification
model, on an input raster the workflow built.

The input raster and the demand table come from the workflow itself, run on
your computer (the platform only runs the model):

    cd open-lucc-workflow            # tag v1.2.0
    make env && make grid-10k        # data/br_10km.tif (or `make small` for a synthetic one)
    .venv/bin/python scripts/make_demand.py --input data/br_10km.tif --out demand_10km.csv

Then:

    DISSMODEL_API=http://localhost:8000 DISSMODEL_API_KEY=<key> \\
        python examples/submit_open_lucc.py <workflow folder> data/br_10km.tif demand_10km.csv

The script uploads the raster and the demand table (POST /data/upload), sends
model/verification_model.toml inline without its `package` line (DisSLUCC is
already in the worker), with the scenario's n_steps and max_difference and
the cell area of the raster, and prints the output SHA-256 to compare with
the workflow's `runs/<label>/metrics.json`. Uses only the standard library.
"""
from __future__ import annotations

import json
import math
import os
import re
import struct
import sys
import time
import tomllib
import urllib.request
import uuid
from pathlib import Path

API = os.getenv("DISSMODEL_API", "http://localhost:8000").rstrip("/")
KEY = os.getenv("DISSMODEL_API_KEY", "dev-key")


def call(method: str, path: str, data: bytes | None = None, content_type: str = "application/json") -> dict:
    req = urllib.request.Request(f"{API}{path}", data=data, method=method,
                                 headers={"X-API-Key": KEY, "Content-Type": content_type})
    # The URL comes from the user's own DISSMODEL_API setting.
    with urllib.request.urlopen(req, timeout=600) as resp:  # nosec B310
        return json.load(resp)


def upload(path: Path, label: str) -> dict:
    boundary = uuid.uuid4().hex
    head = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"label\"\r\n\r\n{label}\r\n"
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{path.name}\"\r\n"
            "Content-Type: application/octet-stream\r\n\r\n").encode()
    body = head + path.read_bytes() + f"\r\n--{boundary}--\r\n".encode()
    return call("POST", "/data/upload", body, f"multipart/form-data; boundary={boundary}")


def cell_area_km2(tif: Path) -> float:
    """Pixel area of the GeoTIFF in km2, from its ModelPixelScale tag (no GDAL needed)."""
    data = tif.read_bytes()
    order = "<" if data[:2] == b"II" else ">"
    offset = struct.unpack(order + "I", data[4:8])[0]
    (count,) = struct.unpack(order + "H", data[offset:offset + 2])
    for i in range(count):
        tag, _typ, _n, value = struct.unpack(order + "HHII", data[offset + 2 + 12 * i: offset + 14 + 12 * i])
        if tag == 33550:   # ModelPixelScaleTag: three doubles
            sx, sy, _ = struct.unpack(order + "3d", data[value:value + 24])
            return round(abs(sx * sy) / 1e6, 10)
    raise ValueError(f"{tif}: no pixel scale tag")


def main(workflow: str, raster: str, demand: str) -> None:
    root, tif, csv = Path(workflow), Path(raster), Path(demand)
    if not tif.is_absolute():
        tif = root / tif
    scenario = tomllib.loads((root / "model/scenario.toml").read_text())["scenario"]
    spec = re.sub(r"^package\s*=.*\n", "", (root / "model/verification_model.toml").read_text(), flags=re.MULTILINE)
    label = f"openlucc/{tif.stem}"

    up_tif, up_csv = upload(tif, label), upload(csv, label)
    print("input     ", up_tif["uri"], up_tif["checksum"])
    job = call("POST", "/submit_job_inline", json.dumps({
        "model_spec_toml": spec,
        "input_dataset":   up_tif["uri"],
        "parameters": {
            "demand_csv":     up_csv["uri"],
            "cell_area":      cell_area_km2(tif),
            "n_steps":        int(scenario["n_steps"]),
            "max_difference": float(scenario["max_difference_km2"]),
        },
    }).encode())
    exp = job["experiment_id"]
    print("submitted ", exp)

    last, start = None, time.monotonic()
    while True:
        record = call("GET", f"/experiments/{exp}")
        state = (record["status"], record["metrics"].get("phase"))
        if state != last:
            print(f"{math.floor(time.monotonic() - start):6d} s  {state[0]} {state[1] or ''}", flush=True)
            last = state
        if record["status"] in ("completed", "failed", "cancelled"):
            break
        time.sleep(10)

    if record["status"] != "completed":
        print("\n".join(record["logs"][-10:]))
        sys.exit(1)
    print("output    ", record["output_path"])
    print("sha256    ", record["output_sha256"])
    print("versions  ", record["metrics"].get("environment", {}).get("packages"))


if __name__ == "__main__":
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    main(*sys.argv[1:4])
