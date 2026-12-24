"""
Run the Open LUCC workflow (LambdaGeo/open-lucc-workflow, tag v1.2.0) at
10.56 km from start to end, with the cell space built by the platform as a
cube (POST /cubes) and the model run by the platform:

    1. render     scripts/render_pipeline.py --name br_10km     (computer)
    2. cube       POST /cubes, wait until ready                 (platform)
    3. download   GET /download of the cube's GeoTIFF          (platform -> computer)
    4. complete   scripts/complete_input.py                     (computer)
    5. demand     scripts/make_demand.py                        (computer)
    6. model      POST /submit_job_inline, wait                 (platform)
    7. compare    output SHA-256 against reported/v1.1.0        (computer)

Steps 4 and 5 are the workflow's own scripts and still run on the computer
(see docs/open-lucc.md). They need the workflow's environment (`make env`),
whose interpreter is <workflow>/.venv/bin/python.

    DISSMODEL_API=http://localhost:8000 DISSMODEL_API_KEY=<key> \\
        python examples/open_lucc_with_cube.py <workflow folder> <work folder>

Every file, checksum and time goes to <work folder>/run_summary.json. Uses
only the standard library (and the workflow's interpreter for its scripts).
"""
from __future__ import annotations

import hashlib
import json
import re
import subprocess  # runs the workflow's own scripts
import sys
import time
import tomllib
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from submit_open_lucc import call, cell_area_km2, upload

GRID = "br_10km"


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def wait(path: str, done: tuple[str, ...], every: float = 5.0) -> dict:
    last = None
    start = time.monotonic()
    while True:
        state = call("GET", path)
        status = (state["status"], (state.get("metrics") or {}).get("phase"))
        if status != last:
            print(f"   {time.monotonic() - start:7.0f} s  {status[0]} {status[1] or ''}", flush=True)
            last = status
        if state["status"] in done:
            return state
        time.sleep(every)


def main(workflow: str, work: str) -> None:
    root, out = Path(workflow).resolve(), Path(work).resolve()
    out.mkdir(parents=True, exist_ok=True)
    py = str(root / ".venv/bin/python")
    summary: dict = {"grid": GRID, "steps": {}}
    t_all = time.monotonic()

    def step(name: str, **info) -> None:
        summary["steps"][name] = info
        print(f"{name:9s}", json.dumps(info, default=str))
        (out / "run_summary.json").write_text(json.dumps(summary, indent=2, default=str))

    # 1. The pipeline file of the 10.56 km grid
    t = time.monotonic()
    pipeline = out / f"{GRID}.toml"
    subprocess.run([py, "scripts/render_pipeline.py", "--name", GRID, "--out", str(pipeline)],
                   cwd=root, check=True)
    sources = root / "pipeline/grid/sources.toml"
    step("render", pipeline=pipeline.name, pipeline_sha256=sha256(pipeline),
         sources_sha256=sha256(sources), seconds=round(time.monotonic() - t, 1))

    # 2. The cube, built by the platform (or the one already built from the same files)
    t = time.monotonic()
    cube = call("POST", "/cubes", json.dumps({"pipeline_toml": pipeline.read_text(),
                                              "sources_toml": sources.read_text()}).encode())
    print(f"cube      {cube['uri']}")
    cube = wait(f"/cubes/{cube['id']}", ("ready", "failed"))
    if cube["status"] != "ready":
        sys.exit(f"cube failed: {cube.get('error')}")
    step("cube", id=cube["id"], uri=cube["uri"], cube_sha256=cube["cube_sha256"],
         variables=cube["variables"], disscube=cube["disscube"], s3_uri=cube.get("s3_uri"),
         built_from=cube.get("started_at"), built_to=cube.get("finished_at"),
         seconds=round(time.monotonic() - t, 1))

    # 3. Its GeoTIFF, through a download link
    t = time.monotonic()
    raw = out / f"raw_{GRID}.tif"
    link = call("GET", f"/download?uri={cube['s3_uri']}&expires_hours=1")["url"]
    # The link comes from the platform the user configured in DISSMODEL_API.
    with urllib.request.urlopen(link, timeout=600) as resp:  # nosec B310
        raw.write_bytes(resp.read())
    if sha256(raw) != cube["cube_sha256"]:
        sys.exit("the downloaded cube does not match its checksum")
    step("download", file=raw.name, sha256=sha256(raw), seconds=round(time.monotonic() - t, 1))

    # 4-5. The workflow's own steps
    t = time.monotonic()
    tif = out / f"{GRID}.tif"
    subprocess.run([py, "scripts/complete_input.py", str(raw), str(tif)], cwd=root, check=True)
    step("complete", file=tif.name, sha256=sha256(tif), seconds=round(time.monotonic() - t, 1))
    t = time.monotonic()
    csv = out / f"demand_{GRID}.csv"
    subprocess.run([py, "scripts/make_demand.py", "--input", str(tif), "--out", str(csv)],
                   cwd=root, check=True)
    step("demand", file=csv.name, sha256=sha256(csv), seconds=round(time.monotonic() - t, 1))

    # 6. The model on the platform
    t = time.monotonic()
    scenario = tomllib.loads((root / "model/scenario.toml").read_text())["scenario"]
    spec = re.sub(r"^package\s*=.*\n", "", (root / "model/verification_model.toml").read_text(), flags=re.MULTILINE)
    up_tif, up_csv = upload(tif, f"openlucc/{GRID}"), upload(csv, f"openlucc/{GRID}")
    parameters = {"demand_csv": up_csv["uri"], "cell_area": cell_area_km2(tif),
                  "n_steps": int(scenario["n_steps"]), "max_difference": float(scenario["max_difference_km2"])}
    job = call("POST", "/submit_job_inline", json.dumps({
        "model_spec_toml": spec, "input_dataset": up_tif["uri"], "parameters": parameters}).encode())
    print(f"model     experiment {job['experiment_id']}")
    record = wait(f"/experiments/{job['experiment_id']}", ("completed", "failed", "cancelled"), every=15)
    if record["status"] != "completed":
        print("\n".join(record["logs"][-10:]))
        sys.exit(1)
    (out / "record.json").write_text(json.dumps(record, indent=2))
    step("model", experiment_id=record["experiment_id"], input=up_tif["uri"],
         input_sha256=record["source"]["checksum"], parameters=parameters,
         output=record["output_path"], output_sha256=record["output_sha256"],
         versions=record["metrics"].get("environment", {}).get("packages"),
         started_at=record["metrics"].get("started_at"), finished_at=record["metrics"].get("finished_at"),
         seconds=round(time.monotonic() - t, 1))

    # 7. Against the run reported in the article
    reported = json.loads((root / f"reported/v1.1.0/metrics_{GRID}.json").read_text())
    summary["reported"] = {k: reported[k] for k in ("input_raster_sha256", "output_sha256", "iterations_per_step")}
    summary["same_input"] = summary["steps"]["complete"]["sha256"] == reported["input_raster_sha256"]
    summary["same_output"] = record["output_sha256"] == reported["output_sha256"]
    summary["total_seconds"] = round(time.monotonic() - t_all, 1)
    (out / "run_summary.json").write_text(json.dumps(summary, indent=2, default=str))
    print(f"input  {'=' if summary['same_input'] else '≠'} reported   output {'=' if summary['same_output'] else '≠'} reported"
          f"   ({summary['total_seconds']:.0f} s)")
    sys.exit(0 if summary["same_input"] and summary["same_output"] else 2)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(*sys.argv[1:3])
