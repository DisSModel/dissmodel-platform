"""
Run the steps of a registered pipeline on your own computer, with the same
code as the platform's pipeline worker, and compare every output with the
pipeline's [expected] checksums.

    python examples/run_pipeline_locally.py <registry> <pipeline> <cube.tif> <work folder>

<registry>   a checkout of your institution's dissmodel-configs
<pipeline>   a folder of its pipelines/ (e.g. open_lucc_br_10km)
<cube.tif>   the cube exported locally from the same recipe:
                 disscube fetch cubes/<cube>/sources.toml
                 disscube run   cubes/<cube>/sources.toml  --workspace ws
                 disscube fetch cubes/<cube>/pipeline.toml
                 disscube run   cubes/<cube>/pipeline.toml --workspace ws
                 disscube export cubes/<cube>/pipeline.toml --workspace ws --output cube.tif

The step files are downloaded and checked by SHA-256 as on the server. The
steps need the packages they list in `requires` (numpy and rasterio for
Open LUCC); this script needs only the standard library. The model is run
afterwards with dissmodel, with the files this script prints.
"""
from __future__ import annotations

import json
import sys
import tomllib
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "services"))
from worker.steps import load_step, run_step


def main(registry: str, name: str, cube: str, work: str) -> int:
    root, out = Path(registry).resolve(), Path(work).resolve()
    doc = tomllib.loads((root / "pipelines" / name / "pipeline.toml").read_text(encoding="utf-8"))
    expected = doc.get("expected") or {}
    files = {"cube": str(Path(cube).resolve())}
    summary: dict = {"pipeline": name, "steps": {}}
    ok = True
    for planned in doc.get("step") or []:
        sid = planned["id"]
        step = load_step(root, planned["use"])
        inputs = {k: files[ref] for k, ref in (planned.get("inputs") or {}).items()}
        result = run_step(step, inputs, out / sid)
        summary["steps"][sid] = {}
        for oname, info in result["outputs"].items():
            files[f"{sid}.{oname}"] = info["path"]
            want = expected.get(f"{sid}.{oname}")
            match = None if want is None else want == info["sha256"]
            ok &= match is not False
            summary["steps"][sid][oname] = {"path": info["path"], "sha256": info["sha256"], "matches": match}
            print(f"{sid}.{oname:10s} {info['sha256']}  "
                  f"{'' if match is None else ('ok' if match else 'DIFFERS from ' + want[:12])}")
    model = doc.get("model") or {}
    summary["model"] = {
        "spec": model.get("spec") or f"models/{model.get('name')}.toml",
        "input": files.get(model.get("input", "cube")),
        "parameters": {**(model.get("parameters") or {}),
                       **{p: files[ref] for p, ref in (model.get("files") or {}).items()}},
        "expected_output_sha256": expected.get("model"),
    }
    (out / "summary.json").write_text(json.dumps(summary, indent=2))
    print(f"model: {summary['model']['spec']} on {summary['model']['input']}")
    return 0 if ok else 1


if __name__ == "__main__":
    if len(sys.argv) != 5:
        sys.exit(__doc__)
    sys.exit(main(*sys.argv[1:5]))
