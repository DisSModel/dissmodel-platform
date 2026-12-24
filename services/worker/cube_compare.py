# services/worker/cube_compare.py
"""
Look at a cube band by band, or compare two builds of the same cube.

    python -m worker.cube_compare /data/cubes/<id>/cube.tif
    python -m worker.cube_compare /data/cubes/<id>/cube.tif other/cube.tif

With one file: for each band, the SHA-256 of its values (as ``values_sha256``
reads them), the count of NaN cells, minimum, mean and maximum. With two:
for each band, whether the NaN cells are the same, how many cells differ and
the largest absolute and relative difference. Two builds made with other
library versions differ by about 1e-8 of the value or less (the last bits of
distances and areas); a larger difference, or other NaN cells, is a real
change of content (another source file, a cache in the wrong folder).
"""
from __future__ import annotations

import hashlib
import sys

import numpy as np
import rasterio


def _bands(path: str) -> dict[str, np.ndarray]:
    with rasterio.open(path) as ds:
        names = [d or f"band_{i}" for i, d in enumerate(ds.descriptions, start=1)]
        return {name: ds.read(i) for name, i in zip(names, range(1, ds.count + 1))}


def _canonical(band: np.ndarray) -> np.ndarray:
    if band.dtype.kind == "f":
        return np.where(np.isnan(band), np.nan, band) + 0.0
    return band


def describe(path: str) -> list[str]:
    lines = [f"{'band':24s} {'sha256':12s} {'nan':>8s} {'min':>12s} {'mean':>12s} {'max':>12s}"]
    for name, band in sorted(_bands(path).items()):
        band = _canonical(band)
        sha = hashlib.sha256(name.encode() + b"\0" + str(band.dtype).encode() + band.tobytes()).hexdigest()
        values = band.astype("float64")
        valid = values[~np.isnan(values)]
        stats = (valid.min(), valid.mean(), valid.max()) if valid.size else (np.nan,) * 3
        lines.append(f"{name:24s} {sha[:12]} {int(np.isnan(values).sum()):8d} "
                     + " ".join(f"{v:12.6g}" for v in stats))
    return lines


def compare(path_a: str, path_b: str) -> list[str]:
    a, b = _bands(path_a), _bands(path_b)
    lines = [f"{'band':24s} {'same NaN':>8s} {'cells':>8s} {'max abs':>10s} {'max rel':>10s}"]
    for name in sorted(set(a) | set(b)):
        if name not in a or name not in b:
            lines.append(f"{name:24s} only in {'the first' if name in a else 'the second'} file")
            continue
        x, y = a[name].astype("float64"), b[name].astype("float64")
        if x.shape != y.shape:
            lines.append(f"{name:24s} other shape: {x.shape} and {y.shape}")
            continue
        same_nan = bool(np.array_equal(np.isnan(x), np.isnan(y)))
        both = ~np.isnan(x) & ~np.isnan(y)
        diff = np.abs(x[both] - y[both])
        rel = diff / np.maximum(np.abs(x[both]), 1e-300) if diff.size else diff
        lines.append(f"{name:24s} {same_nan!s:>8s} {int((diff > 0).sum()):8d} "
                     f"{(diff.max() if diff.size else 0.0):10.3g} {(rel.max() if rel.size else 0.0):10.3g}")
    return lines


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) not in (1, 2):
        print(__doc__.strip().splitlines()[0], file=sys.stderr)
        print("usage: python -m worker.cube_compare CUBE.tif [OTHER.tif]", file=sys.stderr)
        return 2
    print("\n".join(describe(args[0]) if len(args) == 1 else compare(*args)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
