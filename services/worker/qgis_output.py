# services/worker/qgis_output.py
"""
A copy of a GeoTIFF output that opens well in QGIS, with a style file.

The model's own output stays as the executor wrote it (its checksum is the
one the record and the reproductions compare). Next to it the worker
writes ``output_qgis.tif``: a Cloud Optimized GeoTIFF (tiles, overviews
for large grids) whose bands carry their names as band descriptions, which
QGIS shows in the layer panel (the executors write them only as the
``name`` tag, so QGIS listed Band 1, Band 2...). ``output_qgis.qml``,
saved with the same base name, is applied by QGIS when the layer is
opened: a 0-1 colour ramp for share bands, or one colour per class for a
single integer band.
"""
from __future__ import annotations

import posixpath
import tempfile
from pathlib import Path
from xml.sax.saxutils import escape

import numpy as np

QGIS_TIF = "output_qgis.tif"
QGIS_QML = "output_qgis.qml"
MAX_CLASSES = 32

# ColorBrewer-like qualitative palette for class maps.
_PALETTE = ["#1b9e77", "#d95f02", "#7570b3", "#e7298a", "#66a61e", "#e6ab02", "#a6761d",
            "#666666", "#1f78b4", "#b2df8a", "#fb9a99", "#fdbf6f", "#cab2d6", "#ffff99"]


def band_names(ds) -> list[str]:
    return [ds.descriptions[i - 1] or ds.tags(i).get("name") or f"band_{i}" for i in range(1, ds.count + 1)]


def style_qml(ds, names: list[str]) -> str:
    """A QGIS style for the copy: pseudocolour 0-1 on band 1, or paletted classes."""
    first = ds.read(1, masked=True)
    is_int = np.issubdtype(ds.dtypes[0], np.integer)
    classes = np.unique(first.compressed()) if is_int else np.array([])
    if ds.count == 1 and is_int and 0 < classes.size <= MAX_CLASSES:
        entries = "\n".join(
            f'          <paletteEntry value="{int(v)}" color="{_PALETTE[i % len(_PALETTE)]}" alpha="255" label="class {int(v)}"/>'
            for i, v in enumerate(classes)
        )
        renderer = f'''    <rasterrenderer type="paletted" band="1" opacity="1" alphaBand="-1">
      <colorPalette>
{entries}
      </colorPalette>
    </rasterrenderer>'''
    else:
        lo, hi = (0.0, 1.0)
        data = first.compressed()
        data = data[~np.isnan(data)] if np.issubdtype(data.dtype, np.floating) else data
        if ds.nodata is not None and not np.isnan(ds.nodata):
            data = data[data != ds.nodata]
        if data.size and (float(data.min()) < 0 or float(data.max()) > 1):
            lo, hi = float(data.min()), float(data.max())
        renderer = f'''    <rasterrenderer type="singlebandpseudocolor" band="1" opacity="1" alphaBand="-1"
                    classificationMin="{lo}" classificationMax="{hi}">
      <rastershader>
        <colorrampshader colorRampType="INTERPOLATED" classificationMode="1" clip="0"
                         minimumValue="{lo}" maximumValue="{hi}">
          <item value="{lo}" color="#f7fcf5" alpha="255" label="{lo:g}"/>
          <item value="{(lo + hi) / 2}" color="#74c476" alpha="255" label="{(lo + hi) / 2:g}"/>
          <item value="{hi}" color="#00441b" alpha="255" label="{hi:g}"/>
        </colorrampshader>
      </rastershader>
    </rasterrenderer>'''
    bands = ", ".join(f"{i}={escape(n)}" for i, n in enumerate(names, start=1))
    return f'''<!DOCTYPE qgis PUBLIC 'http://mrcc.com/qgis.dtd' 'SYSTEM'>
<!-- DisSModel Platform: bands {bands}. Change the band in Layer Properties > Symbology. -->
<qgis version="3.34" styleCategories="Symbology">
  <pipe>
{renderer}
  </pipe>
</qgis>
'''


def make_qgis_copy(output_path: str, workdir: str) -> tuple[bytes, str] | None:
    """
    Bytes of the COG copy and the text of its style, or None when the
    output is not a GeoTIFF.
    """
    if not output_path.lower().endswith((".tif", ".tiff")):
        return None

    import rasterio
    import rasterio.shutil
    from dissmodel.io._utils import resolve_uri

    content, _ = resolve_uri(output_path)
    src = Path(workdir) / "qgis_src.tif"
    src.write_bytes(content)
    with rasterio.open(src, "r+") as ds:
        names = band_names(ds)
        for i, name in enumerate(names, start=1):
            if not ds.descriptions[i - 1]:
                ds.set_band_description(i, name)
        # Float outputs use NaN outside the study area; say so, so QGIS draws it transparent.
        if ds.nodata is None and np.issubdtype(ds.dtypes[0], np.floating):
            first = ds.read(1)
            valid = first[~np.isnan(first)]
            if valid.size < first.size:
                ds.nodata = float("nan")
            elif valid.size and valid.min() == -1 and (valid[valid != -1] >= 0).all():
                # DisSLUCC writes land-use shares (0-1) with -1 outside the
                # study area, without declaring it as nodata.
                ds.nodata = -1.0
        qml = style_qml(ds, names)

    cog = Path(workdir) / QGIS_TIF
    rasterio.shutil.copy(src, cog, driver="COG", compress="deflate", overview_resampling="nearest")
    return cog.read_bytes(), qml


def save_qgis_copy(record, base_dir: str) -> None:
    """Write the copy and its style next to the output and add them as artifacts."""
    from dissmodel.io._utils import write_bytes, write_text

    with tempfile.TemporaryDirectory(prefix="dissmodel-qgis-") as workdir:
        made = make_qgis_copy(record.output_path or "", workdir)
        if made is None:
            return
        data, qml = made
        tif_uri = posixpath.join(base_dir, QGIS_TIF)
        record.add_artifact("output_qgis", write_bytes(data, tif_uri, content_type="image/tiff"))
        record.add_artifact("output_qgis_style", write_text(qml, posixpath.join(base_dir, QGIS_QML),
                                                            content_type="application/xml"))
        record.add_log(f"Saved QGIS copy → {tif_uri} (with {QGIS_QML})")
