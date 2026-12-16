"""
Classed raster style: each pixel takes the color of the class its value falls in.

The built-in raster style spreads a colormap linearly between colorscalerange's ends, so it can't
draw classes with uneven breaks, such as NOHRSC's snow classes (1, 5, 10, 25, 50, ... mm). This
style reuses the raster renderer's reading and rasterizing and replaces only the coloring.

Request it as ``style=classed/<variant>``; each variant names a class set below.

Units: a class set's breaks are in its own units (mm for the snow sets). ``colorscalerange``
gives its first and last break in the data's stored units, and the breaks between are placed in
proportion, which is exact for any linear conversion (scale and offset). Without
``colorscalerange`` the breaks are used as they are.

Out-of-range values follow the raster style's rules: below the first break, ``belowmincolor``
(``transparent`` hides them), and above the last, ``abovemaxcolor``. Left unset or ``extend``,
they take the first or last class's color.
"""

from dataclasses import dataclass
from numbers import Number

import datashader.transfer_functions as tf
import numpy as np
import xarray as xr
from PIL import Image
from xpublish_tiles.lib import ColormapError
from xpublish_tiles.render.raster import DatashaderRasterRenderer, _apply_out_of_range_colors
from xpublish_tiles.types import ContinuousData, DataType


@dataclass(frozen=True)
class ClassSet:
    title: str
    description: str
    # Class edges, ascending: n + 1 of them for n colors
    breaks: tuple[float, ...]
    colors: tuple[str, ...]

    def __post_init__(self) -> None:
        if len(self.breaks) != len(self.colors) + 1:
            raise ValueError(f"{self.title}: {len(self.colors)} colors need {len(self.colors) + 1} breaks")
        if any(lo >= hi for lo, hi in zip(self.breaks, self.breaks[1:])):
            raise ValueError(f"{self.title}: breaks must ascend")

    def edges(self, colorscalerange: tuple[Number, Number] | None) -> np.ndarray:
        """The class edges in the data's units: the breaks placed between colorscalerange's ends."""
        breaks = np.asarray(self.breaks, dtype=float)
        if colorscalerange is None:
            return breaks
        lo, hi = (float(v) for v in colorscalerange)
        if not lo < hi:
            raise ColormapError("colorscalerange must ascend for a classed style")
        fractions = (breaks - breaks[0]) / (breaks[-1] - breaks[0])
        return lo + fractions * (hi - lo)


# NOHRSC's snow classes, in mm (their legend shows them in inches), without the "no snow" class:
# values below the first break are left to belowmincolor. Colors are from the legend of NOAA's
# NOHRSC_Snow_Analysis map service (mapservices.weather.noaa.gov/raster/rest/services/snow/
# NOHRSC_Snow_Analysis/MapServer/legend): layer 3 for depth, layer 7 for SWE.
SNOW_DEPTH_BREAKS_MM = (10, 50, 100, 250, 500, 1000, 1500, 2500, 5000, 7500, 10000, 20000)
SWE_BREAKS_MM = (1, 5, 10, 25, 50, 100, 150, 250, 500, 750, 1000, 2000)

NOHRSC_DEPTH_COLORS = (
    "#abc1bf", "#66c1c4", "#63a9cb", "#5079c8", "#3c3fc2", "#5720c3",
    "#7d01bb", "#b404b1", "#a91377", "#992b50", "#8b4545",
)  # fmt: skip
NOHRSC_SWE_COLORS = (
    "#80a5c0", "#5f7eb5", "#4448ab", "#462ca7", "#501490", "#8722a4",
    "#9b3394", "#bd589a", "#bd7290", "#c38e96", "#b39e99",
)  # fmt: skip
# cmocean "dense" (Thyng et al. 2016, MIT), sampled evenly from 0.12 to 1.0. Its lightness falls
# steadily and adjacent classes stay apart under simulated color blindness, which NOHRSC's don't.
# Starting at 0.12 keeps the lightest class visible over a light basemap.
HIGH_CONTRAST_COLORS = (
    "#b4d8e4", "#93c4e2", "#7caee4", "#7395e4", "#767bdb", "#7960c7",
    "#7748ab", "#70318a", "#641f67", "#501441", "#360e24",
)  # fmt: skip

CLASS_SETS: dict[str, ClassSet] = {
    "nohrsc_depth": ClassSet(
        "NOHRSC snow depth", "NOHRSC's snow depth classes and colors", SNOW_DEPTH_BREAKS_MM, NOHRSC_DEPTH_COLORS
    ),
    "nohrsc_swe": ClassSet("NOHRSC SWE", "NOHRSC's SWE classes and colors", SWE_BREAKS_MM, NOHRSC_SWE_COLORS),
    "contrast_depth": ClassSet(
        "High-contrast snow depth",
        "NOHRSC's snow depth classes in a color-blind-safe palette",
        SNOW_DEPTH_BREAKS_MM,
        HIGH_CONTRAST_COLORS,
    ),
    "contrast_swe": ClassSet(
        "High-contrast SWE", "NOHRSC's SWE classes in a color-blind-safe palette", SWE_BREAKS_MM, HIGH_CONTRAST_COLORS
    ),
}


def class_set(variant: str) -> ClassSet:
    if variant == "default":
        variant = ClassedRasterRenderer.default_variant()
    try:
        return CLASS_SETS[variant]
    except KeyError:
        raise ColormapError(f"Unknown classed variant {variant!r}") from None


def _require_continuous(datatype: DataType) -> None:
    if not isinstance(datatype, ContinuousData):
        raise ColormapError("The classed style needs continuous data")


class ClassedRasterRenderer(DatashaderRasterRenderer):
    supports_rgb = False

    @staticmethod
    def style_id() -> str:
        return "classed"

    @staticmethod
    def supported_variants() -> list[str]:
        return list(CLASS_SETS)

    @staticmethod
    def default_variant() -> str:
        return "nohrsc_depth"

    @classmethod
    def describe_style(cls, variant: str) -> dict[str, str]:
        classes = class_set(variant)
        return {
            "id": f"{cls.style_id()}/{variant}",
            "title": f"Classed - {classes.title}",
            "description": classes.description,
        }

    @staticmethod
    def shade_mesh(
        mesh: xr.DataArray,
        datatype: DataType,
        *,
        variant: str,
        colorscalerange: tuple[Number, Number] | None = None,
        colormap: dict[str, str] | None = None,
        abovemaxcolor: str | None = None,
        belowmincolor: str | None = None,
    ) -> Image.Image:
        _require_continuous(datatype)
        classes = class_set(variant)
        edges = classes.edges(colorscalerange)
        # Class index per pixel: values below the first edge fall in class 0 and above the last
        # in the top class, as "extend" asks; empty pixels stay NaN, which shades transparent.
        index = mesh.copy(data=np.digitize(np.asarray(mesh), edges[1:-1]).astype(float)).where(np.isfinite(mesh))
        # At whole-number values over this span, linear shading gives each class its exact color
        shaded = tf.shade(index, cmap=list(classes.colors), how="linear", span=(0, len(classes.colors) - 1))
        # The raster renderer applies these too, but against colorscalerange, which may be unset
        return _apply_out_of_range_colors(
            shaded.to_pil(), mesh, (edges[0], edges[-1]), abovemaxcolor, belowmincolor
        )

    def legend_data(
        self,
        *,
        variant: str,
        datatype: DataType,
        colorscalerange: tuple[float, float] | None = None,
        colormap: dict[str, str] | None = None,
        abovemaxcolor: str | None = None,
        belowmincolor: str | None = None,
        label: str | None = None,
        units: str | None = None,
        stops: int = 256,
    ) -> dict:
        _require_continuous(datatype)
        if variant == "default":
            variant = self.default_variant()
        classes = class_set(variant)
        edges = [float(v) for v in classes.edges(colorscalerange)]
        bounds = list(zip(edges, edges[1:]))
        return {
            "type": "classed",
            "label": label,
            "units": units,
            "variant": variant,
            "colorscalerange": [edges[0], edges[-1]],
            "classes": [
                {"min": lo, "max": hi, "color": color} for (lo, hi), color in zip(bounds, classes.colors, strict=True)
            ],
            # Each class's color at both its edges, so a client that draws a gradient from stops gets hard steps
            "stops": [
                {"value": value, "color": color}
                for (lo, hi), color in zip(bounds, classes.colors, strict=True)
                for value in (lo, hi)
            ],
            "abovemaxcolor": abovemaxcolor,
            "belowmincolor": belowmincolor,
        }

    def render_legend(self, **kwargs) -> None:
        raise ColormapError("Classed legends are served as JSON only: request f=application/json")
