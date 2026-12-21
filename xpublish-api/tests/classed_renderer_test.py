"""Tests for the classed tile style; run from xpublish-api/ with `python -m pytest tests`."""
import io
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pytest
import xarray as xr
import xpublish
from fastapi.testclient import TestClient
from PIL import Image
from xpublish_tiles import lib as xpublish_tiles_lib
from xpublish_tiles.lib import ColormapError
from xpublish_tiles.render import RenderRegistry
from xpublish_tiles.types import ContinuousData, DiscreteData
from xpublish_tiles.xpublish.tiles import TilesPlugin

from src.classed_renderer import CLASS_SETS, SWE_BREAKS_MM, ClassedRasterRenderer, ClassSet

SWE = CLASS_SETS["nohrsc_swe"]
CONTINUOUS = ContinuousData(valid_min=None, valid_max=None)
TRANSPARENT = (0, 0, 0, 0)


def rgba(hex_color: str) -> tuple[int, int, int, int]:
    return tuple(int(hex_color[i : i + 2], 16) for i in (1, 3, 5)) + (255,)


def shade(values, variant="nohrsc_swe", **kwargs) -> list[tuple[int, ...]]:
    """Pixel colors for one row of values."""
    mesh = xr.DataArray([values], dims=("y", "x"), coords={"y": [0.0], "x": np.arange(len(values), dtype=float)})
    image = ClassedRasterRenderer.shade_mesh(mesh, CONTINUOUS, variant=variant, **kwargs)
    return [tuple(int(c) for c in px) for px in np.array(image.convert("RGBA"))[0]]


def midpoints(breaks) -> list[float]:
    return [(lo + hi) / 2 for lo, hi in zip(breaks, breaks[1:])]


def test_each_class_gets_its_exact_color():
    assert shade(midpoints(SWE.breaks), colorscalerange=(1, 2000)) == [rgba(c) for c in SWE.colors]


def test_a_value_on_a_break_takes_the_class_above():
    assert shade([5.0, 10.0], colorscalerange=(1, 2000)) == [rgba(SWE.colors[1]), rgba(SWE.colors[2])]


def test_breaks_follow_colorscalerange_into_stored_units():
    # The same snow stored in metres, with the range given in metres
    metres = [v / 1000 for v in midpoints(SWE.breaks)]
    assert shade(metres, colorscalerange=(0.001, 2.0)) == [rgba(c) for c in SWE.colors]


def test_out_of_range_values():
    assert shade([0.5, np.nan, 5000.0], colorscalerange=(1, 2000), belowmincolor="transparent") == [
        TRANSPARENT,
        TRANSPARENT,
        rgba(SWE.colors[-1]),
    ]
    # Unset, values below the first break extend the first class
    assert shade([0.5], colorscalerange=(1, 2000))[0] == rgba(SWE.colors[0])


def test_out_of_range_colors_apply_without_colorscalerange():
    assert shade([0.5, 5000.0], belowmincolor="transparent", abovemaxcolor="#ff0000") == [
        TRANSPARENT,
        (255, 0, 0, 255),
    ]


def test_edges():
    assert SWE.edges(None).tolist() == list(SWE.breaks)
    assert SWE.edges((0.001, 2.0)) == pytest.approx([b / 1000 for b in SWE.breaks])
    with pytest.raises(ColormapError):
        SWE.edges((2.0, 2.0))


def test_class_sets_reject_mismatched_breaks():
    with pytest.raises(ValueError):
        ClassSet("t", "d", breaks=(1, 2), colors=("#000000", "#ffffff"))
    with pytest.raises(ValueError):
        ClassSet("t", "d", breaks=(2, 1), colors=("#000000",))


def test_legend_data():
    legend = ClassedRasterRenderer().legend_data(
        variant="contrast_swe", datatype=CONTINUOUS, colorscalerange=(1, 2000), units="mm"
    )
    classes = CLASS_SETS["contrast_swe"]
    assert legend["type"] == "classed"
    assert legend["colorscalerange"] == [1.0, 2000.0]
    assert [(c["min"], c["max"], c["color"]) for c in legend["classes"]] == list(
        zip(SWE_BREAKS_MM, SWE_BREAKS_MM[1:], classes.colors)
    )
    # Each class's color at both its edges
    assert legend["stops"][:4] == [
        {"value": 1.0, "color": classes.colors[0]},
        {"value": 5.0, "color": classes.colors[0]},
        {"value": 5.0, "color": classes.colors[1]},
        {"value": 10.0, "color": classes.colors[1]},
    ]


def test_default_variant_resolves():
    legend = ClassedRasterRenderer().legend_data(variant="default", datatype=CONTINUOUS)
    assert legend["variant"] == "nohrsc_depth"


def test_discrete_data_is_refused():
    with pytest.raises(ColormapError):
        ClassedRasterRenderer().legend_data(
            variant="nohrsc_swe", datatype=DiscreteData(values=[1], meanings=["a"], colors=None)
        )


# --- Through TilesPlugin, as the service serves it ---


@pytest.fixture(scope="module")
def client():
    # The app's lifespan (as access_test runs it) shuts xpublish-tiles' render pool down for the
    # whole process, so these tests render on their own
    shut_down_pool, xpublish_tiles_lib.EXECUTOR = xpublish_tiles_lib.EXECUTOR, ThreadPoolExecutor(max_workers=2)
    RenderRegistry.register(ClassedRasterRenderer)
    lat = np.linspace(-80, 80, 64)
    lon = np.linspace(-170, 170, 128)
    # One SWE class per band of longitude, in mm
    bands = np.repeat(midpoints(SWE.breaks), int(np.ceil(lon.size / len(SWE.colors))))[: lon.size]
    swe = xr.DataArray(
        np.tile(bands, (lat.size, 1)),
        dims=("lat", "lon"),
        coords={
            "lat": ("lat", lat, {"standard_name": "latitude", "units": "degrees_north"}),
            "lon": ("lon", lon, {"standard_name": "longitude", "units": "degrees_east"}),
        },
        attrs={"long_name": "snow water equivalent", "units": "mm"},
        name="swe",
    )
    rest = xpublish.Rest(datasets={"snow": swe.to_dataset()}, plugins={"tiles": TilesPlugin()})
    yield TestClient(rest.app)
    xpublish_tiles_lib.EXECUTOR.shutdown()
    xpublish_tiles_lib.EXECUTOR = shut_down_pool


def test_tile_uses_only_class_colors(client):
    response = client.get(
        "/datasets/snow/tiles/WebMercatorQuad/0/0/0",
        params={
            "variables": "swe",
            "style": "classed/nohrsc_swe",
            "colorscalerange": "1,2000",
            "width": 256,
            "height": 256,
            "f": "image/png",
        },
    )
    assert response.status_code == 200, response.text
    image = np.array(Image.open(io.BytesIO(response.content)).convert("RGBA"))
    pixels = {tuple(int(c) for c in px) for px in image.reshape(-1, 4)}
    pixels.discard(TRANSPARENT)
    assert pixels == {rgba(c) for c in SWE.colors}


def test_legend_endpoint(client):
    params = {"variables": "swe", "style": "classed/nohrsc_swe", "colorscalerange": "1,2000"}
    response = client.get("/datasets/snow/tiles/legend", params={**params, "f": "application/json"})
    assert response.status_code == 200, response.text
    assert response.json()["type"] == "classed"
    # Images aren't drawn for classed legends
    assert client.get("/datasets/snow/tiles/legend", params={**params, "f": "image/png"}).status_code == 422


def test_unknown_variant_is_refused(client):
    response = client.get(
        "/datasets/snow/tiles/legend",
        params={"variables": "swe", "style": "classed/nope", "colorscalerange": "1,2000", "f": "application/json"},
    )
    assert response.status_code == 422
