"""Layer geometry (layers-and-crosswalks.md): stored as WKB in EPSG:4326, with its
bounds in four columns so Iceberg can skip files for a spatial filter.

Writes take WKB (Arrow, Parquet), WKT text, or GeoJSON geometry objects (JSON);
every geometry is checked (parses, not empty, valid, coordinates in range) and every
problem reported at once, by teehr-core's ``prepare_layer``. Reads give WKB (Arrow;
Parquet with GeoParquet metadata), GeoJSON geometry objects in JSON rows, or a GeoJSON
FeatureCollection.
"""

import json

import numpy as np
import pyarrow as pa
import shapely

# The checks, bounds and hashes every layer writer applies are teehr-core's.
from teehr_core.warehouse import prepare_layer  # noqa: F401

from src.dataset_types import BBOX
from src.tables import DataMismatch

GEOJSON = "application/geo+json"

# GeoParquet 1.1: no "crs" means OGC:CRS84 (EPSG:4326, longitude/latitude).
GEOPARQUET = {
    "version": "1.1.0",
    "primary_column": "geometry",
    "columns": {"geometry": {"encoding": "WKB", "geometry_types": []}},
}


def json_geometry(rows: list[dict]) -> tuple[list[dict], list]:
    """JSON rows without their geometry, and the geometries as WKT (from GeoJSON
    geometry objects or WKT strings; None where it doesn't parse, for the checks
    to report)."""
    rest, wkt = [], []
    for row in rows:
        row = dict(row)
        value = row.pop("geometry", None)
        if isinstance(value, dict):
            try:
                value = shapely.from_geojson(json.dumps(value)).wkt
            except shapely.errors.GEOSException:
                value = ""  # reported as unparseable
        elif value is not None and not isinstance(value, str):
            value = ""
        rest.append(row)
        wkt.append(value)
    return rest, wkt


def as_geojson(column: pa.ChunkedArray) -> list[dict | None]:
    """WKB values as GeoJSON geometry objects."""
    geoms = shapely.from_wkb(np.asarray(column.to_pylist(), dtype=object))
    return [
        None if g is None else json.loads(shapely.to_geojson(g)) for g in geoms.tolist()
    ]


def feature_collection(rows: list[dict], geometry: list[dict | None]) -> dict:
    """Rows (JSON-ready, without geometry/bounds) as a GeoJSON FeatureCollection."""
    return {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "id": row.get("location_key"),
                "geometry": geom,
                "properties": {k: v for k, v in row.items() if k not in BBOX},
            }
            for row, geom in zip(rows, geometry, strict=True)
        ],
    }


def with_geoparquet(table: pa.Table) -> pa.Table:
    """The table with GeoParquet metadata when it has the geometry column."""
    if "geometry" not in table.column_names:
        return table
    metadata = {**(table.schema.metadata or {}), b"geo": json.dumps(GEOPARQUET)}
    return table.replace_schema_metadata(metadata)


def with_geoarrow(table: pa.Table) -> pa.Table:
    """The table with its geometry column marked as GeoArrow WKB (EPSG:4326), so
    Arrow readers that know GeoArrow see geometry rather than plain binary."""
    if "geometry" not in table.column_names:
        return table
    index = table.schema.get_field_index("geometry")
    field = table.schema.field(index).with_metadata(
        {
            b"ARROW:extension:name": b"geoarrow.wkb",
            b"ARROW:extension:metadata": json.dumps({"crs": "OGC:CRS84"}).encode(),
        }
    )
    return table.cast(table.schema.set(index, field))


def bbox_filter(text: str) -> str:
    """A ``bbox=minx,miny,maxx,maxy`` parameter as a filter on the bounds columns:
    the geometries whose bounds overlap it."""
    try:
        minx, miny, maxx, maxy = (float(v) for v in text.split(","))
    except ValueError as exc:
        raise DataMismatch("bbox must be minx,miny,maxx,maxy (4 numbers)") from exc
    if minx > maxx or miny > maxy:
        raise DataMismatch("bbox: min must not exceed max")
    return (
        f"bbox_xmax >= {minx} and bbox_xmin <= {maxx} and "
        f"bbox_ymax >= {miny} and bbox_ymin <= {maxy}"
    )
