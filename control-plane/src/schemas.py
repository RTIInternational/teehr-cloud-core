"""Request and response bodies - the API contract.

These models generate the published OpenAPI spec (``control-plane/openapi.json``,
pinned by a snapshot test), which is what a CLI or SDK is built from (ADR-0007,
ADR-0011). Inputs are strict: an unknown field is an error, never silently dropped.
"""

import re
import uuid
from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Discriminator,
    Field,
    Tag,
    WithJsonSchema,
    field_validator,
    model_validator,
)

from src.dataset_types import CROSSWALK_COLUMNS, LAYER_COLUMNS
from src.models import ProjectKind, ProjectStatus, Role

# Same rule as spec dataset references; also a valid Polaris namespace, S3 prefix
# and Keycloak role-name fragment.
PROJECT_NAME_PATTERN = r"^[a-z][a-z0-9_]{0,59}$"
# A reference to a dataset: `<name>` in the current project, or `public.<name>`.
DATASET_REF_PATTERN = r"^(public\.)?[a-z][a-z0-9_]{0,59}$"

# public / platform are the system projects (ADR-0001); teehr is today's live
# namespace, which a new project must not collide with.
RESERVED_PROJECT_NAMES = frozenset({"public", "platform", "teehr"})


class StrictInput(BaseModel):
    """Base for request bodies: reject fields the API doesn't know."""

    model_config = ConfigDict(extra="forbid")


class ProjectCreate(StrictInput):
    name: str = Field(pattern=PROJECT_NAME_PATTERN, description="Unique project name")
    display_name: str | None = Field(default=None, max_length=200)
    description: str | None = Field(default=None, max_length=2000)


class ProjectUpdate(StrictInput):
    display_name: str | None = Field(default=None, max_length=200)
    description: str | None = Field(default=None, max_length=2000)


class ProjectOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    name: str
    display_name: str | None
    description: str | None
    kind: ProjectKind
    status: ProjectStatus
    status_detail: str | None = Field(
        default=None, description="Why provisioning last failed"
    )
    storage_location: str | None = Field(
        default=None, description="The project's storage prefix"
    )
    created_by: str
    created_by_name: str | None = Field(
        default=None, description="Who created it, by name (username, else email)"
    )
    created_at: datetime
    my_role: Role | None = Field(
        default=None,
        description=(
            "The caller's role (null if not a member: a platform admin, or anyone "
            "reading a system project)"
        ),
    )


class MemberAdd(StrictInput):
    username: str = Field(min_length=1, max_length=255, description="Keycloak username")
    role: Role


class MemberPut(StrictInput):
    role: Role
    username: str | None = Field(
        default=None,
        max_length=255,
        description="Ignored when Keycloak is configured (taken from Keycloak)",
    )


class MemberOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    subject: str = Field(description="Keycloak user id")
    username: str | None
    role: Role
    added_by: str
    added_by_name: str | None = Field(
        default=None, description="Who added them, by name (username, else email)"
    )
    added_at: datetime


class ErrorOut(BaseModel):
    """Every error response: RFC 9457 problem details (``application/problem+json``)."""

    type: str = Field(default="about:blank", description="Problem type URI")
    title: str = Field(description="The HTTP status phrase, e.g. Not Found")
    status: int
    detail: str | None = Field(default=None, description="What went wrong")
    code: str | None = Field(
        default=None,
        description=(
            "Machine-readable reason where a client can act on it, e.g. "
            "`token_refresh_required`"
        ),
    )


class ValidationProblem(BaseModel):
    loc: list[str] = Field(description="Where: e.g. body, columns, 0, type")
    msg: str
    type: str


class ValidationErrorOut(ErrorOut):
    """A 422: the request didn't validate; ``errors`` lists every problem."""

    errors: list[ValidationProblem]


# --- datasets ---------------------------------------------------------------

COLUMN_NAME_PATTERN = r"^[A-Za-z_][A-Za-z0-9_]{0,127}$"
ColumnType = Literal[
    "string",
    "int32",
    "int64",
    "float32",
    "float64",
    "boolean",
    "date",
    "timestamp",
    "timestamptz",
    "binary",
    "decimal(5,4)",
]


class DatasetColumn(StrictInput):
    name: str = Field(pattern=COLUMN_NAME_PATTERN)
    type: ColumnType
    required: bool = Field(default=False, description="Values may not be null")
    doc: str | None = Field(default=None, max_length=1000)


def _unique_names(columns: list[DatasetColumn]) -> list[DatasetColumn]:
    seen: set[str] = set()
    for col in columns:
        key = col.name.lower()
        if key in seen:
            raise ValueError(f"duplicate column name '{col.name}'")
        seen.add(key)
    return columns


class DatasetCreate(StrictInput):
    """An untyped dataset (`table`): any columns. A test path, not part of the
    data model; platform admins only unless configured otherwise."""

    type: Literal["table"] = "table"
    name: str = Field(
        pattern=PROJECT_NAME_PATTERN, description="Unique within the project"
    )
    description: str | None = Field(default=None, max_length=2000)
    columns: list[DatasetColumn] = Field(min_length=1, max_length=500)
    key_columns: list[str] | None = Field(
        default=None,
        max_length=10,
        description=(
            "Columns that identify a row (e.g. location_id, value_time); used to "
            "match rows when upserting. Each must be a declared, required column "
            "and not a float."
        ),
    )

    @field_validator("columns")
    @classmethod
    def _unique_column_names(cls, columns: list[DatasetColumn]):
        return _unique_names(columns)

    @model_validator(mode="after")
    def _valid_key_columns(self):
        if self.key_columns is None:
            return self
        if len(set(self.key_columns)) != len(self.key_columns):
            raise ValueError("key_columns has duplicates")
        declared = {col.name: col for col in self.columns}
        for name in self.key_columns:
            col = declared.get(name)
            if col is None:
                raise ValueError(f"key column '{name}' is not a declared column")
            if not col.required:
                raise ValueError(f"key column '{name}' must be required")
            if col.type in ("float32", "float64"):
                raise ValueError(f"key column '{name}' can't be a float")
        return self


TimeseriesRole = Literal["observed", "simulated", "forecast"]
Statistic = Literal["inst", "mean", "sum", "min", "max"]
OptionalColumn = Literal[
    "reference_time", "member", "quantile", "approval_status", "qualifier"
]
TimePartition = Literal["month", "year", "none"]

# Columns every timeseries has or may have; extra columns can't reuse them.
TIMESERIES_COLUMNS = frozenset(
    {
        "series_key",
        "value_time",
        "value",
        "reference_time",
        "member",
        "quantile",
        "approval_status",
        "qualifier",
        "period_start",
        "period_end",
    }
)
SERIES_COLUMNS = frozenset(
    {"series_key", "location_key", "location_layer", "period", "resolution"}
)


class TimeseriesCreate(StrictInput):
    """A `timeseries` dataset (warehouse data model v1): its columns, key and
    layout follow from these fields."""

    type: Literal["timeseries"]
    name: str = Field(
        pattern=PROJECT_NAME_PATTERN, description="Unique within the project"
    )
    description: str | None = Field(default=None, max_length=2000)
    source: str | None = Field(
        default=None, max_length=2000, description="Where the data comes from"
    )
    role: TimeseriesRole
    variable: str = Field(description="A registered variable")
    unit: str | None = Field(
        default=None,
        description=(
            "The variable's canonical unit (the default); values are stored in it"
        ),
    )
    statistic: Statistic
    period: str | None = Field(
        default=None,
        description=(
            "A registered period. Default `instant` for `inst`; required otherwise"
        ),
    )
    optional_columns: list[OptionalColumn] = Field(
        default_factory=list,
        description="Which optional columns exist (reference_time is on for forecasts)",
    )
    extra_columns: list[DatasetColumn] = Field(default_factory=list, max_length=100)
    series_table: str | None = Field(
        default=None,
        pattern=PROJECT_NAME_PATTERN,
        description=(
            "An existing series table to share (e.g. across a forecast family); "
            "default: a new `<name>_series`"
        ),
    )
    series_attributes: list[DatasetColumn] = Field(
        default_factory=list,
        max_length=100,
        description="Extra columns for a new series table (basin, zone, ...)",
    )
    location_layer: str | None = Field(
        default=None,
        pattern=DATASET_REF_PATTERN,
        description="Default layer for this dataset's series (`<name>` or `public.<name>`)",
    )
    time_partition: TimePartition = "month"

    @field_validator("optional_columns")
    @classmethod
    def _no_repeats(cls, value: list[str]):
        if len(set(value)) != len(value):
            raise ValueError("optional_columns has duplicates")
        return value

    @field_validator("extra_columns")
    @classmethod
    def _extra_columns(cls, columns: list[DatasetColumn]):
        for col in columns:
            if col.name.lower() in TIMESERIES_COLUMNS:
                raise ValueError(f"'{col.name}' is a timeseries column")
        return _unique_names(columns)

    @field_validator("series_attributes")
    @classmethod
    def _series_attributes(cls, columns: list[DatasetColumn]):
        for col in columns:
            if col.name.lower() in SERIES_COLUMNS:
                raise ValueError(f"'{col.name}' is a series table column")
        return _unique_names(columns)

    @model_validator(mode="after")
    def _consistent(self):
        if self.role == "forecast" and "reference_time" not in self.optional_columns:
            self.optional_columns = ["reference_time", *self.optional_columns]
        if self.series_table and self.series_attributes:
            raise ValueError(
                "series_attributes only apply to a new series table, not a shared one"
            )
        return self


#: The deepest zoom a layer's tile settings may name.
MAX_ZOOM = 16


class TileSettings(StrictInput):
    """How a layer's vector tiles are built (ADR-0026, Notes 2026-12-22). Unset: the
    defaults for its geometry."""

    min_zoom: int | None = Field(
        default=None, ge=0, le=MAX_ZOOM,
        description="The shallowest zoom with tiles (default 0): a dense layer is "
        "unreadable zoomed far out, and its widest tiles are the slowest to build",
    )  # fmt: skip
    max_zoom: int | None = Field(
        default=None, ge=0, le=MAX_ZOOM,
        description="The deepest zoom (default: guessed from the features' spacing)",
    )  # fmt: skip
    attributes: list[str] = Field(
        default_factory=list, max_length=10,
        description="Attributes each feature carries besides its key and name, for "
        "maps that filter or style by them (each one in every tile adds to its size)",
    )  # fmt: skip
    keep_all: bool = Field(
        default=False,
        description="Keep every feature at every zoom, never thinned or merged, for "
        "maps that need each one (tiles grow instead: set a min_zoom)",
    )

    @model_validator(mode="after")
    def _zooms(self):
        if None not in (self.min_zoom, self.max_zoom) and self.min_zoom > self.max_zoom:
            raise ValueError("min_zoom is deeper than max_zoom")
        return self

    def check_attributes(self, names: set[str]) -> None:
        """Its attributes must be the layer's."""
        unknown = [a for a in self.attributes if a not in names]
        if unknown:
            raise ValueError(f"tile attributes that aren't the layer's: {unknown}")


class LayerCreate(StrictInput):
    """A `layer` dataset: locations keyed by `location_key`, with WKB geometry in
    EPSG:4326 and attribute columns."""

    type: Literal["layer"]
    name: str = Field(
        pattern=PROJECT_NAME_PATTERN, description="Unique within the project"
    )
    description: str | None = Field(default=None, max_length=2000)
    source: str | None = Field(default=None, max_length=2000)
    attributes: list[DatasetColumn] = Field(
        default_factory=list, max_length=200, description="Attribute columns"
    )
    tile_settings: TileSettings | None = Field(
        default=None,
        description="How its vector tiles are built (default: by geometry)",
    )

    @field_validator("attributes")
    @classmethod
    def _attributes(cls, columns: list[DatasetColumn]):
        for col in columns:
            if col.name.lower() in LAYER_COLUMNS:
                raise ValueError(f"'{col.name}' is a layer column")
        return _unique_names(columns)

    @model_validator(mode="after")
    def _tile_attributes(self):
        if self.tile_settings is not None:
            self.tile_settings.check_attributes({c.name for c in self.attributes})
        return self


class CrosswalkCreate(StrictInput):
    """A `crosswalk` dataset: links the series of two timeseries datasets' series
    tables (`left_key` -> `right_key`), plus optional extra columns."""

    type: Literal["crosswalk"]
    name: str = Field(
        pattern=PROJECT_NAME_PATTERN, description="Unique within the project"
    )
    description: str | None = Field(default=None, max_length=2000)
    source: str | None = Field(default=None, max_length=2000)
    left: str = Field(
        pattern=DATASET_REF_PATTERN,
        description="A timeseries dataset (`<name>` or `public.<name>`): left side",
    )
    right: str = Field(
        pattern=DATASET_REF_PATTERN,
        description="A timeseries dataset (`<name>` or `public.<name>`): right side",
    )
    extra_columns: list[DatasetColumn] = Field(
        default_factory=list,
        max_length=100,
        description="e.g. weight (float64) for many-to-one aggregation",
    )

    @field_validator("extra_columns")
    @classmethod
    def _extra_columns(cls, columns: list[DatasetColumn]):
        for col in columns:
            if col.name.lower() in CROSSWALK_COLUMNS:
                raise ValueError(f"'{col.name}' is a crosswalk column")
        return _unique_names(columns)


DerivedKind = Literal["climatology", "percentiles", "naive_scale"]


class DerivedCreate(StrictInput):
    """A dataset derived from an observed timeseries, per its series (ADR-0019):
    `climatology` (mean per day of year and hour), `percentiles` (values at fixed
    percentiles of the record) or `naive_scale` (MASE's scale per lag). Its columns
    are fixed by its type; it takes the observed dataset's variable and unit. A build
    flow fills it (or replaces it) in one commit."""

    type: DerivedKind
    name: str = Field(
        pattern=PROJECT_NAME_PATTERN, description="Unique within the project"
    )
    description: str | None = Field(default=None, max_length=2000)
    observed: str = Field(
        pattern=DATASET_REF_PATTERN,
        description="The observed timeseries it's built from (`<name>` or "
        "`public.<name>`)",
    )


class WeightsCreate(StrictInput):
    """A `weights` dataset: a layer's coverage weights on a grid, one row per polygon
    and grid cell it covers (`fraction_covered`, 0 to 1), for mean areal values. One
    per (grid, layer); a build fills it, or replaces it whole or some polygons' rows
    (mode=overwrite with a location_key filter), in one commit."""

    type: Literal["weights"]
    name: str = Field(
        pattern=PROJECT_NAME_PATTERN, description="Unique within the project"
    )
    description: str | None = Field(default=None, max_length=2000)
    layer: str = Field(
        pattern=DATASET_REF_PATTERN,
        description="The layer whose polygons it weights (`<name>` or `public.<name>`)",
    )
    grid_name: str = Field(
        pattern=PROJECT_NAME_PATTERN,
        description="The grid its rows and columns index (e.g. `nwm30_conus_forcing`)",
    )
    weights_method: str = Field(
        pattern=PROJECT_NAME_PATTERN,
        description="How the weights are computed (e.g. `exactextract_coverage`); "
        "another method means new weights",
    )


def _dataset_type(value) -> str:
    if isinstance(value, dict):
        return value.get("type", "table")
    return getattr(value, "type", "table")


DatasetRegistration = Annotated[
    Annotated[DatasetCreate, Tag("table")]
    | Annotated[TimeseriesCreate, Tag("timeseries")]
    | Annotated[LayerCreate, Tag("layer")]
    | Annotated[CrosswalkCreate, Tag("crosswalk")]
    | Annotated[DerivedCreate, Tag("climatology")]
    | Annotated[DerivedCreate, Tag("percentiles")]
    | Annotated[DerivedCreate, Tag("naive_scale")]
    | Annotated[WeightsCreate, Tag("weights")],
    Discriminator(_dataset_type),
]


class TimeseriesOut(BaseModel):
    """A timeseries dataset's dataset-level metadata."""

    role: TimeseriesRole
    variable: str
    unit: str
    statistic: Statistic
    period: str
    optional_columns: list[OptionalColumn]
    series_table: str
    location_layer: str | None = None
    time_partition: TimePartition
    source: str | None = None
    inventory: str | None = Field(
        default=None,
        description="Its series inventory (system projects; ADR-0023): what it holds, "
        "per series and month",
    )


class LayerTilesOut(BaseModel):
    """A layer's vector tiles (ADR-0026): the archive its latest build wrote."""

    snapshot_id: int = Field(
        description="The layer table's snapshot they were built from"
    )
    features: int
    bytes: int
    built_at: datetime
    kind: Literal["point", "line", "polygon"] | None = Field(
        default=None,
        description="The features' geometry (mixed: the widest); null for tiles built "
        "before it was recorded. The archive's one layer is named after the dataset.",
    )


class LayerOut(BaseModel):
    """A layer's dataset-level metadata."""

    source: str | None = None
    tiles: LayerTilesOut | None = Field(
        default=None,
        description="Its vector tiles, once built (GET .../tiles.pmtiles serves them)",
    )
    tile_settings: TileSettings | None = Field(
        default=None, description="How its vector tiles are built (null: by geometry)"
    )


class TilesBuildOut(BaseModel):
    """A build of a layer's vector tiles: a job writing one PMTiles archive."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    status: str = Field(description="queued | running | succeeded | failed | cancelled")
    snapshot_id: int | None = Field(
        default=None, description="The layer table's snapshot built from (once built)"
    )
    features: int | None = None
    bytes: int | None = None
    error: str | None = None
    created_at: datetime
    finished_at: datetime | None = None
    current: bool | None = Field(
        default=None,
        description="Whether it's of the table's current snapshot (null: not built)",
    )


class CrosswalkOut(BaseModel):
    """A crosswalk's dataset-level metadata."""

    left: str = Field(description="The left timeseries dataset")
    right: str = Field(description="The right timeseries dataset")
    left_series_table: str = Field(description="Where left keys are series keys")
    right_series_table: str = Field(description="Where right keys are series keys")
    source: str | None = None


class DerivedOut(BaseModel):
    """A derived dataset's dataset-level metadata (it's read as `auxiliary`)."""

    observed: str = Field(description="The observed timeseries it's built from")
    variable: str
    unit: str


class InventoryOut(BaseModel):
    """A series inventory's dataset-level metadata (ADR-0023)."""

    timeseries: str = Field(description="The timeseries it describes")


class WeightsOut(BaseModel):
    """A weights dataset's dataset-level metadata."""

    layer: str = Field(description="The layer whose polygons it weights")
    grid_name: str = Field(description="The grid its rows and columns index")
    weights_method: str = Field(description="How the weights are computed")


class MeanArealOut(BaseModel):
    """Where a timeseries of mean areal values comes from (ADR-0021): recorded by its
    first mean areal run; later runs must match it."""

    repo: str = Field(description="The registered repo its values are averaged from")
    variable: str = Field(description="The repo variable averaged")
    grid_name: str = Field(description="The repo's grid")


class DatasetUpdate(StrictInput):
    description: str | None = Field(default=None, max_length=2000)
    tile_settings: TileSettings | None = Field(
        default=None,
        description="A layer's tile settings (null: by geometry). The next build uses "
        "them: `PUT …/tiles?force=true` rebuilds now",
    )


class DatasetOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    name: str
    kind: str = Field(
        description="table | timeseries | series | layer | crosswalk | climatology "
        "| percentiles | naive_scale | inventory | weights"
    )
    description: str | None
    columns: list[DatasetColumn]
    key_columns: list[str] | None
    timeseries: TimeseriesOut | None = Field(
        default=None, description="For a timeseries dataset: its metadata"
    )
    layer: LayerOut | None = Field(
        default=None, description="For a layer: its metadata"
    )
    crosswalk: CrosswalkOut | None = Field(
        default=None, description="For a crosswalk: its metadata"
    )
    derived: DerivedOut | None = Field(
        default=None,
        description="For a climatology, percentiles or naive_scale: its metadata",
    )
    inventory: InventoryOut | None = Field(
        default=None, description="For a series inventory: its metadata"
    )
    weights: WeightsOut | None = Field(
        default=None, description="For a weights dataset: its metadata"
    )
    mean_areal: MeanArealOut | None = Field(
        default=None,
        description="For a timeseries of mean areal values: the source its runs average",
    )
    table: str = Field(
        validation_alias="table_identifier",
        description="The Iceberg table: <project namespace>.<dataset name>",
    )
    created_by: str | None
    created_by_name: str | None = Field(
        default=None, description="Who registered it, by name (username, else email)"
    )
    created_at: datetime

    @model_validator(mode="before")
    @classmethod
    def _metadata(cls, data: Any) -> Any:
        """A typed dataset's properties, under its kind."""
        if isinstance(data, dict):
            return data
        out = {
            name: getattr(data, name)
            for name in ("name", "kind", "description", "columns", "key_columns",
                         "table_identifier", "created_by", "created_at")
        }  # fmt: skip
        if data.kind in ("timeseries", "layer", "crosswalk", "inventory", "weights"):
            out[data.kind] = data.properties or {}
            if data.kind == "timeseries":
                out["mean_areal"] = (data.properties or {}).get("mean_areal")
        elif data.kind in ("climatology", "percentiles", "naive_scale"):
            out["derived"] = data.properties or {}
        return out


class WriteOut(BaseModel):
    """Lineage for one write through the API."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    mode: str
    filter: str | None
    rows: int
    unit: str | None = Field(
        default=None,
        description="Timeseries: the unit the values arrived in (stored canonical)",
    )
    series_added: int | None = Field(
        default=None, description="Timeseries: new series keys this write added"
    )
    notes: list[str] | None = Field(
        default=None,
        description=(
            "What was written but may be wrong, e.g. crosswalk keys or location keys "
            "not found where they point"
        ),
    )
    months: list[str] | None = Field(
        default=None,
        description=(
            "Timeseries: the months (YYYY-MM, UTC) of value_time the rows touched "
            "(null for an overwrite: rows anywhere may be gone)"
        ),
    )
    snapshot_id: str | None = Field(
        description="The Iceberg snapshot this write produced (a string: 64-bit id)"
    )
    written_by: str
    written_by_name: str | None = Field(
        default=None, description="Who wrote it, by name (username, else email)"
    )
    written_at: datetime

    @field_validator("snapshot_id", mode="before")
    @classmethod
    def _snapshot_as_string(cls, value):
        return None if value is None else str(value)


#: The OpenAPI component an evaluation spec is described by (teehr-core's schema,
#: added by ``src.main``).
SPEC_SCHEMA = "EvaluationSpec"
#: An evaluation spec, as JSON: kept as given (the API checks it by planning it),
#: documented as teehr-core's schema so clients can type it.
SpecJson = Annotated[
    dict[str, Any],
    # (In allOf: pydantic resolves a bare $ref beside a description itself.)
    WithJsonSchema({"allOf": [{"$ref": f"#/components/schemas/{SPEC_SCHEMA}"}]}),
]


class DistinctOut(BaseModel):
    """The distinct combinations of some columns among the rows a filter keeps, each
    with how many rows have it, in ascending order (nulls last)."""

    columns: list[str] = Field(description="The columns, in the order asked")
    values: list[list[Any]] = Field(
        description="Each combination: one value per column, in `columns` order"
    )
    counts: list[int] = Field(description="Rows with each combination")
    snapshot_id: int | None = Field(description="The snapshot read")


class TimeRangeOut(BaseModel):
    first: datetime | None = Field(description="The earliest value (null: none)")
    last: datetime | None = Field(description="The latest value (null: none)")


class PartitionRowsOut(BaseModel):
    partition: str = Field(description="`2025-03` (by month) or `2025` (by year)")
    rows: int


class CoverageOut(BaseModel):
    """What a dataset's table holds, from its metadata alone (no data is read): quick
    for any size of table."""

    snapshot_id: int | None = Field(
        description="The snapshot described (null: no data)"
    )
    updated_at: datetime | None = Field(description="When that snapshot was committed")
    rows: int
    files: int = Field(description="Data files")
    bytes: int = Field(description="The data files' total size")
    time_ranges: dict[str, TimeRangeOut] = Field(
        description="Each timestamp column's first and last value (e.g. value_time)"
    )
    partitions: list[PartitionRowsOut] = Field(
        description="Rows per time partition, in order (none when the table isn't "
        "partitioned by time)"
    )


class DataPageOut(BaseModel):
    """A page of rows (JSON). Arrow and Parquet pages carry ``next_cursor`` and
    ``total`` in the ``X-Next-Cursor`` and ``X-Total-Rows`` headers instead."""

    rows: list[dict]
    next_cursor: str | None = Field(
        description="Pass as `cursor` for the next page; null on the last page"
    )
    total: int | None = Field(
        default=None, description="Rows matching the filter (only with count=true)"
    )


# --- domains ----------------------------------------------------------------

# UCUM symbols: printable ASCII, no spaces (e.g. m3/s, [cft_i]/s, Cel).
UNIT_SYMBOL_PATTERN = r"^[!-~]{1,64}$"
# A unit's other spellings: any printable text, spaces inside allowed (CF's "m3 s-1",
# "°C"), none at either end.
UNIT_ALIAS_PATTERN = r"^[^\s\x00-\x1f\x7f]([^\x00-\x1f\x7f]{0,62}[^\s\x00-\x1f\x7f])?$"
SLUG_PATTERN = r"^[a-z][a-z0-9_]{0,59}$"
# ISO 8601 durations with fixed parts only (P1D, PT1H, PT15M, P1Y2M).
DURATION_PATTERN = r"^P(\d+Y)?(\d+M)?(\d+W)?(\d+D)?(T(\d+H)?(\d+M)?(\d+S)?)?$"
MONTH_DAY_PATTERN = r"^--(0[1-9]|1[0-2])-(0[1-9]|[12]\d|3[01])$"
_DAYS_IN_MONTH = (31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)


class DomainScope(StrictInput):
    project: str | None = Field(
        default=None,
        pattern=PROJECT_NAME_PATTERN,
        description="The project the row belongs to; omit for a public row",
    )


class UnitCreate(DomainScope):
    symbol: str = Field(pattern=UNIT_SYMBOL_PATTERN, description="UCUM symbol")
    dimension: str = Field(pattern=SLUG_PATTERN, description="e.g. volume_flow")
    to_si: float = Field(gt=0, description="si = value * to_si + offset")
    offset: float = 0.0
    description: str | None = Field(default=None, max_length=1000)
    label: str | None = Field(
        default=None, max_length=32, description="How to show it, e.g. ft³/s, °C"
    )
    aliases: list[Annotated[str, Field(pattern=UNIT_ALIAS_PATTERN)]] = Field(
        default_factory=list,
        max_length=20,
        description=(
            "Other spellings accepted wherever a unit is given (e.g. CF's ft3 s-1, "
            "cfs); stored and returned as the symbol"
        ),
    )


class UnitOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    symbol: str
    dimension: str
    to_si: float
    offset: float
    description: str | None
    label: str | None = Field(
        default=None, description="How to show it (null: the symbol), e.g. ft³/s"
    )
    aliases: list[str] = Field(
        default_factory=list,
        description="Other spellings accepted for it, e.g. CF's (ft3 s-1)",
    )
    project: str | None = Field(description="null for a public row")

    @field_validator("aliases", mode="before")
    @classmethod
    def _no_aliases(cls, value):
        return value or []


PeriodForm = Literal["instant", "duration", "calendar", "absolute"]


class PeriodCreate(DomainScope):
    """A period (ADR-0012). A row fills exactly the fields its form uses:
    `duration` takes `length` and `value_time_at`; `calendar` takes `start` and
    `end`; `instant` and `absolute` take neither."""

    name: str = Field(pattern=SLUG_PATTERN)
    form: PeriodForm
    length: str | None = Field(
        default=None, pattern=DURATION_PATTERN, description="ISO 8601, e.g. PT1H"
    )
    value_time_at: Literal["start", "end"] | None = None
    start: str | None = Field(
        default=None, pattern=MONTH_DAY_PATTERN, description="--MM-DD, inclusive"
    )
    end: str | None = Field(
        default=None, pattern=MONTH_DAY_PATTERN, description="--MM-DD, inclusive"
    )
    description: str | None = Field(default=None, max_length=1000)

    @field_validator("length")
    @classmethod
    def _has_a_part(cls, value: str | None):
        if value is not None and (value == "P" or value.endswith("T")):
            raise ValueError(f"{value} is not a duration")
        return value

    @field_validator("start", "end")
    @classmethod
    def _day_exists(cls, value: str | None):
        if value is not None:
            month, day = int(value[2:4]), int(value[5:7])
            if day > _DAYS_IN_MONTH[month - 1]:
                raise ValueError(f"{value} is not a day of the year")
        return value

    @model_validator(mode="after")
    def _fields_for_form(self):
        uses = {
            "instant": set(),
            "absolute": set(),
            "duration": {"length", "value_time_at"},
            "calendar": {"start", "end"},
        }[self.form]
        for field in ("length", "value_time_at", "start", "end"):
            given = getattr(self, field) is not None
            if field in uses and not given:
                raise ValueError(f"a {self.form} period needs {field}")
            if field not in uses and given:
                raise ValueError(f"a {self.form} period doesn't take {field}")
        return self


class PeriodOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    name: str
    form: PeriodForm
    length: str | None
    value_time_at: str | None
    start: str | None
    end: str | None
    description: str | None
    project: str | None = Field(description="null for a public row")


class VariableCreate(DomainScope):
    name: str = Field(pattern=SLUG_PATTERN)
    canonical_unit: str = Field(
        pattern=UNIT_SYMBOL_PATTERN,
        description="A registered unit; values of this variable are stored in it",
    )
    description: str | None = Field(default=None, max_length=1000)


class VariableOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    name: str
    canonical_unit: str
    description: str | None
    project: str | None = Field(description="null for a public row")


# --- uploads ------------------------------------------------------------------


class UploadCreate(StrictInput):
    filename: str = Field(
        min_length=1, max_length=255, pattern=r"^[^/\\]+$", description="No paths"
    )
    format: Literal["csv", "parquet", "geojson", "shapefile", "geopackage"] | None = (
        Field(
            default=None,
            description=(
                "Default: from the file name's extension (.csv, .parquet, .geojson, "
                ".zip for a zipped Shapefile, .gpkg)"
            ),
        )
    )
    kind: Literal["timeseries", "layer", "crosswalk"] = Field(
        description=(
            "What the file holds. timeseries and crosswalk: csv or parquet; layer: "
            "any format (csv with longitude/latitude or WKT)"
        )
    )


class UploadOut(BaseModel):
    """An upload: its file, what inspecting found, and its load's outcome."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    filename: str
    format: str
    kind: str
    status: str = Field(
        description=(
            "awaiting_file | inspected | queued | running | succeeded | failed | cancelled"
        )
    )
    size_bytes: int | None
    preview: dict | None = Field(
        description=(
            "From inspect: columns, sample rows, row count (when known), the proposed "
            "mapping and dataset, what's still needed, notes, and an ingest body "
            "to edit (replace its <...> placeholders)"
        )
    )
    mapping: dict | None
    dataset: dict | None
    rows_done: int
    result: dict | None
    problems: list[str] | None
    error: str | None
    created_by: str
    created_by_name: str | None = Field(
        default=None, description="Who uploaded it, by name (username, else email)"
    )
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    upload_url: str | None = Field(
        default=None, description="Only when created: PUT the file here"
    )
    upload_url_expires_at: datetime | None = None


class AttributeMapping(StrictInput):
    """A file column kept as a layer attribute."""

    column: str = Field(description="The file's column")
    name: str | None = Field(
        default=None,
        pattern=COLUMN_NAME_PATTERN,
        description="The attribute's name (default: the column's, made valid)",
    )
    type: ColumnType | None = Field(
        default=None, description="Default: what inspect proposed"
    )


class IngestMapping(StrictInput):
    """Changes to the mapping inspect proposed (a field left out keeps it)."""

    series_key: str | None = Field(default=None, description="Column with series keys")
    series_key_value: str | None = Field(
        default=None, max_length=255, description="One series key for every row"
    )
    value_time: str | None = None
    value: str | None = None
    reference_time: str | None = None
    member: str | None = None
    quantile: str | None = None
    approval_status: str | None = None
    qualifier: str | None = None
    location_key: str | None = Field(
        default=None,
        description=(
            "Column with each series' location key in the dataset's layer (may be "
            "the series key column)"
        ),
    )
    timezone: str | None = Field(
        default=None,
        max_length=64,
        description="IANA zone of times without an offset, e.g. America/Denver",
    )
    layout: Literal["long", "wide"] | None = Field(
        default=None,
        description=(
            "long: one row per value (series_key, value columns); wide: one value "
            "column per series (series_columns), named by its series key"
        ),
    )
    series_columns: list[str] | None = Field(
        default=None, max_length=10_000, description="Wide: the value columns"
    )
    time_format: str | None = Field(
        default=None,
        max_length=100,
        description="strptime format for times stored as text that aren't ISO 8601",
    )
    # Layers
    name: str | None = Field(default=None, description="Layer: column with names")
    geometry: str | None = Field(
        default=None, description="Layer: column with WKB or WKT geometry"
    )
    longitude: str | None = Field(default=None, description="Layer: point x column")
    latitude: str | None = Field(default=None, description="Layer: point y column")
    crs: str | None = Field(
        default=None,
        max_length=2000,
        description=(
            "Layer: the file's coordinate system (e.g. EPSG:26918), when it doesn't "
            "say; reprojected to EPSG:4326 on load"
        ),
    )
    source_layer: str | None = Field(
        default=None, max_length=255, description="Layer: which layer of a GeoPackage"
    )
    attributes: list[AttributeMapping] | None = Field(
        default=None,
        max_length=200,
        description="Layer: the columns to keep as attributes (default: all others)",
    )
    # Crosswalks
    left_key: str | None = Field(default=None, description="Crosswalk: left keys")
    right_key: str | None = Field(default=None, description="Crosswalk: right keys")


class IngestDataset(StrictInput):
    """The dataset to load into: an existing one, or a new one."""

    name: str | None = Field(
        default=None, pattern=PROJECT_NAME_PATTERN, description="Default: proposed"
    )
    unit: str | None = Field(
        default=None,
        pattern=UNIT_SYMBOL_PATTERN,
        description="Timeseries: the unit of the file's values (UCUM); converted",
    )
    role: TimeseriesRole | None = Field(default=None, description="New datasets")
    variable: str | None = Field(default=None, description="New datasets")
    statistic: Statistic | None = Field(default=None, description="New datasets")
    period: str | None = None
    description: str | None = Field(default=None, max_length=2000)
    source: str | None = Field(default=None, max_length=2000)
    location_layer: str | None = Field(default=None, pattern=DATASET_REF_PATTERN)
    time_partition: TimePartition = "month"
    left: str | None = Field(
        default=None, pattern=DATASET_REF_PATTERN, description="New crosswalks"
    )
    right: str | None = Field(
        default=None, pattern=DATASET_REF_PATTERN, description="New crosswalks"
    )


_PLACEHOLDER = re.compile(r"^<.*>$", re.DOTALL)


class IngestRequest(StrictInput):
    dataset: IngestDataset
    mapping: IngestMapping = Field(default_factory=IngestMapping)

    @model_validator(mode="before")
    @classmethod
    def _no_placeholders(cls, data: Any) -> Any:
        """Refuse the ``<...>`` placeholders from inspect's ``ingest`` body."""
        if isinstance(data, dict):
            left = [
                f"{part}.{key}"
                for part in ("dataset", "mapping")
                if isinstance(data.get(part), dict)
                for key, value in data[part].items()
                if isinstance(value, str) and _PLACEHOLDER.match(value)
            ]
            if left:
                raise ValueError(f"replace the placeholders: {', '.join(left)}")
        return data


# --- job logs -----------------------------------------------------------------


class LogLineOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int = Field(description="Pass as `after` to read the lines that follow")
    at: datetime
    level: str
    pod: str | None = Field(description="The job's pod that logged it")
    message: str


class LogsOut(BaseModel):
    lines: list[LogLineOut]
    ended: bool = Field(
        description="The run or load has ended: once read past, no more lines will come"
    )


# --- metrics --------------------------------------------------------------------


class MetricOut(BaseModel):
    name: str = Field(description="The canonical name results are labelled with")
    aliases: list[str]
    family: str
    description: str = Field(description="Its definition")
    formula: str | None = Field(
        default=None,
        description="Its definition as LaTeX math (symbols as in teehr-core's "
        "docs/metrics.md); null if it has none",
    )
    parameters: list[str] = Field(description="The spec options it takes")
    required: list[str] = Field(description="Of those, the ones it needs")
    reads: list[str] = Field(
        description="Pair columns it reads besides the paired values (value_time, quantile)"
    )
    output: str = Field(description="float, int or timestamp")
    unit: str = Field(
        description="How its result follows the evaluation unit: value, sum, difference, "
        "difference2 (squared), invariant (none), ratio, time"
    )
    merges: bool = Field(
        description="Whether it can be computed from merged state, so runs can be "
        "incremental"
    )
    available: bool = Field(description="Whether TEEHR can run it today")
    note: str | None = Field(default=None, description="Why not, when it can't")
