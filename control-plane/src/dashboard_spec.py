"""Dashboard specs, version 1: variables, panels and their sources, a 12-column grid.

The same spec as VeriRace's dashboards (interface parity, ADR-0011), so a dashboard
written for either loads in the other. Not yet here: ``frozen`` (freezing and public
links come later), so a spec that has it is refused.

Strings may refer to dashboard variables as ``$name``, in filters, encodings and
titles; the viewer's choice is substituted when the dashboard is drawn.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Iterator, Mapping
from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from teehr_core.durations import DURATION_PATTERN
from teehr_core.spec.models import canonical_column

#: A reference to a dashboard variable inside a string.
VARIABLE = re.compile(r"\$([A-Za-z_][A-Za-z0-9_]*)")
#: The grid's width in columns.
COLUMNS = 12

Name = Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$", max_length=64)


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)


#: A bound: a number, or a variable that holds one (``$min``).
Bound = float | Annotated[str, Field(pattern=r"^\$[A-Za-z_][A-Za-z0-9_]*$")]


class Bounds(_Model):
    """A range a column's numbers must fall in, inclusive (e.g. ``{min: -10}``).

    Rows whose value is outside it, or isn't a number, are left out.
    """

    min: Bound | None = None
    max: Bound | None = None

    @model_validator(mode="after")
    def _some_bound(self) -> Bounds:
        if self.min is None and self.max is None:
            raise ValueError("a range needs min, max or both")
        lo, hi = self.min, self.max
        if isinstance(lo, float) and isinstance(hi, float) and lo > hi:
            raise ValueError(f"min ({lo:g}) is above max ({hi:g})")
        return self


#: Filters on result columns: one value, any of several (a multi-select), or a range.
Where = dict[str, str | list[str] | Bounds]


def _canonical(value: Any) -> Any:
    """Result column names (a string, a list, or a dict's keys) with aliases resolved:
    ``kge`` is ``kling_gupta_efficiency``."""
    if isinstance(value, str):
        return canonical_column(value)
    if isinstance(value, list):
        return [_canonical(v) for v in value]
    if isinstance(value, dict):
        return {canonical_column(k): v for k, v in value.items()}
    return value


def variables_in(value: Any) -> Iterator[str]:
    """Names of the variables ``value`` refers to, in strings nested anywhere in it."""
    if isinstance(value, str):
        yield from VARIABLE.findall(value)
    elif isinstance(value, dict):
        for k, v in value.items():
            yield from variables_in(k)
            yield from variables_in(v)
    elif isinstance(value, list | tuple):
        for v in value:
            yield from variables_in(v)


class VariableFrom(_Model):
    """A variable's options: the distinct values of a column in an evaluation's
    results."""

    evaluation: str = Field(
        description="A saved evaluation in the dashboard's project."
    )
    column: str = Field(description="A column of its results, e.g. primary_series_key.")
    where: Where = Field(
        default_factory=dict,
        description="Only rows matching these filters; may refer to earlier variables "
        "(e.g. {rfc: $rfc}), so options cascade.",
    )

    _columns = field_validator("column", "where")(_canonical)


class Variable(_Model):
    """A dashboard-wide choice that panels refer to as ``$name``."""

    label: str | None = None
    from_: VariableFrom | None = Field(default=None, alias="from")
    options: list[str] | None = Field(default=None, min_length=1)
    default: str | list[str] | None = Field(
        default=None, description="The first choice; the first option when omitted."
    )
    multi: bool = Field(default=False, description="Allow choosing several values.")

    # Options may be metric columns (a metric picker): an alias names its column.
    _columns = field_validator("options", "default")(_canonical)

    @model_validator(mode="after")
    def _one_source(self) -> Variable:
        if (self.from_ is None) == (self.options is None):
            raise ValueError("a variable needs exactly one of 'from' or 'options'")
        if isinstance(self.default, list) and not self.multi:
            raise ValueError("a list default needs multi: true")
        if self.options is not None and self.default is not None:
            chosen = self.default if isinstance(self.default, list) else [self.default]
            missing = [d for d in chosen if d not in self.options]
            if missing:
                raise ValueError(f"default {missing} isn't among the options")
        return self


class EvaluationSource(_Model):
    """Rows from a saved evaluation's results (its last aggregation stage)."""

    evaluation: str = Field(
        description="A saved evaluation in the dashboard's project."
    )
    run: uuid.UUID | None = Field(
        default=None,
        description="Show this run's results; without it, the evaluation's latest "
        "succeeded run, so new runs refresh the panel.",
    )


class Values(_Model):
    """Time series values of one series, with its matching series in other
    datasets."""

    primary: str | None = Field(
        default=None,
        description="The primary dataset, usually observations (the project's, or "
        "public.<name>).",
    )
    secondary: list[str] = Field(
        default_factory=list, description="Datasets drawn with the primary series."
    )
    relation: str | None = Field(
        default=None,
        description="A crosswalk dataset mapping the primary series (left_key) to "
        "secondary series (right_key).",
    )
    on_attribute: str | None = Field(
        default=None,
        description="A series attribute shared by the primary and secondary series.",
    )
    series: str = Field(
        description="A series key (of the primary dataset when there is one), or a "
        "variable such as $gage."
    )
    period: str | None = Field(
        default=None,
        pattern=DURATION_PATTERN,
        description="The span before the latest value, e.g. P30D. Or give start and "
        "end.",
    )
    start: datetime | None = None
    end: datetime | None = None
    issues: int = Field(
        default=1,
        ge=1,
        le=20,
        description="Forecasts: how many of the latest issues to draw.",
    )

    @field_validator("secondary", mode="before")
    @classmethod
    def _single_to_list(cls, v: Any) -> Any:
        return [v] if isinstance(v, str) else v

    @model_validator(mode="after")
    def _consistent(self) -> Values:
        if self.primary is None and not self.secondary:
            raise ValueError("values need a primary or a secondary dataset")
        if self.relation is not None and self.on_attribute is not None:
            raise ValueError("give at most one of 'relation' or 'on_attribute'")
        matched = self.relation is not None or self.on_attribute is not None
        if matched and (self.primary is None or not self.secondary):
            raise ValueError("matching series needs a primary and a secondary dataset")
        if self.period is not None and (self.start is not None or self.end is not None):
            raise ValueError("give 'period' or 'start'/'end', not both")
        return self


class ValuesSource(_Model):
    """Rows of time series values (a hydrograph)."""

    values: Values


class Layout(_Model):
    """A panel's place on the grid: column ``x`` and row ``y``, ``w`` wide, ``h``
    tall."""

    x: int = Field(ge=0, lt=COLUMNS)
    y: int = Field(ge=0)
    w: int = Field(ge=1, le=COLUMNS)
    h: int = Field(ge=1, le=40)

    @model_validator(mode="after")
    def _fits(self) -> Layout:
        if self.x + self.w > COLUMNS:
            raise ValueError(
                f"x + w is {self.x + self.w}; the grid is {COLUMNS} columns wide"
            )
        return self

    def overlaps(self, other: Layout) -> bool:
        """Whether the two panels share a cell."""
        return (
            self.x < other.x + other.w
            and other.x < self.x + self.w
            and self.y < other.y + other.h
            and other.y < self.y + self.h
        )


class StatValue(_Model):
    """A ``stat`` panel's number: one column reduced over the rows."""

    column: str
    reduce: Literal["median", "mean", "min", "max", "sum", "count", "first"] = "median"
    over: list[str] | None = Field(
        default=None,
        description=(
            "The grouping columns the number pools (default: primary_series_key, when "
            "the results have it). Any other grouping that varies is chosen on the "
            "panel, never pooled."
        ),
    )

    _columns = field_validator("column")(_canonical)


PanelType = Literal["line", "bar", "scatter", "cdf", "map", "table", "stat", "text"]


class Panel(_Model):
    """One view on the dashboard."""

    id: str = Name
    type: PanelType
    title: str | None = None
    source: EvaluationSource | ValuesSource | None = None
    where: Where = Field(
        default_factory=dict,
        description="Only rows matching these filters: column: value (or a list of "
        "values), or column: {min, max} for a range, e.g. {kge: {min: -10}} to leave "
        "out outliers.",
    )
    x: str | None = Field(default=None, description="The column across.")
    y: str | list[str] | None = Field(default=None, description="The column(s) up.")
    series: str | None = Field(
        default=None, description="A column whose values are lines."
    )
    color: str | None = Field(
        default=None, description="map: the column that colors places."
    )
    select: str | None = Field(
        default=None,
        pattern=r"^\$[A-Za-z_][A-Za-z0-9_]*$",
        description=(
            "map: a variable ($gage) that clicking a place sets to its key, so the map "
            "chooses the place other panels show."
        ),
    )
    over: list[str] | None = Field(
        default=None,
        description=(
            "cdf: the grouping columns each curve pools (default: primary_series_key, "
            "when the results have it). Any other grouping that varies is chosen on "
            "the panel."
        ),
    )
    interval: bool = Field(
        default=True,
        description="Draw a metric's bootstrap quantiles (<metric>_q*) as a band.",
    )
    range_boxes: bool = Field(
        default=False,
        description="cdf or map: 'from' and 'to' boxes that leave out the metric's "
        "values past them while viewing.",
    )
    range_slider: bool = Field(
        default=False,
        description="cdf or map: a slider for the same range, its positions the "
        "values' percentiles (so a long tail takes little of it).",
    )
    value: StatValue | None = None
    columns: list[str] | None = Field(
        default=None, description="table: the columns, in order."
    )
    sort: dict[str, Literal["asc", "desc"]] | None = None
    limit: int | None = Field(default=None, ge=1)
    text: str | None = Field(default=None, description="text: Markdown.")
    unit: str | None = Field(
        default=None, description="Show values in this unit (default: the dashboard's)."
    )
    layout: Layout

    _columns = field_validator("where", "x", "y", "series", "color", "columns", "sort")(
        _canonical
    )

    @model_validator(mode="after")
    def _by_type(self) -> Panel:
        if self.select is not None and self.type != "map":
            raise ValueError("only a map panel has 'select'")
        if self.type not in ("cdf", "map"):
            for name in ("range_boxes", "range_slider"):
                if getattr(self, name):
                    raise ValueError(f"only a cdf or map panel has '{name}'")
        if self.over is not None and self.type != "cdf":
            raise ValueError(
                "only a cdf panel has 'over' (a stat panel's is in its 'value')"
            )
        if self.type == "text":
            if self.text is None or self.source is not None:
                raise ValueError("a text panel has 'text' and no 'source'")
            return self
        if self.source is None:
            raise ValueError(f"a {self.type} panel needs a 'source'")
        if self.type == "stat" and self.value is None:
            raise ValueError("a stat panel needs 'value'")
        if self.type in ("map", "bar", "stat", "cdf") and isinstance(
            self.source, ValuesSource
        ):
            raise ValueError(
                f"a {self.type} panel shows an evaluation's results, not values"
            )
        return self


class DashboardSpec(_Model):
    """A dashboard: variables, and panels laid out on a 12-column grid."""

    version: Literal[1] = 1
    title: str = Field(min_length=1, max_length=200)
    description: str | None = None
    unit: str | None = Field(
        default=None, description="Panels' unit unless they give one."
    )
    variables: dict[str, Variable] = Field(default_factory=dict)
    panels: list[Panel] = Field(default_factory=list)

    @field_validator("variables")
    @classmethod
    def _names(cls, v: dict[str, Variable]) -> dict[str, Variable]:
        bad = [k for k in v if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", k)]
        if bad:
            raise ValueError(f"variable names are letters, digits and _: {bad}")
        return v

    @model_validator(mode="after")
    def _references(self) -> DashboardSpec:
        ids = [p.id for p in self.panels]
        repeated = sorted({i for i in ids if ids.count(i) > 1})
        if repeated:
            raise ValueError(f"panel ids must be unique: {repeated}")
        defined: list[str] = []
        for name, var in self.variables.items():  # options cascade from earlier ones
            if var.from_ is not None:
                later = [
                    v for v in variables_in(var.from_.model_dump()) if v not in defined
                ]
                if later:
                    raise ValueError(
                        f"variable {name!r} refers to {sorted(set(later))}, which must "
                        "be defined before it"
                    )
            defined.append(name)
        for panel in self.panels:
            used = set(variables_in(panel.model_dump(mode="json")))
            unknown = sorted(used - set(defined))
            if unknown:
                raise ValueError(
                    f"panel {panel.id!r} refers to undefined variables {unknown}"
                )
        for i, a in enumerate(self.panels):
            for b in self.panels[i + 1 :]:
                if a.layout.overlaps(b.layout):
                    raise ValueError(f"panels {a.id!r} and {b.id!r} overlap")
        return self

    def evaluations(self) -> set[str]:
        """Names of the saved evaluations the dashboard reads."""
        names = {
            v.from_.evaluation for v in self.variables.values() if v.from_ is not None
        }
        names |= {
            p.source.evaluation
            for p in self.panels
            if isinstance(p.source, EvaluationSource)
        }
        return names


def load_dashboard(source: DashboardSpec | Mapping[str, Any]) -> DashboardSpec:
    """Load a dashboard spec from a model or a mapping (raises pydantic's
    ``ValidationError``)."""
    if isinstance(source, DashboardSpec):
        return source
    return DashboardSpec.model_validate(source)


def stored_dashboard(raw: Mapping[str, Any]) -> DashboardSpec | None:
    """A stored spec, or None if it no longer validates (saved before a breaking
    change: pages that list or link it keep working, and it can be saved again)."""
    try:
        return DashboardSpec.model_validate(raw)
    except ValueError:
        return None


def referenced_evaluations(raw: Any) -> set[str]:
    """Names of the evaluations a stored spec reads, found without validating it."""
    found: set[str] = set()
    if isinstance(raw, Mapping):
        for key, value in raw.items():
            if key == "evaluation" and isinstance(value, str):
                found.add(value)
            else:
                found |= referenced_evaluations(value)
    elif isinstance(raw, list):
        for item in raw:
            found |= referenced_evaluations(item)
    return found


def dashboard_schema() -> dict[str, Any]:
    """The JSON Schema of dashboard specs (version 1)."""
    return DashboardSpec.model_json_schema(by_alias=True)
