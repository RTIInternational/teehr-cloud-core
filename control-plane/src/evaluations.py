"""Evaluation specs against a project's datasets (Phase 5): resolve, check, plan.

A spec (teehr-shared-eval-spec, ``spec/``) names datasets as ``<name>`` (this
project) or ``public.<name>``. Planning resolves every name to its dataset, builds
teehr-core's engine catalog from the datasets' metadata (role, variable, unit,
statistic, period; tables with their declared columns and no rows), and runs the
engine's planner, which checks everything that doesn't need the data: roles, units
and their conversions, periods, the pairing relation, fields and metrics.

A run plans again with the data (per-series periods, field labels); this is the
check before one starts.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
from pydantic import ValidationError
from sqlalchemy.orm import Session
from teehr_core.engine import Catalog, PlanError, build_plan, relation_direction
from teehr_core.engine import Dataset as EngineDataset
from teehr_core.engine.duckdb_backend import DuckDBBackend
from teehr_core.engine.plan import labels_name
from teehr_core.model.dataset_types import (
    CROSSWALK,
    DERIVED,
    LAYER,
    TIMESERIES,
    arrow_schema,
)
from teehr_core.model.periods import PeriodRegistry
from teehr_core.model.units import UnitRegistry
from teehr_core.spec import EvaluationSpec, load_spec
from teehr_core.spec.models import (
    AttributeField,
    GeneratedInput,
    WithinField,
)

from src import refs
from src.domains import visible
from src.models import Period, Project, Unit, Variable


@dataclass
class SpecProblems(Exception):
    """What's wrong with a spec, as shared ``errors`` entries ``{loc, msg, type}``."""

    errors: list[dict[str, Any]] = field(default_factory=list)

    def __str__(self) -> str:
        return "; ".join(e["msg"] for e in self.errors)


def _problem(msg: str, kind: str, *loc: str | int) -> SpecProblems:
    return SpecProblems([{"loc": ["body", *loc], "msg": msg, "type": kind}])


def parse(body: Any) -> EvaluationSpec:
    """Validate a spec's shape (raises :class:`SpecProblems`)."""
    try:
        return load_spec(body)
    except ValidationError as exc:
        raise SpecProblems(
            [
                {"loc": ["body", *e["loc"]], "msg": e["msg"], "type": e["type"]}
                for e in exc.errors(include_url=False)
            ]
        ) from None
    except (ValueError, TypeError) as exc:
        raise _problem(str(exc), "value_error") from None


def references(spec: EvaluationSpec) -> list[str]:
    """Every dataset the spec names, in order of first use."""
    names = [spec.inputs.primary.dataset]
    for p in spec.inputs.secondary:
        if isinstance(p, GeneratedInput):
            names += [n for n in (p.like, p.from_) if n]
        else:
            names.append(p.dataset)
    if spec.pair.relation:
        names.append(spec.pair.relation)
    for f in spec.fields:
        names += [
            n for n in (getattr(f, "from_", None), getattr(f, "layer", None)) if n
        ]
    return list(dict.fromkeys(names))


def _empty(columns: list[dict] | None) -> pa.Table:
    return arrow_schema(columns or []).empty_table()


def _qualified(owner: str, ref: str) -> str:
    """A dataset reference as ``project.name``, ``owner`` being the project it is
    relative to: how the engine compares series tables and layers across projects."""
    project, name = refs.split(ref)
    return f"{project or owner}.{name}"


def _qualified_layers(series: pa.Table, owner: str) -> pa.Table:
    """``series`` with its own location layers (if any) as :func:`_qualified`."""
    if "location_layer" not in series.column_names:
        return series
    i = series.schema.get_field_index("location_layer")
    layers = series["location_layer"]
    joined = pc.binary_join_element_wise(  # scalars of the column's type (Iceberg's is large)
        pa.scalar(owner, layers.type), layers, pa.scalar(".", layers.type)
    )
    named = pc.if_else(pc.starts_with(layers, f"{refs.PUBLIC}."), layers, joined)
    return series.set_column(i, series.schema.field(i), named)


def registries(session: Session, project: Project) -> dict[str, Any]:
    """The units, periods and variables visible in ``project`` (public + its own),
    as rows."""
    return {
        "units": [
            {"symbol": u.symbol, "dimension": u.dimension, "to_si": u.to_si,
             "offset": u.offset, "description": u.description,
             "aliases": list(u.aliases or ())}
            for u in session.scalars(visible(Unit, project.id))
        ],
        "periods": [
            {"name": p.name, "form": p.form, "length": p.length,
             "value_time_at": p.value_time_at, "start": p.start, "end": p.end,
             "description": p.description}
            for p in session.scalars(visible(Period, project.id))
        ],
        "variables": {
            v.name: v.canonical_unit
            for v in session.scalars(visible(Variable, project.id))
        },
    }  # fmt: skip


def manifest(
    session: Session, project: Project, spec: EvaluationSpec
) -> dict[str, Any]:
    """Everything the engine needs besides the rows, as JSON: each dataset the spec
    names (where it is, its kind, metadata and columns, its series table), the
    registries, and which way the relation runs. A run's job builds its catalog
    from this and the rows it reads. Raises :class:`SpecProblems`."""
    records: dict[str, refs.Resolved] = {}
    problems = []
    for name in references(spec):
        found = refs.resolve(session, project, name)
        if found is None:
            where = "the public project" if name.startswith("public.") else project.name
            problems.append(
                {"loc": ["body"], "msg": f"no dataset '{name}' in {where}",
                 "type": "not_found"}
            )  # fmt: skip
        else:
            records[name] = found
    if problems:
        raise SpecProblems(problems)

    datasets: dict[str, dict[str, Any]] = {}
    for name, found in records.items():
        record, props = found.dataset, found.dataset.properties or {}
        entry: dict[str, Any] = {
            "project": found.project.name, "name": record.name, "kind": record.kind,
            "properties": props, "columns": record.columns or [], "series": None,
        }  # fmt: skip
        if record.kind == TIMESERIES:
            series = refs.resolve(session, found.project, props["series_table"])
            if series is not None:
                entry["series"] = {
                    "project": series.project.name,
                    "name": series.dataset.name,
                    "columns": series.dataset.columns or [],
                }
        datasets[name] = entry
    reversed_ = False
    if spec.pair.relation:
        reversed_ = _check_relation(spec, records)
    location_fields, location_layers = [], {}
    for f in spec.fields:
        if isinstance(f, WithinField | AttributeField):
            layer = _check_labels(session, project, spec, records, f)
            if layer is not None:
                location_fields.append(f.name)
                key = f"{layer.project.name}.{layer.dataset.name}"
                location_layers[key] = {
                    "project": layer.project.name, "name": layer.dataset.name,
                }  # fmt: skip
    return {
        "datasets": datasets,
        "relation_reversed": reversed_,
        "location_fields": location_fields,
        # The layers series' locations are in (a run reads them for the labels).
        "location_layers": list(location_layers.values()),
        **registries(session, project),
    }


#: The dataset properties the engine is given (:func:`catalog_from`): what changes a run's
#: results. Runs compare only these between versions of an input (``incremental``), so a
#: property that only describes a dataset (its inventory, its source) doesn't make the next
#: run full. A property the engine needs goes here, and nowhere else.
ENGINE_PROPERTIES = ("role", "variable", "unit", "statistic", "period")


def _engine(props: dict[str, Any]) -> dict[str, Any]:
    return {k: props.get(k) for k in ENGINE_PROPERTIES}


def catalog_from(
    manifest_: dict[str, Any],
    rows: dict[str, pa.Table] | None = None,
    series_rows: dict[str, pa.Table] | None = None,
    labels: dict[str, pa.Table] | None = None,
) -> Catalog:
    """The engine catalog for a :func:`manifest`: with the rows read for each
    dataset and its series table, or (planning) none. A relation that runs right
    to left is turned round, so its left keys are the primary side's."""
    rows, series_rows = rows or {}, series_rows or {}
    datasets = []
    for name, d in manifest_["datasets"].items():
        props = _engine(d["properties"])
        table = rows.get(name)
        if table is None:
            table = _empty(d["columns"])
        if d["kind"] == TIMESERIES:
            series = series_rows.get(name)
            if series is None and d["series"] is not None:
                series = _empty(d["series"]["columns"])
            if series is not None:
                series = _qualified_layers(series, d["project"])
            layer = d["properties"].get("location_layer")
            datasets.append(
                EngineDataset(
                    name=name, role=props["role"], table=table, series=series,
                    variable=props.get("variable"), unit=props.get("unit"),
                    statistic=props.get("statistic"), period=props.get("period"),
                    series_table=_qualified(d["project"], d["properties"]["series_table"]),
                    location_layer=layer and _qualified(d["project"], layer),
                )
            )  # fmt: skip
        elif d["kind"] in DERIVED:  # read as auxiliary, in the observed unit
            datasets.append(
                EngineDataset(
                    name, "auxiliary", table, kind=d["kind"],
                    variable=props.get("variable"), unit=props.get("unit"),
                )
            )  # fmt: skip
        elif d["kind"] == CROSSWALK:
            left, right = (
                _linked(d, f"{side}_series_table") for side in ("left", "right")
            )
            if manifest_["relation_reversed"]:
                swap = {"left_key": "right_key", "right_key": "left_key"}
                table = table.rename_columns(
                    [swap.get(c, c) for c in table.column_names]
                )
                left, right = right, left
            datasets.append(
                EngineDataset(
                    name, "auxiliary", table, kind="crosswalk",
                    left_series_table=left, right_series_table=right,
                )
            )  # fmt: skip
        else:  # layers (within fields), series and plain tables
            datasets.append(EngineDataset(name, "auxiliary", table, kind=d["kind"]))
    empty_labels = pa.table(
        {"series_key": pa.array([], pa.string()), "value": pa.array([], pa.string())}
    )
    for field_name in manifest_["location_fields"]:
        table = (labels or {}).get(field_name, empty_labels)
        datasets.append(
            EngineDataset(labels_name(field_name), "auxiliary", table, kind="labels")
        )
    try:
        return Catalog(
            datasets,
            UnitRegistry.from_rows(manifest_["units"]),
            PeriodRegistry.from_rows(manifest_["periods"]),
            manifest_["variables"],
        )
    except Exception as exc:  # a dataset that doesn't meet the contract
        raise _problem(str(exc), "contract") from None


def _linked(crosswalk: dict[str, Any], prop: str) -> str | None:
    """A crosswalk's series table (``prop``) as :func:`_qualified`."""
    ref = (crosswalk["properties"] or {}).get(prop)
    return _qualified(crosswalk["project"], ref) if ref else None


def _series_of(found: refs.Resolved) -> str | None:
    props = found.dataset.properties or {}
    if found.dataset.kind != TIMESERIES or not props.get("series_table"):
        return None
    return _qualified(found.project.name, props["series_table"])


def _check_relation(spec: EvaluationSpec, records: dict) -> bool:
    """The crosswalk must link the primary's series to each secondary's; returns
    whether it does so right to left (its left side holds the secondary keys)."""
    xw = records[spec.pair.relation]
    if xw.dataset.kind != CROSSWALK:
        raise _problem(
            f"relation '{spec.pair.relation}' is a {xw.dataset.kind}, not a crosswalk",
            "relation", "pair", "relation",
        )  # fmt: skip
    props = xw.dataset.properties or {}
    left, right = (
        _qualified(xw.project.name, props[f"{side}_series_table"])
        for side in ("left", "right")
    )
    primary = _series_of(records[spec.inputs.primary.dataset])
    secondaries = [
        _series_of(records[p.dataset])
        for p in spec.inputs.secondary
        if not isinstance(p, GeneratedInput)
    ]
    try:
        return relation_direction(spec.pair.relation, left, right, primary, secondaries)
    except PlanError as exc:
        raise _problem(str(exc), "relation", "pair", "relation") from None


def _locations(
    session: Session, spec: EvaluationSpec, records: dict, f: Any
) -> refs.Resolved:
    """The observed dataset's locations layer (its default), for a location field."""
    observed = records[spec.inputs.primary.dataset]
    layer_ref = (observed.dataset.properties or {}).get("location_layer")
    layer = refs.resolve(session, observed.project, layer_ref) if layer_ref else None
    if layer is None:
        raise _problem(
            f"field '{f.name}': '{spec.inputs.primary.dataset}' names no location "
            "layer to find its series' locations in",
            "field", "fields",
        )  # fmt: skip
    return layer


def _check_labels(
    session: Session, project: Project, spec: EvaluationSpec, records: dict, f: Any
) -> refs.Resolved | None:
    """For a field that labels series by their location (after checking its
    layers), the observed dataset's locations layer; a run computes the labels."""
    if isinstance(f, AttributeField) and f.of == "series":
        return None  # straight from the series table
    locations = _locations(session, spec, records, f)
    if isinstance(f, WithinField):
        polygons = records[f.layer]
        if polygons.dataset.kind != LAYER:
            raise _problem(
                f"field '{f.name}': '{f.layer}' is not a layer", "field", "fields"
            )
        layer, attribute = polygons, f.attribute
    else:
        layer, attribute = locations, f.attribute
    names = {c["name"] for c in layer.dataset.columns or []}
    if attribute not in names:
        raise _problem(
            f"field '{f.name}': layer '{layer.dataset.name}' has no attribute "
            f"'{attribute}'",
            "field", "fields",
        )  # fmt: skip
    return locations


@dataclass
class PlanSummary:
    """What a planned spec will do."""

    spec: EvaluationSpec
    manifest: dict[str, Any]
    unit: str | None
    inputs: list[dict[str, Any]]
    relation: dict[str, Any] | None
    stages: list[dict[str, Any]]
    warnings: list[str] = field(default_factory=list)


#: Where the derived datasets some features need are tracked.
def warnings(spec: EvaluationSpec) -> list[str]:
    """What a spec does that it may not expect: runs that are always full."""
    out = []
    blockers = DuckDBBackend.state_blockers(spec)
    if blockers and spec.aggregate[0].per_series():
        out.append(
            "every run is full (no incremental reruns; all the data is read and "
            "computed, in shards of observed series): " + "; ".join(blockers)
        )
    elif blockers:
        out.append(
            "every run is full (no incremental reruns; all the data is read and "
            "computed in one pod, so very large evaluations may not fit): "
            + "; ".join(blockers)
        )
    return out


def plan(session: Session, project: Project, body: Any) -> PlanSummary:
    """Parse, resolve and plan a spec (raises :class:`SpecProblems`), with any
    warnings about what it does."""
    spec = parse(body)
    found = manifest(session, project, spec)
    try:
        planned = build_plan(spec, catalog_from(found))
    except (PlanError, KeyError, ValueError) as exc:
        message = exc.args[0] if isinstance(exc, KeyError) and exc.args else str(exc)
        raise _problem(str(message), "plan") from None

    def side(ds: EngineDataset, conversion: Any, role: str) -> dict[str, Any]:
        return {
            "dataset": ds.name, "side": role, "role": ds.role, "variable": ds.variable,
            "unit": ds.unit, "period": ds.period,
            "conversion": {"scale": conversion.scale, "offset": conversion.offset},
        }  # fmt: skip

    inputs = [side(planned.observed, planned.observed_conversion, "primary")]
    inputs += [side(p.dataset, p.conversion, "secondary") for p in planned.predicted]
    relation = None
    if planned.relation is not None:
        relation = {
            "dataset": planned.relation.name,
            "reversed": found["relation_reversed"],
        }
    stages = [
        {
            "group_by": list(stage.group_by),
            "columns": [m.output_name() for m in stage.metrics],
        }
        for stage in planned.spec.aggregate
    ]
    return PlanSummary(
        spec, found, planned.unit, inputs, relation, stages, warnings(spec)
    )


def spec_hash(spec: EvaluationSpec) -> str:
    """A parsed spec's fingerprint: equal for specs that mean the same (aliases,
    key order and defaults aside)."""
    import hashlib
    import json

    canonical = json.dumps(spec.model_dump(mode="json", by_alias=True), sort_keys=True)
    return hashlib.sha256(canonical.encode()).hexdigest()
