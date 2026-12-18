"""TEEHR project control plane (Phase 1, epic #148).

Owns projects, members, datasets and runs.
"""

import logging
import threading
from contextlib import asynccontextmanager
from typing import Annotated, Any

from fastapi import Depends, FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.openapi.utils import get_openapi
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError
from starlette.types import ASGIApp, Receive, Scope, Send
from teehr_core.spec import json_schema as spec_json_schema

from src import errors
from src.config import Settings, get_settings
from src.dashboard_spec import dashboard_schema
from src.db import get_engine
from src.formats import ARROW_STREAM, PARQUET
from src.provisioning import (
    get_keycloak,
    get_polaris,
    reconcile_access,
    reconcile_on_start,
)
from src.routes import (
    dashboards,
    datasets,
    domains,
    evaluations,
    gridded_runs,
    job_grants,
    me,
    projects,
    runs,
    tiles,
    tokens,
    uploads,
)
from src.routes.dashboards import DASHBOARD_SCHEMA
from src.schemas import SPEC_SCHEMA

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s"
)
logger = logging.getLogger("control-plane")

LOGIN_SCHEME = "KeycloakLogin"


def _reconcile_on_start() -> None:
    try:
        # Retried for a few minutes while Polaris or Keycloak is still starting.
        count = reconcile_on_start(get_engine(), get_polaris(), get_keycloak())
        if count:
            logger.info(
                "Startup reconcile: provisioned %d project(s) (system + unready)", count
            )
    except Exception:  # never take the service down over this
        logger.exception("Startup reconcile failed")
    try:
        # Memberships -> Keycloak and Polaris, after a restart (e.g. a Keycloak
        # import reset users' roles). Also run on a schedule by a CronJob.
        counts = reconcile_access(get_engine(), get_polaris(), get_keycloak())
        if counts["removed"] or counts["failed"]:
            logger.warning("Startup access reconcile: %s", counts)
    except Exception:
        logger.exception("Startup access reconcile failed")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    # Background, so a slow or down Polaris never delays startup or readiness.
    threading.Thread(target=_reconcile_on_start, name="reconcile", daemon=True).start()
    yield


def _swagger_oauth(settings: Settings) -> dict[str, Any] | None:
    """Pre-fill the /docs Authorize dialog: public client, PKCE, no secret."""
    if not settings.docs_client_id:
        return None
    return {
        "clientId": settings.docs_client_id,
        "usePkceWithAuthorizationCodeGrant": True,
        "scopes": "openid profile email",
    }


app = FastAPI(
    title="TEEHR control plane",
    version="0.1.0",
    description=(
        "Projects, membership and datasets. Use **Authorize** to sign in with Keycloak, "
        "or paste an access token under BearerAuth."
    ),
    swagger_ui_init_oauth=_swagger_oauth(get_settings()),
    lifespan=lifespan,
)
app.include_router(projects.router)
app.include_router(datasets.router)
app.include_router(tiles.router)
app.include_router(domains.router)
app.include_router(uploads.router)
app.include_router(job_grants.router)
app.include_router(runs.router)
app.include_router(gridded_runs.router)
app.include_router(evaluations.router)
app.include_router(dashboards.router)
app.include_router(tokens.router)
app.include_router(me.router)
errors.install(app)


class TextGZip:
    """Gzip responses, except Arrow and Parquet reads: Parquet is compressed already,
    and big binary pages would cost CPU for little."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app
        self.gzip = GZipMiddleware(app, minimum_size=1000, compresslevel=5)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            accept = dict(scope["headers"]).get(b"accept", b"").decode("latin-1")
            if ARROW_STREAM not in accept and PARQUET not in accept:
                await self.gzip(scope, receive, send)
                return
        await self.app(scope, receive, send)


def add_browser_access(app: FastAPI, settings: Settings) -> None:
    """CORS for the deployment's own pages (e.g. its dashboards), and gzip.

    Paging and units travel in headers, so pages may read them. Envoy compresses
    only its default content types, not GeoJSON, so the app compresses itself.
    """
    app.add_middleware(TextGZip)
    origins = list(settings.cors_origins)
    if not origins:
        return
    app.add_middleware(
        CORSMiddleware,
        allow_origins=origins,
        allow_credentials="*" not in origins,
        allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
        allow_headers=["*"],
        expose_headers=["X-Next-Cursor", "X-Total-Rows", "X-Snapshot-Id", "X-Unit"],
        max_age=600,
    )


add_browser_access(app, get_settings())


def add_keycloak_login(schema: dict[str, Any], settings: Settings) -> dict[str, Any]:
    """Offer a Keycloak sign-in on every route that takes a bearer token."""
    if not (settings.docs_client_id and settings.oidc_base_url):
        return schema
    schemes = schema.setdefault("components", {}).setdefault("securitySchemes", {})
    schemes[LOGIN_SCHEME] = {
        "type": "oauth2",
        "description": "Sign in with Keycloak (authorization code + PKCE)",
        "flows": {
            "authorizationCode": {
                "authorizationUrl": f"{settings.oidc_base_url}/auth",
                "tokenUrl": f"{settings.oidc_base_url}/token",
                "scopes": {
                    "openid": "OpenID Connect",
                    "profile": "Profile",
                    "email": "Email",
                },
            }
        },
    }
    for path_item in schema.get("paths", {}).values():
        for operation in path_item.values():
            security = (
                operation.get("security") if isinstance(operation, dict) else None
            )
            if security and any("BearerAuth" in req for req in security):
                operation["security"] = [{LOGIN_SCHEME: ["openid"]}, *security]
    return schema


def _add_schema(
    schema: dict[str, Any],
    name: str,
    model: dict[str, Any],
    rename: Any = lambda n: n,
) -> dict[str, Any]:
    """Put a JSON Schema and its definitions in the components, as ``name`` and
    ``rename(definition)``.

    A name the API already uses would make one schema stand for two things, so it
    fails here (and in the contract tests) rather than in a client.
    """
    model = dict(model)
    defs = {rename(k): v for k, v in model.pop("$defs", {}).items()}
    components = schema.setdefault("components", {}).setdefault("schemas", {})
    taken = sorted((set(defs) | {name}) & set(components))
    if taken:
        raise RuntimeError(f"spec schema names already used by the API: {taken}")

    def relink(node: Any) -> Any:
        if isinstance(node, dict):
            out = {}
            for k, v in node.items():
                if k == "$ref" and isinstance(v, str) and v.startswith("#/$defs/"):
                    v = "#/components/schemas/" + rename(v.removeprefix("#/$defs/"))
                    out[k] = v
                else:
                    out[k] = relink(v)
            return out
        if isinstance(node, list):
            return [relink(v) for v in node]
        return node

    components[name] = relink(model)
    for key, definition in defs.items():
        components[key] = relink(definition)
    return schema


def add_spec_schema(schema: dict[str, Any]) -> dict[str, Any]:
    """Describe evaluation specs by teehr-core's JSON Schema: :data:`SPEC_SCHEMA`
    and its definitions, under their own names, in the components."""
    return _add_schema(schema, SPEC_SCHEMA, spec_json_schema())


def add_dashboard_schema(schema: dict[str, Any]) -> dict[str, Any]:
    """Describe dashboard specs: :data:`DASHBOARD_SCHEMA` and its definitions,
    each named ``Dashboard<Definition>`` (``DashboardPanel``) so none can take an
    evaluation spec's name."""
    return _add_schema(
        schema,
        DASHBOARD_SCHEMA,
        dashboard_schema(),
        lambda n: n if n.startswith("Dashboard") else f"Dashboard{n}",
    )


def _openapi() -> dict[str, Any]:
    if app.openapi_schema is None:
        schema = get_openapi(
            title=app.title,
            version=app.version,
            description=app.description,
            routes=app.routes,
        )
        schema = errors.document(schema)
        schema = add_spec_schema(schema)
        schema = add_dashboard_schema(schema)
        app.openapi_schema = add_keycloak_login(schema, get_settings())
    return app.openapi_schema


app.openapi = _openapi


@app.get("/health", operation_id="health")
def health() -> dict[str, str]:
    """Liveness: the process is up. Does not touch the database."""
    return {"status": "ok"}


@app.get("/ready", operation_id="ready")
def ready(engine: Annotated[Engine, Depends(get_engine)]) -> dict[str, str]:
    """Readiness: the database answers."""
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=503, detail="database unavailable") from exc
    return {"status": "ready"}
