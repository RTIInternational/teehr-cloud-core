"""Shared fixtures: a migrated SQLite database and real signed tokens."""

import time
from pathlib import Path

import jwt
import pytest
from alembic import command
from alembic.config import Config
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi.testclient import TestClient

from src import people
from src.auth import TokenVerifier, get_verifier
from src.config import Settings, get_settings
from src.db import get_engine, make_engine
from src.main import app
from src.provisioning import get_keycloak, get_polaris
from tests.fake_keycloak import FakeKeycloak
from tests.fake_polaris import FakePolaris

ROOT = Path(__file__).resolve().parents[1]
ISSUER = "https://auth.test/realms/teehr"
AUDIENCES = ("teehr-api", "teehr-frontend")
ADMIN_ROLE = "admin"

_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)


def make_token(
    sub: str,
    *,
    roles: tuple[str, ...] = (),
    issuer: str = ISSUER,
    aud: str | None = "teehr-api",
    azp: str | None = None,
    expires_in: int = 3600,  # module-level tokens outlive a long suite run
    key=_KEY,
    username: str | None = None,
    email: str | None = None,
) -> str:
    now = int(time.time())
    claims = {
        "sub": sub,
        "preferred_username": username or sub,
        "iss": issuer,
        "iat": now,
        "exp": now + expires_in,
        "realm_access": {"roles": list(roles)},
    }
    if email is not None:
        claims["email"] = email
    if aud is not None:
        claims["aud"] = aud
    if azp is not None:
        claims["azp"] = azp
    return jwt.encode(claims, key, algorithm="RS256", headers={"kid": "test"})


def auth(sub: str, **kwargs) -> dict[str, str]:
    return {"Authorization": f"Bearer {make_token(sub, **kwargs)}"}


def alembic_config(url: str) -> Config:
    cfg = Config(str(ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(ROOT / "migrations"))
    cfg.attributes["database_url"] = url
    return cfg


@pytest.fixture
def db_url(tmp_path) -> str:
    url = f"sqlite:///{tmp_path / 'cp.db'}"
    command.upgrade(alembic_config(url), "head")
    people.forget()  # a new database: record callers in it again
    return url


@pytest.fixture
def client(db_url):
    engine = make_engine(db_url)
    settings = Settings(
        database_url=engine.url,
        keycloak_issuer_url=ISSUER,
        allowed_audiences=AUDIENCES,
        admin_roles=(ADMIN_ROLE,),
        # Most tests register datasets as members; the default (off) is tested
        # in test_datasets.
        untyped_datasets_for_members=True,
    )
    verifier = TokenVerifier(ISSUER, AUDIENCES, lambda _token: _KEY.public_key())
    app.dependency_overrides[get_engine] = lambda: engine
    app.dependency_overrides[get_settings] = lambda: settings
    app.dependency_overrides[get_verifier] = lambda: verifier
    # Provisioning off unless a test opts in with the `polaris` fixture.
    app.dependency_overrides[get_polaris] = lambda: None
    app.dependency_overrides[get_keycloak] = lambda: None
    yield TestClient(app)
    app.dependency_overrides.clear()


@pytest.fixture
def polaris(client) -> FakePolaris:
    """Turn provisioning on, against a fake Polaris."""
    fake = FakePolaris()
    admin = fake.admin()
    app.dependency_overrides[get_polaris] = lambda: admin
    return fake


@pytest.fixture
def keycloak(client) -> FakeKeycloak:
    """Turn membership -> access sync on, against a fake Keycloak."""
    fake = FakeKeycloak()
    admin = fake.admin()
    app.dependency_overrides[get_keycloak] = lambda: admin
    return fake


@pytest.fixture(autouse=True)
def _fresh_distinct_answers():
    """Distinct answers and coverage are kept in-process; each test starts without."""
    from src.routes.datasets import _COVERAGE_KEPT, _DISTINCT_KEPT

    _DISTINCT_KEPT.clear()
    _COVERAGE_KEPT.clear()
    yield
    _DISTINCT_KEPT.clear()
    _COVERAGE_KEPT.clear()
