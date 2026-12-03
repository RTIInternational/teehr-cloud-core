"""People's names in "by" fields: learned from callers' tokens, kept in ``users``."""

from sqlalchemy.orm import Session

from src.db import get_engine
from src.main import app
from src.models import Project, User, display_name
from tests.conftest import auth

ALICE = auth("alice-sub", username="alice", email="alice@example.org")


def _project(client):
    resp = client.post("/v1/projects", json={"name": "flood"}, headers=ALICE)
    assert resp.status_code == 201, resp.text
    return resp.json()


def test_by_fields_name_people(client):
    project = _project(client)
    assert project["created_by"] == "alice-sub"
    assert project["created_by_name"] == "alice"
    resp = client.put(
        "/v1/projects/flood/members/bob-sub", json={"role": "read"}, headers=ALICE
    )
    assert resp.status_code in (200, 201), resp.text
    members = {m["subject"]: m for m in client.get(
        "/v1/projects/flood/members", headers=ALICE).json()}  # fmt: skip
    assert members["bob-sub"]["added_by"] == "alice-sub"
    assert members["bob-sub"]["added_by_name"] == "alice"


def test_a_name_follows_a_changed_username(client):
    _project(client)
    project = client.get(
        "/v1/projects/flood", headers=auth("alice-sub", username="alice2")
    ).json()
    assert project["created_by_name"] == "alice2"


def test_someone_never_seen_shows_as_their_subject(client):
    _project(client)
    with Session(app.dependency_overrides[get_engine]()) as session:
        session.query(Project).one().created_by = "ghost-sub"
        session.commit()
    project = client.get("/v1/projects/flood", headers=ALICE).json()
    assert project["created_by_name"] == "ghost-sub"


def test_a_name_is_the_username_else_the_email_else_the_subject():
    assert display_name(User(subject="s", username="u", email="e@x"), "s") == "u"
    assert display_name(User(subject="s", username=None, email="e@x"), "s") == "e@x"
    assert display_name(User(subject="s"), "s") == "s"
    assert display_name(None, "s") == "s"
