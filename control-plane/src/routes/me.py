"""Who the caller is and what they can do: ``GET /v1/me``; and their settings
(``/v1/me/preferences``).

For a UI (or ``teehr auth status``) to show what someone can do without trying it:
their platform roles, as the control plane reads them, and their project
memberships (the membership table, the source of truth). System projects aren't
listed: every signed-in user can read them (``GET /v1/projects`` lists them).
"""

from datetime import datetime

from fastapi import APIRouter
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select

from src.models import Membership, PersonalToken, Project, Role, User
from src.routes.projects import IdentityDep, SessionDep, SettingsDep, error_responses
from src.unit_systems import UNIT_SYSTEMS, UnitSystem

router = APIRouter(prefix="/v1", tags=["me"])


class PlatformOut(BaseModel):
    admin: bool = Field(description="A platform admin: every project, every role")
    viewer: bool = Field(description="A platform viewer: reads every project")
    can_create_projects: bool


class MembershipOut(BaseModel):
    project: str
    role: Role


class TokenUsedOut(BaseModel):
    """The personal token this request used (its limits apply on top of roles)."""

    id: str
    name: str
    scopes: list[str]
    projects: list[str] | None = Field(
        default=None, description="The only projects it may act on (null: any)"
    )
    expires_at: datetime


class MeOut(BaseModel):
    subject: str
    username: str | None
    platform: PlatformOut
    projects: list[MembershipOut] = Field(
        description="Projects the caller is a member of, with their role"
    )
    roles: list[str] = Field(
        default_factory=list,
        description=(
            "The caller's realm roles, as their token carries them (for a personal "
            "token, its session's), e.g. whether they may use the hosted MCP server"
        ),
    )
    token: TokenUsedOut | None = Field(
        default=None, description="Set when the request used a personal token"
    )


@router.get("/me", operation_id="get_me", responses=error_responses(401, 503))
def get_me(session: SessionDep, identity: IdentityDep, settings: SettingsDep) -> MeOut:
    """The caller: their platform roles, project memberships and, when they signed
    in with a personal token, that token's limits."""
    admin = identity.has_any_role(settings.admin_roles)
    creators = settings.project_creator_roles
    rows = session.execute(
        select(Project.name, Membership.role)
        .join(Membership, Membership.project_id == Project.id)
        .where(Membership.subject == identity.subject)
        .order_by(Project.name)
    ).all()
    token = None
    if identity.personal_token_id is not None:
        used = session.get(PersonalToken, identity.personal_token_id)
        if used is not None:
            token = TokenUsedOut(
                id=str(used.id), name=used.name, scopes=list(used.scopes),
                projects=used.projects, expires_at=used.expires_at,
            )  # fmt: skip
    return MeOut(
        subject=identity.subject,
        username=identity.username,
        platform=PlatformOut(
            admin=admin,
            viewer=identity.has_any_role(settings.viewer_roles),
            can_create_projects=admin
            or not creators
            or identity.has_any_role(creators),
        ),
        projects=[MembershipOut(project=name, role=role) for name, role in rows],
        roles=sorted(identity.roles),
        token=token,
    )


class Preferences(BaseModel):
    """What someone has chosen in the web app's settings."""

    model_config = ConfigDict(extra="forbid")

    units: UnitSystem = Field(
        default="us",
        description="See values in US customary (ft³/s, ft, °F) or metric units",
    )


class PreferencesOut(Preferences):
    unit_for: dict[str, str] = Field(
        description=(
            "The unit (symbol) the chosen system shows each dimension in, e.g. "
            "volume_flow: [cft_i]/s; a dimension not listed is shown as stored"
        )
    )


def _preferences_out(stored: dict | None) -> PreferencesOut:
    chosen = Preferences.model_validate({**(stored or {})})
    return PreferencesOut(**chosen.model_dump(), unit_for=UNIT_SYSTEMS[chosen.units])


@router.get(
    "/me/preferences",
    operation_id="get_my_preferences",
    responses=error_responses(401, 503),
)
def get_my_preferences(session: SessionDep, identity: IdentityDep) -> PreferencesOut:
    """The caller's settings, with defaults for any they haven't chosen."""
    user = session.get(User, identity.subject)
    return _preferences_out(user.preferences if user is not None else None)


@router.put(
    "/me/preferences",
    operation_id="set_my_preferences",
    responses=error_responses(401, 503),
)
def set_my_preferences(
    body: Preferences, session: SessionDep, identity: IdentityDep
) -> PreferencesOut:
    """Replace the caller's settings."""
    user = session.get(User, identity.subject)
    if user is None:
        user = User(
            subject=identity.subject, username=identity.username, email=identity.email
        )
        session.add(user)
    user.preferences = body.model_dump()
    session.commit()
    return _preferences_out(user.preferences)
