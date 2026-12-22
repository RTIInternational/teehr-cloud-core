# TEEHR Access Control Matrix

This document summarizes how access is currently enforced across services in this repository.

Last updated: 2026-10-23

## Identity Model

Keycloak uses both groups and roles:

- Groups are assigned to users.
- Groups can grant realm roles and client roles.
- Some services authorize by role claims.
- Some services authorize by group claims.

## Group to Role Mapping (Current Bootstrap)

Source: [keycloak-bootstrap/manifests/realm-configmap.yaml.tpl](../../keycloak-bootstrap/manifests/realm-configmap.yaml.tpl#L31)

| Group | Realm role(s) granted | Extra client roles |
|---|---|---|
| basic-user | basic-user | None |
| teehr-read-only | teehr-read-only | None |
| teehr-read-write | teehr-read-write, teehr-read-only | None |
| icechunk-read-only | icechunk-read-only | None |
| jupyter-user | jupyter-user | None |
| jupyter-admin | jupyter-user | None |
| key-management-admin | admin | None |
| prefect-admin | admin | None |
| webapi-admin | admin | realm-management: manage-users, query-users, view-users, query-groups, view-realm |

## Service Access Matrix

| Service | Enforcement point | Uses groups or roles | Who can access today |
|---|---|---|---|
| TEEHR dashboards (Retrospective, Forecast, Data page) | Frontend authenticated-route guard | Authenticated state only | Any logged-in user |
| TEEHR admin UI | Frontend admin-route guard | Role: admin | Users in key-management-admin, prefect-admin, or webapi-admin (all map to admin) |
| API key management endpoints | API admin identity dependency | Role: admin | Users in key-management-admin, prefect-admin, or webapi-admin (all map to admin) |
| Prefect UI | Prefect oauth2-proxy allowed-group | Group: prefect-admin | Users in prefect-admin |
| JupyterHub login | GenericOAuthenticator allowed_groups | Groups: jupyter-user, jupyter-admin | Users in jupyter-user or jupyter-admin |
| JupyterHub admin privileges | JupyterHub Authenticator admin_groups | Group: jupyter-admin | Users in jupyter-admin |
| Keycloak admin console link in TEEHR admin page | TEEHR frontend admin visibility | Role: admin | Users with admin role (same as TEEHR admin UI) |
| Keycloak admin console capabilities | Keycloak permissions | Role and client roles | Intended primary group appears to be webapi-admin due to realm-management client roles |
| Iceberg catalog (Polaris) — JupyterHub users | Polaris principal roles via JWT **groups** claim | Groups: teehr-read-only, teehr-read-write, iceberg-catalog-admins | JWT group → Polaris principal role mapping; no per-user sync needed |
| Iceberg catalog (Polaris) — service accounts | Polaris principal roles via JWT **realm_access/roles** claim | Realm roles: iceberg-catalog-admin (trino-polaris), teehr-read-write (prefect-polaris) | Service account JWTs carry the realm role assigned to the Keycloak service account user |
| Iceberg catalog (Polaris) — namespace privileges | Polaris catalog role grants on `teehr` namespace | Polaris principal roles | See `polaris-access-control.md` for the full privilege matrix |
| Gridded dashboard (Icechunk repos, vector-tile layers) | xpublish-api middleware and filtered listings | Realm roles via `xpublish.accessRules` | Unlisted repos and layers: users in icechunk-read-only (a default group, so all new users). Listed ones: only users holding a listed role. See `icechunk-access-control.md` |
| Icechunk repos from notebooks | xpublish-api `POST /api/auth/icechunk-credentials` (STS session policy on remote) | Realm roles via `xpublish.accessRules` | Same as the gridded dashboard; read-only, 15-minute credentials |
| Trino queries | Trino access-control rules.json | Catalog: iceberg read-only | All Trino queries restricted to read-only regardless of user identity |

## Important Notes

1. key-management-admin and prefect-admin both grant the admin realm role, so both can administer API keys in the current API and frontend implementation.
2. Prefect is intentionally stricter: it checks membership in the prefect-admin group directly, not just the admin role.
3. JupyterHub authorization is also group-based, not based on the admin realm role.
4. Polaris access is now centered on a single `iceberg.teehr` namespace with default read-only access for all users.
5. Icechunk access is separate from Polaris: `icechunk-read-only` and `teehr-read-only` are both in the realm's `defaultGroups`, so new users get both, but either can be removed on its own. Default groups don't reach service accounts: the v1 flows' client (`teehr-platform-automation`) adds `icechunk-read-only` to its tokens (a hardcoded-role mapper, which leaves the account's project roles alone), so the gridded runs it starts can read repos.
6. A dedicated Keycloak client, `teehr-frontend-local-dev`, exists for local standalone frontend development. It is intended to be gated per environment via `enableLocalDevFrontendClient` and left disabled by default.
7. Enabling local standalone frontend access requires both the Keycloak client gate and explicit localhost CORS origins for the target environment; enabling either one alone is insufficient.

## Local Test Users

Local environments now seed four Keycloak users automatically via a local-only bootstrap job:

| User type | Default username | Default password | Group membership |
|---|---|---|---|
| Admin test user | admin | admin |basic-user, teehr-read-only, teehr-read-write, icechunk-read-only, jupyter-admin, key-management-admin, prefect-admin, webapi-admin |
| PowerUser test user | poweruser | poweruser |basic-user, teehr-read-write, icechunk-read-only, jupyter-user |
| Regular test user | user | user |basic-user, teehr-read-only, icechunk-read-only, jupyter-user |
| No-data test user | noaccess | noaccess |basic-user, jupyter-user (no data roles, for deny tests) |

To add more personas as permissions evolve, update user entries and group assignments in `keycloak-bootstrap/manifests/local-users-configmap.yaml.tpl`.

## Code and Config References

- Frontend authenticated-route guard: [frontend/src/App.jsx](../frontend/src/App.jsx#L16)
- Frontend admin-role check: [frontend/src/App.jsx](../frontend/src/App.jsx#L56)
- Frontend navbar admin visibility: [frontend/src/components/common/Navbar.jsx](../frontend/src/components/common/Navbar.jsx#L8)
- API admin identity dependency: [api/src/auth.py](../api/src/auth.py#L183)
- API key routes using admin identity: [api/src/routes/auth.py](../api/src/routes/auth.py#L25)
- Prefect group gate: [prefect-server/manifests/oauth2-proxy.yaml.tpl](../prefect-server/manifests/oauth2-proxy.yaml.tpl#L165)
- Prefect groups claim source: [prefect-server/manifests/oauth2-proxy.yaml.tpl](../prefect-server/manifests/oauth2-proxy.yaml.tpl#L166)
- JupyterHub allowed groups: [jupyterhub/garden.yaml](../jupyterhub/garden.yaml#L57)
- JupyterHub admin groups: [jupyterhub/garden.yaml](../jupyterhub/garden.yaml#L68)
- Icechunk access rules: [xpublish-api/src/authz.py](../xpublish-api/src/authz.py)
- Icechunk credential vending: [xpublish-api/src/credentials.py](../xpublish-api/src/credentials.py)
- Iceberg REST auth status in plan: [plan.md](../plan.md#L46)
