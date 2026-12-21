# ADR-0024: An MCP server for agents, in the SDK, run locally first and hosted later

- **Status:** Proposed (phase 1 built; phase 2 built, open to the `mcp-user` group for testing)
- **Date:** 2026-12-06
- **Deciders:** TEEHR team
- **Related:** ADR-0011 (interface parity with VeriRace), ADR-0018 (credentials: delegated
  sessions, personal tokens), ADR-0020 (membership is the one source of access),
  RTIInternational/teehr#879 and #880 (phase 1), teehr-hub #674 and #675 (docs),
  teehr-cloud-platform #50 (phase 2's ECR repository)

## Context

People want to ask an AI assistant (Claude, Copilot, Cursor, ChatGPT) forecast-evaluation
questions and have it find the data, run the evaluation and read the results. The Model Context
Protocol (MCP) is how those assistants call outside tools. VeriRace has an MCP server; ADR-0011
asks for parity.

An MCP server for TEEHR is mostly the control plane's API as tools, plus guidance that makes an
agent use it well: instructions, reference documents (spec schemas, metrics, guides) and prompts.
The questions are where the code lives, how it signs in, what it may do beyond what the API
already checks, and how it reaches users without Python.

The fork: **a local server in the SDK** (`teehr mcp`, stdio, the CLI's saved token), or **a
hosted server** at `mcp.<host>` (streamable HTTP, OAuth through Keycloak), or both in order.

## Decision

We will build one MCP server, in the `teehr` SDK (`teehr.mcp_server`), and run it two ways: **first
locally, then hosted**. The hosted one is built only after the local one has been tried with real
agents, so the tool set and guidance settle before every user gets them at once.

### What the server is (both phases)

- **The API as tools, as the user.** 22 tools over `teehr.client.Client`: data discovery,
  planning, saving and running evaluations, run status and results, dashboards. Every call
  carries the user's own token, so the API enforces access (ADR-0020). The server holds no
  credentials of its own.
- **No uploads or project administration.** Those stay in the CLI and the web app.
- **No writes to system projects** (`public`, `platform`), even for an admin: an agent writes only
  to the user's own projects. Writes are flagged so clients ask the user first.
- **Bounded, compact reads.** At most 500 rows per call, as lists, saying whether there are more;
  no call can pull a whole table into an agent's context.
- **Guidance with one source each.** Instructions sent on connect; resources read on demand:
  the evaluation and dashboard spec schemas live from the connected API's `openapi.json`, the
  metrics live from the API, the spec guide (copied from teehr-core at a pinned commit, checked
  in CI), and the user guide pages. The guide pages live in teehr's `docs/guide/`, which the
  hub's in-app docs copy too, so a docs fix reaches people and agents alike. Prompts for common
  tasks.
- **Shared across deployments.** Nothing names a deployment's datasets: agents read them from
  `list_datasets`.

### Phase 1: local (built)

`teehr mcp` in the SDK's optional `mcp` extra, over stdio, started by the assistant's client, signed
in with the token `teehr auth login` saved. Users install `teehr[mcp]` and add one line to their
client (`docs/guide/agents.md`).

### Phase 2: hosted (built)

`teehr mcp --http` at `https://mcp.<host>/mcp`, the same `build_server()`:

1. **Sign-in.** A request without a token gets a 401 pointing at the server's protected resource
   metadata (RFC 9728), which names Keycloak. Clients sign the user in with a **pre-registered
   public client, `teehr-mcp`** (authorization code with PKCE, a consent screen), whose id users
   enter in their client. A personal token (`tpat_...`, ADR-0018) in an `Authorization` header
   works too.
2. **Token checks stay in the API.** The server checks a new token with `GET /v1/me` and caches
   the answer for 60 seconds, never past its expiry. Each tool call sends the request's own token.
3. **Stateless** streamable HTTP with JSON responses, so pods restart or scale freely. Host and
   Origin are limited to `mcp.<host>`.
4. **A core component**, `mcp/`: an image with `teehr[mcp]` at a pinned commit; Deployment,
   Service, Contour `HTTPProxy` and cert-manager `Certificate` for `mcp.${var.hostname}`. One
   replica, about 50m CPU and 128Mi, non-root, no service-account token; it calls the control
   plane's in-cluster service.
5. **Keycloak and the control plane:**
   - the `teehr-mcp` client in the `keycloak-bootstrap` realm, with each assistant's callback and
     loopback (`http://127.0.0.1/*`, `http://localhost/*`) as redirect URIs;
   - its tokens carry the `audience-teehr-control-plane-jobs` mapper `teehr-frontend` has, or
     `start_run` fails: a job acts as the user by exchanging their token (ADR-0018), and Keycloak
     exchanges only tokens whose audience includes the jobs client;
   - the same default client scopes as `teehr-frontend` (the `account` audience Polaris checks,
     realm roles), and `fullScopeAllowed: true`: Keycloak defaults it to false for a client that
     asks for consent, and its tokens would then carry none of the user's roles;
   - `teehr-mcp` added to the control plane's `KEYCLOAK_ALLOWED_AUDIENCES`.
6. **Per deployment:** the `mcp` variable (`enabled`, `requiredRole`) and an ECR repository for
   the image. DNS needs nothing (`*.teehr.rtiamanzi.org` already points at the ingress).
7. **Testers only, at first.** With `requiredRole` set, the server refuses callers whose `/v1/me`
   roles lack it (a 401, logged). `mcp-user` is a realm role given by the `mcp-user` group, so
   testers are added to that group; unset, any signed-in user may connect. It works for personal
   tokens too, since `/v1/me` answers with their session's roles.
8. **SDK change:** `Client` takes its token from an `httpx.Auth` hook (the current MCP request's)
   instead of only a fixed one, without changing how the CLI uses it.
9. **Logs:** tool, caller's username, status and duration per call; never arguments or results.

What testers should tell us before it's open to everyone: which tools agents misuse or miss,
whether the instructions and resources are enough to write a working spec and dashboard unaided,
and how much context a typical task uses. Opening it is unsetting `requiredRole`.

## Consequences

- **Positive:** agents get everything a TEEHR user has, through the API, with no new access
  path; one codebase serves both phases; docs and agent guidance can't drift; hosting reaches
  people who use only the web app and a chat assistant.
- **Negative / cost:** a public endpoint and a new way to mint tokens for the user (bounded by
  consent and the API's checks); a component to deploy and watch; the SDK's guidance must be kept
  current as the API changes; the spec guide copy needs its pin moved.
- **Tradeoff accepted:** prompt injection is limited, not solved. Dataset descriptions and
  uploaded data can carry text aimed at agents; the instructions say it's data, and the write
  guard and client confirmations bound what a misled agent can do. A revoked personal token can
  keep working on the hosted server for up to 60 seconds (the verifier's cache). No per-user rate
  limit at first (the control plane has none today beyond sign-in); one goes on the ingress if an
  agent becomes noisy.

## Alternatives considered

- **Hosted only, from the start.** Reaches more people sooner, but freezes the tools for everyone
  before anyone has tried them, and needs Keycloak, ingress and deploy work up front. The local
  server cost only the tool definitions.
- **The server in teehr-cloud-core, not the SDK.** Would keep it beside the API, but the SDK
  already wraps every route and handles sign-in, and a local server has to ship with the SDK
  anyway. Core hosts it as an image of the SDK.
- **Dynamic client registration** instead of a pre-registered client id. Fewer steps for users,
  but Keycloak would have to accept anonymous registrations. VeriRace made the same call.
- **The agent with a platform credential** (a service account) instead of the user's token. Simpler
  to host, but every agent would act with one identity's access, breaking ADR-0020.
- **Guidance written into the server.** Faster at first, but it drifts from the API and the docs;
  reading schemas and metrics live and serving the guide pages keeps one source each.

## Notes

- Open: the Keycloak loopback redirect `http://127.0.0.1/*` matching any port, as Claude Code and
  desktop clients need. Check on KinD before relying on it.
- Open: testing hosted on KinD. Cloud assistants (Claude.ai, ChatGPT) can't reach it; Claude Code
  can, if it accepts the self-signed certificate.
- Open: whether teehr-fved wants it hosted too, or only teehr-hub at first.
