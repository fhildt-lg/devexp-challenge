# Horizontal WebSocket Broadcast Service

Elixir/OTP replacement for the single-process Node.js broadcast service in `legacy/`, scaling horizontally behind Caddy with a Valkey Pub/Sub + presence backplane, typed PKL configuration, and `SIGTERM` graceful drain.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the full architecture, trade-offs, failure modes, capacity math, and rollout plan.

## Prerequisites

A clean machine with only:
- **Nix** (with `devenv`)
- **Docker** (with Compose v2, daemon running)

`devenv shell` provides everything else automatically: Elixir 1.18 / OTP, `pkl`, Node.js 22+, and pre-commit git hooks (`mix format --check-formatted` and `mix credo --strict`).

## Quick start

Enter the dev shell from the repository root:

```sh
devenv shell
```

Then render configuration, start the stack, verify cross-replica delivery, and stop the stack:

```sh
# 1. Render Docker Compose, Caddy, service JSON, and script env from config/*.pkl into generated/
config:render

# 2. Build broadcast-service:local and start valkey + broadcast-1 + broadcast-2 + caddy (:8080)
#    Waits until all replicas report healthy behind http://localhost:8080/healthz
stack:up

# 3. Verify cross-replica broadcast delivery across both replicas (forwards extra flags to broadcast-check.mjs)
stack:check
stack:check --clients 50 --messages 20

# 4. Stop and remove containers and network
stack:down
```

> **Publish token:** Secrets are never stored in PKL. `stack:up` and `stack:check` default `PUBLISH_TOKEN` to `dev-token` if unset; override it in your environment when needed (`PUBLISH_TOKEN=custom-secret stack:up` / `PUBLISH_TOKEN=custom-secret stack:check`).

## Endpoints (via Caddy on `http://127.0.0.1:8080`)

| Endpoint | Description |
| --- | --- |
| `GET /ws` | WebSocket upgrade (`welcome` frame with replica `node` ID, followed by broadcast `message` frames) |
| `POST /publish` | `Authorization: Bearer <token>`, JSON body `{"data": <any JSON>}` (max 64 KiB) → `202 {"id": "<uuid>", "recipients": <n>}` |
| `GET /healthz` | `200 {"status":"ok","node":"<id>","connections":<n>}` (`503 {"status":"draining",...}` during `SIGTERM` drain) |

## Tests, linting, and manual verification

Inside `devenv shell`:

```sh
# Unit, contract, backplane-resilience, and graceful-drain tests
(cd service && mix test)

# Formatter and linter (also enforced automatically on git commit)
(cd service && mix format --check-formatted && mix credo --strict)

# Optional: run real Valkey integration test (requires Valkey/Redis reachable on REDIS_HOST:REDIS_PORT, default 127.0.0.1:6379)
(cd service && mix test --include redis)
```

To verify replica failover or graceful drain against the running stack:

```sh
# Hard-kill one replica and verify broadcasts keep reaching clients on the surviving replica
docker compose -f generated/docker-compose.yml kill broadcast-1
stack:check --min-nodes 1

# Or send SIGTERM to trigger graceful drain (5s readiness delay + 10s staggered 1001 closes)
docker compose -f generated/docker-compose.yml stop broadcast-1
```

## Repository layout

| Path | Description |
| --- | --- |
| `service/` | Elixir/OTP broadcast service (`Bandit`, `Plug`, `WebSock`, `Redix`), `Dockerfile`, and ExUnit test suite |
| `config/` | Typed PKL schema (`schema.pkl`), local values (`local.pkl`), entrypoint (`render.pkl`), and renderers (`renderers/*.pkl`) |
| `generated/` | Gitignored artifacts produced by `config:render` (`docker-compose.yml`, `caddy.json`, `service-config.json`, `stack.env`) |
| `docs/ARCHITECTURE.md` | Architecture document covering options, diagrams, semantics, failure modes, AWS sizing, ops, migration, and gap list |
| `tools/broadcast-check.mjs` | Zero-dependency Node 22+ verifier for cross-replica delivery |
| `legacy/` | Original single-process Node.js service being replaced |
| `ai-log/` | Unedited AI session logs and index |
| `devenv.nix` | Reproducible dev shell, git hooks, and `config:render` / `stack:*` scripts |
