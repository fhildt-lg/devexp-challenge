# AI log

Raw, unedited session transcripts in JSONL format are stored alongside this file (`01-*.jsonl` through `07-*.jsonl`).

## Tools used

| Tool / model | What you used it for |
| --- | --- |
| Antigravity (Gemini Neon, High) | Architecture trade-off discussion, Nix/`devenv` setup, Elixir/OTP implementation and tests, typed PKL schema/renderers, Docker Compose failover & graceful-drain verification, and documentation. |

## Sessions

| File | Tool | Goal of the session | Outcome |
| --- | --- | --- | --- |
| `01-discovery-and-decisions.jsonl` | Antigravity (Gemini Neon, High) | Reproduce the `legacy/` multi-replica broadcast failure and lock in core stack decisions (language, backplane, LB, `recipients` semantics, PKL strategy). | Reproduced `legacy/` failure (`100%` on replica A, `0%` on replica B) via Docker + `tools/broadcast-check.mjs`; settled on Elixir (`Bandit`/`Plug`/`WebSock`/`Redix`), Valkey Pub/Sub + presence hash, Caddy JSON, and gitignored PKL outputs. |
| `02-devenv-setup.jsonl` | Antigravity (Gemini Neon, High) | Set up Nix + `devenv` (`devenv.nix`, `devenv.yaml`, `devenv.lock`), minimal Mix project in `service/`, pre-commit hooks, and the 4 script skeletons. | Working `devenv 2.4.0` shell (Elixir 1.18, Pkl 0.32, Node 22), custom `mix-format` and `credo` pre-commit hooks scoped to `service/` verified outside `devenv shell`, and passing `devenv test`. |
| `03-elixir-service.jsonl` | Antigravity (Gemini Neon, High) | Implement the full wire-compatible Elixir broadcast service (`Config`, `Protocol`, `Hub`, `Socket`, `Router`, `Backplane.Redis`/`Subscriber`/`Presence`) and automated tests. | Implemented all modules with backplane disconnect resilience and `max_payload_bytes` on `/ws`; passed `mix format --check-formatted`, `mix credo --strict`, and 36 ExUnit tests (`mix test`). |
| `04-pkl-config.jsonl` | Antigravity (Gemini Neon, High) | Build typed PKL schema (`config/schema.pkl`), local config (`config/local.pkl`), 4 renderers (`config/renderers/*.pkl`), and `config:render` script with zero secrets in PKL. | Single-source-of-truth PKL rendering `docker-compose.yml`, `caddy.json`, `service-config.json`, and `stack.env` into gitignored `generated/`; verified scaling `replicas` 2 -> 3 -> 2 propagated everywhere cleanly. |
| `05-docker-stack-and-failover.jsonl` | Antigravity (Gemini Neon, High) | Create `service/Dockerfile`, wire `stack:up`, `stack:check`, and `stack:down`, verify end-to-end delivery, and prove replica-kill failover. | Built 57.9 MB Alpine OTP release image; fixed `Redix.PubSub` child-spec crash and Caddy `POST` retry bug found during live tests; verified `stack:check` (100% across 2 replicas) and live `kill broadcast-1` failover. |
| `06-graceful-drain.jsonl` | Antigravity (Gemini Neon, High) | Implement the `SIGTERM` graceful drain stretch goal with staggered RFC 6455 `1001` closes to prevent reconnect storms. | Added `DrainConfig` in PKL (`5s` readiness / `10s` window / `5s` close grace -> `20s` `stop_grace_period`) and `BroadcastService.Drain`; 42 ExUnit tests passing and live `docker compose stop broadcast-1` verified 10 clients closing with `1001` evenly across `9.99s` with `ExitCode: 0` and 0 dropped publishes. |
| `07-architecture-and-readme.jsonl` | Antigravity (Gemini Neon, High) | Write the final English documentation (`docs/ARCHITECTURE.md`, root `README.md`, and `ai-log/README.md`) aligned 100% with the repo. | Completed all 12 sections of `docs/ARCHITECTURE.md` (with Mermaid diagrams, AWS capacity math challenging burst max-payload assumptions, and honest gap list), replaced root `README.md`, and indexed all AI sessions here. |

## Moments that mattered

1. **Where the AI was wrong, and how live testing caught two real bugs (`05-docker-stack-and-failover.jsonl`, steps 76–84 at `2026-12-18T20:23:30Z`–`20:24:47Z`, and steps 103–120 at `2026-12-18T20:27:37Z`–`20:30:06Z`):**
   - Because unit tests used a mocked backplane, `Supervisor.child_spec({Redix.PubSub, ...}, ...)` in `service/lib/broadcast_service/backplane/redis.ex` slipped through until real container startup crashed (`Redix.PubSub` does not implement `child_spec/1`), requiring an explicit child-spec map.
   - Later in the same session, when `least_conn` kept routing `POST /publish` to a hard-killed replica, the AI added Caddy `try_duration` to retry on the surviving replica. Running a live failover test exposed a subtle Caddy error: retrying `POST` forwarded an already-closed request body (`http: invalid Read on closed Body`), which with `max_fails: 1` also marked the healthy replica unhealthy. Removing `try_duration` fixed it and enforced the safer rule of not auto-retrying `POST /publish` at the load balancer.

2. **Where I overruled the AI on secrets in PKL (`04-pkl-config.jsonl`, step 22 at `2026-12-18T19:58:38Z`):**
   - The AI's initial `docker_compose.pkl` design embedded `"dev-token"` as a fallback default inside the PKL template. I rejected that before any file was created so zero token values ever exist in PKL files: `docker_compose.pkl` now renders `${PUBLISH_TOKEN:?PUBLISH_TOKEN must be set}`, and the local convenience fallback lives strictly in `devenv.nix` scripts.

3. **Where I overruled the AI on Caddy `unhealthy_status: [503]` (`06-graceful-drain.jsonl`, step 32 at `2026-12-18T20:55:12Z`):**
   - During the graceful-drain design, the AI proposed optionally adding `unhealthy_status: [503]` to Caddy's passive health check for faster ejection during drain. I pushed back because `POST /publish` also returns `503` when Valkey is momentarily unreachable — adding `503` to passive health checks would mark *all* replicas unhealthy on a brief backplane hiccup. Keeping active `/healthz` checks (`2s` interval) inside the `5s` `readinessDelay` gave clean drain ejection without that failure cascade.

4. **Where I redirected the AI before implementation on resilience and `/ws` limits (`03-elixir-service.jsonl`, step 19 at `2026-12-18T19:04:51Z`):**
   - Before writing the Elixir service, I asked for two extra guardrails not explicitly emphasized in the initial proposal: keeping `Backplane.Subscriber` and `Backplane.Presence` alive across Valkey disconnects/restarts without crashing the supervisor, and enforcing `max_payload_bytes` on client WebSocket frames in `GET /ws` (matching `legacy/server.js`) even though client frames are ignored.

5. **Where it surfaced a `devenv 2.4.0` subtlety that we verified outside the shell (`02-devenv-setup.jsonl`, steps 44–109 at `2026-12-18T17:41:33Z`–`17:50:42Z`):**
   - Discovering that `devenv 2.4.0` no longer bundles `git-hooks` by default, that built-in Elixir hooks expect `mix.exs` at the repo root, and that `prek` executes `.git/hooks/pre-commit` from the Nix store even outside `devenv shell` led us to wrap `mix format` and `mix credo` with `pkgs.writeShellApplication` exporting `MIX_HOME` (`.devenv/state/mix`) and `ELIXIR_ERL_OPTIONS="+fnu"`. We verified this empirically outside `devenv shell` against valid, skipped, and intentionally broken Elixir files.

## How you would use AI differently next time

I would run real container/integration smoke tests even earlier (e.g., wiring the real Valkey integration test into the loop right after session 3) instead of relying on mocked unit tests until the Docker step, which would have caught the `Redix.PubSub` child-spec bug immediately. Asking the AI to propose a short design before writing code worked well — every important catch (`dev-token` in PKL, Caddy `503` passive checks, and backplane resilience) happened during those pre-implementation checkpoints, so I would keep that habit and add a quick explicit "what could break in production if this returns 5xx?" check on every config change.
