# Architecture: horizontal WebSocket broadcast

## 1. Summary

The replacement service is a stateless Elixir/OTP WebSocket fanout tier (`service/`) running behind a load balancer (Caddy locally, AWS ALB in production), coordinated through a Valkey (Redis-compatible) Pub/Sub backplane. Each `POST /publish` validates and encodes the JSON envelope once, publishes that pre-serialized binary to the `broadcast:messages` channel, and every replica fans out the shared binary to its local WebSocket processes via a partitioned `Registry` (`BroadcastService.Hub`). Cluster-wide `recipients` counts are approximated from a Valkey presence hash (`broadcast:presence`) refreshed by each replica every 5 seconds. The main trade-off accepted is **at-most-once delivery** with **eventually consistent recipient counts** in exchange for sub-millisecond backplane hops, zero persistence overhead, and trivial horizontal scaling of replicas.

## 2. Goals and non-goals

**Goals:**
- Drop-in wire compatibility with `legacy/server.js` (`GET /ws`, `POST /publish`, `GET /healthz`, 64 KiB payload limit, Bearer auth, identical JSON envelopes and status codes).
- Horizontal scaling: any publish accepted by any replica reaches every connected client on every healthy replica.
- Single source of truth for non-secret configuration via typed PKL schemas (`config/schema.pkl`, `config/local.pkl`) generating Compose, Caddy, service JSON, and script env files.
- Fault isolation and clean rollouts: losing one replica does not interrupt delivery on surviving replicas, and `SIGTERM` triggers a staggered RFC 6455 `1001` drain to avoid reconnect storms.

**Non-goals:**
- Message durability, replay, or catch-up for disconnected clients.
- Per-user rooms, topic routing, or client-to-server messaging (client frames remain ignored).
- Exactly-once delivery or exact real-time global recipient accounting on `POST /publish`.
- Multi-region active-active replication (single-region, multi-AZ AWS deployment).

## 3. Options considered

Every option below was evaluated against the core requirements: 64 KiB max payload, broadcast fanout to all replicas (not partitioned work queues), sub-second p99 latency, and minimal operational overhead for a stateless fanout tier.

| Option | How it works | Pros | Cons | Verdict |
| --- | --- | --- | --- | --- |
| **Valkey / Redis Pub/Sub** | Publisher replica runs `PUBLISH broadcast:messages <frame>`; all replicas hold a `SUBSCRIBE` connection and fan out locally. Same instance stores the `broadcast:presence` hash. | Sub-millisecond latency; zero disk/retention overhead; single lightweight dependency handles both Pub/Sub and presence; managed Multi-AZ via AWS ElastiCache for Valkey (~USD 260/mo). | Fire-and-forget (no replay on disconnect); single backplane failure pauses cross-replica broadcasts (`503` on publish) until failover. | **Chosen** |
| **Native Elixir clustering (Distributed Erlang / `Phoenix.PubSub` PG)** | Replicas form a full-mesh BEAM cluster using Erlang distribution and replicate messages directly node-to-node. | Zero external backplane infrastructure or extra network hop; lowest cost to run. | Requires service discovery, mesh security (cookie/TLS), and split-brain handling; full-mesh chatter and net-tick partitions complicate ECS/ALB autoscaling; harder to swap runtimes later. | **Rejected** |
| **NATS (core Pub/Sub)** | Lightweight subject-based broker; replicas publish and subscribe on a single broadcast subject. | Purpose-built for high-throughput fanout; easy clustering and low memory footprint; tiny payloads/headers. | No native key-value hash without enabling JetStream (which adds Raft cluster complexity); not offered as a native AWS managed service, increasing day-2 ops vs ElastiCache. | **Rejected** |
| **Redis Streams / Apache Kafka** | Append-only durable log; each replica consumes from the latest offset as its own consumer group (or non-group tail reader). | Built-in durability, replay, and backpressure buffering if a replica lags. | Unnecessary storage/retention/compaction cost and higher tail latency for an ephemeral live broadcast; Kafka cluster ops (or MSK cost ~USD 1k+/mo) is disproportionate for 2–10 msg/s. | **Rejected** |
| **PostgreSQL `LISTEN` / `NOTIFY`** | Replicas `LISTEN` on a channel and publishers call `pg_notify(...)`. | Reuses an existing relational DB if one is already present. | **Hard deal-breaker:** `NOTIFY` payload is capped at 8,000 bytes (~7.8 KiB), far below the required 64 KiB contract; would force an extra table write + read round-trip per broadcast. | **Rejected** |

## 4. Chosen design

### Component diagram

```mermaid
flowchart LR
    Pub["Backend Publishers"]
    Clients["WebSocket Clients"]
    LB["Load Balancer: Caddy :8080 local / AWS ALB prod (least_conn)"]

    subgraph R1["Replica broadcast-1 (Elixir / Bandit :8080)"]
        R1Router["Router (/ws, /publish, /healthz)"]
        R1Drain["Drain (:atomics flag)"]
        R1Hub["Hub (Partitioned Registry)"]
        R1Sub["Backplane.Subscriber"]
        R1Pres["Backplane.Presence"]
    end

    subgraph R2["Replica broadcast-2 (Elixir / Bandit :8080)"]
        R2Router["Router (/ws, /publish, /healthz)"]
        R2Drain["Drain (:atomics flag)"]
        R2Hub["Hub (Partitioned Registry)"]
        R2Sub["Backplane.Subscriber"]
        R2Pres["Backplane.Presence"]
    end

    subgraph Valkey["Valkey 8 (:6379)"]
        VPubSub["Pub/Sub channel: broadcast:messages"]
        VHash["Hash: broadcast:presence"]
    end

    Pub -->|"POST /publish (Bearer)"| LB
    Clients <-->|"GET /ws (WebSocket)"| LB

    LB --> R1Router
    LB --> R2Router

    R1Router -->|"PUBLISH + HGETALL"| Valkey
    R2Router -->|"PUBLISH + HGETALL"| Valkey
    R1Pres -->|"HSET 5s / HDEL shutdown"| VHash
    R2Pres -->|"HSET 5s / HDEL shutdown"| VHash

    VPubSub -->|"SUBSCRIBE push"| R1Sub
    VPubSub -->|"SUBSCRIBE push"| R2Sub
    R1Sub -->|"Hub.fanout/2"| R1Hub
    R2Sub -->|"Hub.fanout/2"| R2Hub
    R1Hub -.->|"local WS frames"| R1Router
    R2Hub -.->|"local WS frames"| R2Router
    R1Drain -.-> R1Router
    R2Drain -.-> R2Router
```

### Publish sequence (cross-replica delivery)

```mermaid
sequenceDiagram
    autonumber
    participant P as Publisher
    participant LB as Caddy / ALB
    participant R1 as Replica A (broadcast-1)
    participant V as Valkey (:6379)
    participant R2 as Replica B (broadcast-2)
    participant C as Client on Replica B

    P->>LB: POST /publish (Bearer token, {"data": ...})
    LB->>R1: Forward POST /publish
    Note over R1: Auth check (secure_compare), body <= 64 KiB, encode JSON envelope once (UUID v4 + ISO-8601)
    R1->>V: PUBLISH broadcast:messages json_frame
    par Fanout on all subscribed replicas
        V-->>R1: Pub/Sub message json_frame
        R1->>R1: Subscriber -> Hub.fanout/2 -> local sockets
    and
        V-->>R2: Pub/Sub message json_frame
        R2->>R2: Subscriber -> Hub.fanout/2 -> local sockets
        R2-->>C: WS text frame {"type":"message","id":...,"ts":...,"data":...}
    end
    V-->>R1: {:ok, subscriber_count}
    R1->>V: HGETALL broadcast:presence
    V-->>R1: {"broadcast-1":"10:ts","broadcast-2":"10:ts"}
    Note over R1: Sum entries with (now - ts) <= 15s TTL
    R1-->>LB: 202 {"id":"uuid","recipients":20}
    LB-->>P: 202 {"id":"uuid","recipients":20}
```

### State placement

| Location | State held | Lifetime |
| --- | --- | --- |
| **Replica memory** | Partitioned `Registry` (`BroadcastService.Hub`, partitions = `System.schedulers_online()`) mapping `:clients` to local `WebSock` PIDs; one lightweight BEAM process per WebSocket (`BroadcastService.Socket`); lock-free `:atomics` drain flag (`BroadcastService.Drain`); two `Redix` TCP connections (`RedixCmd` for commands, `RedixPubSub` for subscribe). | Ephemeral; lost on replica exit. `Registry` auto-monitors and cleans up closed socket PIDs. |
| **Valkey** | In-memory Pub/Sub subscription table (`broadcast:messages`) and presence hash (`broadcast:presence` storing `NODE_ID -> "<count>:<unix_ts>"`). Disk persistence (`--save "" --appendonly no`) is intentionally disabled. | Volatile; presence entries expire logically after `presence.ttl` (`15s`) and are removed via `HDEL` on graceful shutdown. |
| **Container mount + env** | Read-only `service-config.json` at `CONFIG_PATH` (`/etc/broadcast/config.json`) generated from PKL; runtime `NODE_ID` and secret `PUBLISH_TOKEN` via environment variables. | Immutable for the lifetime of the container. |

## 5. Contract and delivery semantics

- **Delivery guarantee:** **At-most-once**, both per replica and per client. Valkey Pub/Sub does not buffer or acknowledge delivery to subscribers; `POST /publish` returns `202 Accepted` as soon as Valkey accepts the `PUBLISH` command, before replicas finish writing to client TCP sockets. Duplicates are not produced by normal operation (each publish is serialized once and broadcast on one channel), though a publisher that retries after a network timeout or `502` on a dying replica will generate a new `id` and a second broadcast.
- **Ordering:**
  - *Cannot be reordered once in Valkey:* Valkey serializes all `PUBLISH` commands onto `broadcast:messages` in a single total order. Every replica's `Backplane.Subscriber` receives that stream sequentially and dispatches into `Hub.fanout/2`, which enqueues `{:broadcast, frame}` into each socket process's FIFO BEAM mailbox. Therefore, all clients connected to the same replica — and across replicas — observe broadcasts in the exact same order.
  - *Can be reordered before Valkey:* Two concurrent `POST /publish` requests arriving at different replicas race to reach Valkey; whichever `PUBLISH` arrives first wins the order.
- **Messages during client disconnect:** Dropped permanently. There is no message log, sequence cursor, or replay buffer. When a client reconnects (after a crash or graceful `1001` drain), it receives a fresh `welcome` frame with the new replica's `node` ID and only subsequent broadcasts.
- **`recipients` semantics and consequence for publishers:**
  - In `legacy/server.js`, `recipients` is an integer count of local sockets written to synchronously. Removing the field or changing its type would break typed publishers expecting `{id: string, recipients: number}`.
  - We kept `recipients` as a non-negative integer representing an **eventually consistent cluster-wide estimate**. Each replica's `Backplane.Presence` writes `HSET broadcast:presence <node_id> "<count>:<unix_ts>"` every `5s` (`presence.heartbeatInterval`) and deletes its field via `HDEL` on clean shutdown. On `POST /publish`, after `PUBLISH` succeeds, the replica reads `HGETALL broadcast:presence` and sums entries fresher than `15s` (`presence.ttl`).
  - **Consequences for publishers:** (1) The number is an approximation (up to `5s` stale during connection churn, or up to `15s` over-counted if a replica crashes hard without `HDEL`), not a delivery confirmation. (2) If `HGETALL` fails *after* `PUBLISH` succeeded, the replica logs a warning and falls back to its local `Hub.connection_count/1` instead of failing an already-fanned-out publish. (3) If `PUBLISH` itself fails, `POST /publish` returns `503 {"error":"backplane_unavailable"}` so publishers know the message was not broadcast.

## 6. Failure modes

| Failure | User impact | System behaviour | Detection |
| --- | --- | --- | --- |
| **A replica dies** (hard kill / OOM / host failure) | Clients on the dead replica lose their WebSocket and must reconnect; clients on surviving replicas experience zero interruption. An in-flight `POST /publish` that hit the dead replica gets a `502`/connection error. | Verified in Docker failover test (`docker compose kill broadcast-1`): Caddy passive health check (`max_fails: 1`, `fail_duration: 5s`) immediately ejects the dead upstream on first error and active `/healthz` probes (`interval: 2s`, `timeout: 1s`) keep it out of rotation. Caddy is **not** configured to retry `POST /publish` to avoid duplicate broadcasts; the publisher retries explicitly. The dead replica's stale presence entry ages out after `15s`. | Caddy/ALB 5xx spike and unhealthy target alarm; container exit / ECS task stopped event; sudden drop in reported `connections` on that `node_id`. |
| **The backplane (Valkey) is down or slow** | Existing WebSocket clients stay connected (server RFC 6455 pings every `25s` continue), but no broadcasts arrive while Valkey is unreachable. Publishers receive `503 {"error":"backplane_unavailable"}` after `command_timeout_ms` (`2s`). | Verified in `backplane_resilience_test.exs`: `Redix` and `Redix.PubSub` run with `sync_connect: false` and `exit_on_disconnection: false`, so the supervision tree does not crash-loop. `Subscriber` logs `:disconnected` and automatically resumes `Hub.fanout/2` once `Redix.PubSub` reconnects and re-subscribes. `Presence` catches errors/exits and retries every `5s`. | Spike in `503` on `POST /publish`; `Backplane PubSub disconnected` / `Failed to publish` logs; Valkey health check and ElastiCache CPU/replication metrics. |
| **A slow or stuck client** | The slow client falls behind on frames and eventually disconnects if its TCP connection stalls past `idle_timeout` (`60s`). Other clients are not blocked on the hot path, **unless** the slow client causes node OOM. | **Honest current state:** no slow-consumer eviction policy is implemented yet. `Hub.fanout/2` uses non-blocking `send(pid, {:broadcast, frame})`, so one slow socket does not stall fanout to healthy sockets; however, its BEAM mailbox can grow unboundedly until the peer closes or the replica runs out of memory. Only RFC 6455 pings (`25s`) and `idle_timeout` (`60s`) reap unresponsive peers today. | BEAM memory growth and high `message_queue_len` alerts (to be instrumented; see Section 12). |
| **A deploy (rolling restart)** | Existing clients on a draining replica keep receiving broadcasts during the readiness delay, then receive a clean RFC 6455 `1001` ("going away") close spread evenly over the drain window and reconnect to healthy replicas without a thundering herd. | Implemented and verified in `drain_test.exs` and Docker `stop`: `BroadcastService.Drain` is last in `BroadcastService.Supervisor` so OTP runs its `terminate/2` first on `SIGTERM`. It flips the `:atomics` flag so `/healthz` immediately returns `503` (`status: "draining"`, `Connection: close`) and new `/ws` upgrades get `503`. After `readiness_delay` (`5s`, enforced by PKL `> 2s` LB check interval), `Drain` snapshots and shuffles active socket PIDs, schedules staggered `1001` closes across `window` (`10s`), waits for closure (within `stop_grace_period: 20s`), and lets OTP stop `Bandit`, call `Presence` `HDEL`, and tear down `Hub`. | Structured drain start/complete logs (`scheduled=N, remaining=M`); temporary `503` on `/healthz` during rollout; steady reconnect rate across surviving replicas. |
| **A network partition between replicas** | No impact if both replicas can still reach Valkey (replicas never talk to each other directly; `RELEASE_DISTRIBUTION=none`). If a replica is partitioned from Valkey, its clients silently stop receiving broadcasts while staying connected, and publishes hitting it return `503`. | No inter-replica clustering means no split-brain. **Known gap:** `/healthz` currently checks only the drain flag, not `Subscriber` connection state, so a replica isolated from Valkey stays in LB rotation until fixed (see Section 12). | `Backplane PubSub disconnected` logs + `503` publish errors isolated to a subset of replicas. |
| **A publish burst well above the assumptions** | Publish-to-client latency climbs past the 1s p99 SLO; if sustained with large payloads, replica NICs saturate, TCP send queues back up, and BEAM mailboxes grow. | No ingress rate limiting or backpressure shedding exists yet; Bandit continues accepting `/publish` and fanning out as fast as Valkey and NICs allow. | Rising fanout duration, NIC egress saturation (>80%), BEAM scheduler utilization, and rising p99 delivery latency. |

## 7. Capacity estimate

### Production assumptions (from brief)
- **Peak concurrent connections:** 200,000
- **Publish rate:** 2 msg/s normal; bursts up to 10 msg/s for ~60 s
- **Payload size:** 2 KiB average, 64 KiB maximum (+ ~100 B JSON envelope and WebSocket framing overhead)
- **Latency SLO:** p99 publish-to-client < 1 s
- **Platform:** AWS

### Fanout and bandwidth arithmetic

**Total outbound frames per second:**
- Normal: `2 msg/s * 200,000 = 400,000 frames/s`
- Burst: `10 msg/s * 200,000 = 2,000,000 frames/s`

**Total outbound bandwidth (replicas -> ALB -> clients):**
- **Normal (2 msg/s × 2 KiB):**
  `2 * 2,048 B * 200,000 = 819.2 MB/s` (~781 MiB/s = **6.55 Gbps**)
- **Burst, average payload (10 msg/s × 2 KiB):**
  `10 * 2,048 B * 200,000 = 4,096 MB/s` (~3.81 GiB/s = **32.77 Gbps**)
- **Burst, maximum payload (10 msg/s × 64 KiB):**
  `10 * 65,536 B * 200,000 = 131.07 GB/s` (~122.1 GiB/s = **1,048.6 Gbps ≈ 1.05 Tbps**)

> **Challenging the production assumptions:** Combining **10 msg/s burst × 64 KiB max payload × 200,000 clients** demands **~1.05 Tbps** of sustained egress — even a *single* 64 KiB publish is 13.11 GB (104.9 Gbit), which cannot finish in under 1 s without >105 Gbps of aggregate NIC capacity. On AWS, a single 60-second burst at that rate transfers 7.86 TB out to the internet (~USD 400–670 in egress *per minute*).
>
> **Recommendation:** Treat 64 KiB as a rare upper bound rather than a burst-rate norm, and size the fleet for the realistic burst (`10 msg/s * 2 KiB ≈ 32.8 Gbps`) with headroom for occasional large frames. If frequent 32–64 KiB updates really occur during goal bursts, switch to **delta payloads**, enable WebSocket compression (`permessage-deflate`) where CPU allows, or use a **claim-check event** (broadcast a ~200 B pointer and let clients fetch the full JSON from CloudFront).

### Per-replica sizing (AWS ECS on EC2 + ALB + ElastiCache for Valkey)

**Compute choice:** **AWS ECS on EC2** behind an **Application Load Balancer (ALB)**. Why not Fargate or EKS? Fargate imposes lower per-task network limits, costs more for long-lived high-egress socket fleets, and blocks host `sysctl` / TCP buffer tuning. EKS adds control-plane and CNI operational overhead that is unnecessary for a single stateless service (though the exact same container and sizing work if the organization already standardizes on EKS).

**Target density: 20,000 connections per replica -> 10 active replicas + 2 headroom (N+2) = 12 replicas** across 3 AZs (4 replicas/AZ).

- **Memory per connection:**
  - BEAM `WebSock` process + `Registry` entry: ~12 KiB (payload binaries > 64 B live once on the shared ref-counted binary heap, so fanout does not copy the 2–64 KiB frame per socket).
  - Linux kernel TCP send/receive buffers (tuned for write-mostly broadcast sockets): ~32–38 KiB.
  - Budget: **~50 KiB / connection** (conservative, including transient send-queue headroom).
  - Per replica at 20,000 connections: `20,000 * 50 KiB ≈ 977 MiB (~1.0 GiB)` (+ ~0.5 GiB BEAM/OS base = **~1.5 GiB RAM**, leaving >14 GiB headroom on a 16 GiB node).
- **Per-replica throughput (at 20,000 connections during 10 msg/s × 2 KiB burst):**
  - Frames/s: `10 * 20,000 = 200,000 frames/s` (25,000 frames/s per vCPU on an 8-vCPU host).
  - Egress: `10 * 2,048 B * 20,000 = 409.6 MB/s ≈ 3.28 Gbps` per replica.
- **Instance type:** **`c7gn.2xlarge`** (Graviton3, 8 vCPU, 16 GiB RAM, network-optimized: up to 50 Gbps burst / ~12.5 Gbps baseline). Standard `c7g` instances exhaust baseline network credits during sustained match-night bursts; `c7gn` keeps ~3.8× sustained NIC headroom per replica at peak burst.
- **Backplane (Valkey) throughput:** Valkey fans out once *per replica* (`R = 12`), not per client:
  - Normal (2 msg/s × 2 KiB): `4 KiB/s` in, `12 * 4 = 48 KiB/s` out (~0.4 Mbps).
  - Burst (10 msg/s × 2 KiB): `20 KiB/s` in, `12 * 20 = 240 KiB/s` out (~2.0 Mbps).
  - Burst (10 msg/s × 64 KiB): `640 KiB/s` in, `12 * 640 = 7,680 KiB/s = 7.5 MiB/s` out (~63 Mbps).
  - Presence overhead: `12 / 5 s = 2.4 HSET/s` + `2–10 HGETALL/s` (< 15 ops/s total).
  - A 2-node Multi-AZ **ElastiCache for Valkey** replication group (`cache.r7g.large`, 2 vCPU, 13 GiB) runs at <1% utilization.

### Rough monthly AWS cost estimate (`us-east-1`, on-demand)

| Component | Sizing | Rough monthly cost (USD) |
| --- | --- | --- |
| **Compute (ECS on EC2)** | 12 × `c7gn.2xlarge` (~USD 0.42/hr each) if flat 24/7; ~USD 1,600/mo if scaled to 4 nodes off-peak and 12 on match nights | ~1,600 – 3,680 |
| **ElastiCache for Valkey** | 2 × `cache.r7g.large` Multi-AZ (primary + replica) | ~260 |
| **Application Load Balancer** | 1 ALB + LCU charges (200k conns ≈ 67 active-conn LCUs during match windows) | ~150 – 400 |
| **Data Transfer Out (Internet)** | Dominant cost. Example: 60 peak match hours/mo at 819.2 MB/s ≈ 177 TB/mo (AWS tiered rates USD 0.09 -> 0.05/GB) | ~12,650 |

**Key takeaway:** Compute and Valkey are inexpensive; **AWS internet egress is 3–8× larger than infrastructure cost**, reinforcing the value of compact payloads and/or compression.

## 8. Operating it

### Metrics (day-one targets)
- **Replica (app + BEAM):** `broadcast_active_connections`, `broadcast_publish_requests_total{status}`, `broadcast_publish_duration_ms` (p50/p95/p99), `broadcast_fanout_duration_ms`, `broadcast_backplane_connected` (0/1), `broadcast_drain_active` (0/1), BEAM memory (total / binary / process), max `message_queue_len`, scheduler utilization.
- **Load balancer (ALB):** `ActiveConnectionCount`, `NewConnectionCount`, `HTTPCode_ELB_5XX_Count`, `HTTPCode_Target_5XX_Count`, `TargetResponseTime`, `UnHealthyHostCount`.
- **Backplane (Valkey):** `EngineCPUUtilization`, `NetworkBytesOut`, `CurrConnections`, `ReplicationLag`, `PubSubChannels`.

### Autoscaling signal
- **Primary signal:** Average **`ActiveConnectionCount` per replica** (target **12,000–14,000**, leaving headroom up to 20,000 before scale-out completes), paired with a **scheduled scale-up** 15 minutes before known match kickoffs so capacity is warm before the connection ramp.
- **Secondary guardrail:** Replica **NIC egress utilization > 50%** or **BEAM memory > 65%** triggers scale-out even if connection count is below threshold (protects against larger-than-average payloads).
- **Scale-in policy:** Slow cooldown (e.g., 15 minutes) with graceful drain (`SIGTERM`) so scaling in never causes a reconnect wave.

### Alerts
- **Page (critical):** `POST /publish` 5xx rate > 1% for 1 min; `broadcast_backplane_connected == 0` on any healthy replica for > 15 s; `UnHealthyHostCount >= 2`; synthetic canary probe (a headless `broadcast-check` running every 30 s) fails delivery or p99 > 1 s; replica RAM > 80%.
- **Warn (ticket/Slack):** Average connections/replica > 16,000; single replica `5xx` spike; Valkey failover event; presence heartbeat failure rate > 0.

### Day-one dashboards
1. **Service Golden Signals:** active connections total & per replica, publish RPS & status codes, synthetic end-to-end p50/p95/p99 latency, fanout egress Gbps.
2. **Backplane & Rollout Health:** Valkey pub/sub throughput & CPU, replica `backplane_connected` matrix, `drain_active` state, reconnect rate during deploys.
3. **BEAM & Host Internals:** memory breakdown (processes vs shared binaries), max mailbox queue length, CPU schedulers, NIC drops/TCP retransmits.

### Runbooks (top two incidents)

1. **`POST /publish` returning `503 backplane_unavailable` (Valkey unreachable)**
   - *Verify:* Check ElastiCache primary health/events and replica logs for `Backplane PubSub disconnected` / `Failed to publish`.
   - *Mitigate:* If ElastiCache Multi-AZ auto-failover is in progress (~15–30 s), wait for DNS cutover — `Redix` and `Redix.PubSub` reconnect automatically without restarting replicas. If failover is stuck, trigger manual ElastiCache failover or point `backplane.host` to a standby cluster.
   - *Confirm recovery:* `broadcast_backplane_connected == 1` on all replicas, `POST /publish` returns `202`, and synthetic canary passes.
2. **Replica OOM or latency spike > 1 s during a match burst**
   - *Verify:* Check per-replica egress Gbps, BEAM binary/process memory, and max mailbox length to distinguish NIC saturation from slow-consumer mailbox buildup.
   - *Mitigate:* Immediately raise ECS desired count (pre-warm additional `c7gn.2xlarge` tasks) and verify ALB distributes new connections (`least_conn`). If one publisher is flooding large/high-rate payloads, throttle at the ALB/API gateway or coordinate with the publishing backend. If a single replica is memory-leaking from stuck clients, cycle it via rolling `SIGTERM` drain once spare capacity is online.

## 9. Security

- **Publish authentication:** `POST /publish` requires `Authorization: Bearer <token>`, compared in constant time via `Plug.Crypto.secure_compare/2` (`service/lib/broadcast_service/router.ex`). Missing or mismatched headers return `401`.
- **Client authentication / origin checks:** Matching the legacy contract, `GET /ws` is public and unauthenticated. In production, enforce an `Origin` header allowlist and per-IP WebSocket connection rate limits at AWS WAF / ALB (and add an explicit `Origin` check in `Router` if browsers are the sole clients).
- **TLS termination:** Terminated at AWS ALB (ACM certificates, `wss://` and `https://` externally). Locally, Caddy disables automatic HTTPS (`automatic_https.disable = true`) and binds only to `127.0.0.1:8080` so the local stack is never exposed on LAN interfaces. In production, `/publish` should be exposed only on an internal ALB / VPC security group so backend publishers never traverse the public internet.
- **Rate limits & payload bounds:** `Router` enforces `limits.max_payload_bytes` (`65536` bytes) via both `Content-Length` pre-check and streaming chunk accounting (`413` on overflow), and `WebSockAdapter` applies the same `max_frame_size`. Production should add per-IP connection rate limits and `/publish` RPS limits at ALB/WAF.
- **Secrets handling:** Secrets never appear in PKL files or rendered configs. PKL only names the environment variable (`auth.publishTokenEnvVar = "PUBLISH_TOKEN"`), Compose requires `${PUBLISH_TOKEN:?PUBLISH_TOKEN must be set}`, and production injects the token from AWS Secrets Manager / SSM Parameter Store into ECS task definitions. Backplane access in production should run inside a private VPC subnet with Valkey TLS in-transit encryption and `AUTH`/ACL enabled.

## 10. Migration from the Node service

Because the new service is wire-compatible on `/ws`, `/publish`, and `/healthz`, migration can happen without changing clients or publishers, using a short **dual-publish** phase so no client misses messages while sockets move across:

1. **Stand up in parallel (dark launch):** Deploy the Elixir fleet + ElastiCache Valkey behind its own ALB target group. Run continuous `broadcast-check.mjs` synthetic probes against it to verify cross-replica delivery, latency, and rolling drain under load.
2. **Enable dual-publish on backends (or via a thin fan-out proxy):** For the migration window, publish each message to **both** the legacy Node service and the new Elixir `/publish` endpoint (using the same `PUBLISH_TOKEN`). Clients connected to either stack receive every message.
3. **Shift WebSocket traffic gradually:** Configure weighted routing on `/ws` at the edge ALB/DNS: `1% -> 10% -> 25% -> 50% -> 100%` new connections to Elixir. Existing sockets on Node naturally age out or can be gently cycled once 100% of new `/ws` traffic goes to Elixir. Monitor p99 delivery latency, reconnect rates, and error budgets at each step.
4. **Cut over publishers & retire Node:** Once `GET /healthz` on the legacy Node process reports `0` connections (and stays at 0 for a full match cycle), stop publishing to Node and decommission it.

**Rollback:**
- During steps 2–3, rollback is instant: shift `/ws` weight back to `100%` Node (because dual-publish is still active, clients reconnecting to Node immediately receive broadcasts) and terminate Elixir replicas gracefully (`SIGTERM` drain) to move clients back smoothly.
- Keep the Node instance warm and dual-publish toggleable for 24–48 hours after step 4 so a post-cutover regression can revert in minutes.

## 11. Language and tooling choices

- **Language chosen: Elixir (1.18 / OTP 27).**
  - **Prior experience:** None professionally (or personally) with any of the four candidate languages (Clojure, Elixir, Scala, Rust) before this challenge.
  - **Pros for this problem:**
    - One preemptive BEAM process per WebSocket gives clean fault isolation (one bad socket cannot crash the hub) at a small per-connection memory footprint.
    - Shared off-heap reference-counted binaries (`> 64 B`) mean each 2–64 KiB broadcast frame is JSON-encoded once and fanned out across thousands of local socket processes with zero payload copying.
    - OTP supervision trees and reverse-order shutdown made the `SIGTERM` graceful drain (`BroadcastService.Drain`) and backplane reconnect isolation clean and testable.
    - Partitioned `Registry` (`keys: :duplicate`) plus `Bandit` / `Plug` / `WebSock` / `Redix` keeps the entire service compact (12 modules, ~1.5k LOC including docs/typespecs) with minimal runtime dependencies.
  - **Cons for this problem:**
    - BEAM process mailboxes are unbounded by default, so slow-consumer backpressure has to be built explicitly (not enforced by the runtime).
    - Higher per-connection memory and lower raw single-core throughput than compiled native code (Rust/Go), plus a smaller hiring pool for most engineering orgs.
- **What I would choose if the list were open: Go.**
  - For a small stateless WebSocket fanout edge proxy with minimal business logic, Go offers the best operational trade-off: lower per-connection memory, a single small static binary with fast cold starts, native bounded channels (`select` non-blocking send to drop/evict slow consumers in a few lines), first-class AWS/OpenTelemetry tooling, and broad team familiarity. Elixir would remain my top pick if this service were expected to grow into stateful rooms, per-user presence, or collaborative channels.
- **Load balancer (Caddy 2.9):** Consumes native JSON rendered directly from PKL (`generated/caddy.json`), handles WebSocket upgrades out of the box, and supports `least_conn` plus both active (`/healthz`) and passive (`max_fails: 1`) health checks in a ~50-line config.
- **Backplane (Valkey 8):** Open-source Redis-compatible server that provides sub-millisecond Pub/Sub fanout and the `broadcast:presence` hash in a single container locally and maps 1:1 to AWS ElastiCache for Valkey.
- **PKL consumption strategy & `generated/`:** `config/render.pkl` renders four static artifacts into `generated/` (`service-config.json`, `caddy.json`, `docker-compose.yml`, `stack.env`). The Elixir service reads `generated/service-config.json` mounted read-only at `CONFIG_PATH` and validates it at startup (`BroadcastService.Config`), avoiding an unofficial Elixir PKL binding or bundling the PKL CLI into the minimal Alpine runtime image. `generated/` is gitignored (not committed) because every file in it is a deterministic build artifact of `config:render`, preventing config drift and noisy PR diffs (`stack:up` renders automatically if missing). Secrets never live in PKL — only the env var name `PUBLISH_TOKEN` is declared in `config/schema.pkl`.
- **devenv setup (`devenv.nix`):** Pins Elixir/OTP, `pkl`, `nodejs_22`, pre-commit hooks (`mix format --check-formatted`, `mix credo --strict`), and the four required scripts (`config:render`, `stack:up`, `stack:check`, `stack:down`) so a clean machine needs only Nix and Docker.

## 12. What I would do next

Honest gap list of what is missing or fragile today and what I would tackle in the next week before production:

1. **Slow-consumer policy + test:** Bound per-socket buffering (e.g., check `Process.info(pid, :message_queue_len)` or track a bounded queue before pushing frames) and close chronically slow clients with RFC 6455 `1008`/`1011` so a handful of stalled mobile clients cannot OOM a replica.
2. **Backplane-aware readiness probe:** Split `/livez` (process alive) from `/healthz` (ready to serve) so `/healthz` returns `503` when `Backplane.Subscriber` is disconnected from Valkey, preventing the LB from routing traffic to a partitioned replica.
3. **Observability (OpenTelemetry + structured logs):** Instrument `active_connections`, `publish_duration_ms`, `fanout_duration_ms`, `backplane_connected`, and `drain_active` via `:telemetry` + OTel/Prometheus, and switch Logger to structured JSON output.
4. **Real load test at target density:** Benchmark 20k–50k concurrent connections per container (tuning BEAM `+P`, `ulimit -n`, `net.core.somaxconn`, and TCP buffers) to validate actual memory/socket and p99 latency rather than relying solely on back-of-envelope math.
5. **Production hardening & security:** Add Valkey TLS + ACL/AUTH support in `Backplane.Redis`, dual-token rotation for `PUBLISH_TOKEN` (current + next token), optional WebSocket `Origin` validation, and `/publish` rate limiting.
6. **Production PKL profile & CI pipeline:** Add `config/prod.pkl` amending `config/schema.pkl` for AWS ECS parameters, and run `pkl eval`, `mix format --check-formatted`, `mix credo --strict`, `mix test --include redis`, and `stack:check` in CI.
