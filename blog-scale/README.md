# SIS #4 — Scale-out and resilience (T10 Blog Platform)

> Extend the service with caching, asynchronous processing (Kafka) and resilience patterns, deploy it to Kubernetes
> with horizontal pod autoscaling, run a load test and submit a bottleneck analysis.

This module (`blog-scale/`) turns the SIS #3 database (`../blog-db`: PostgreSQL 18 primary + streaming replica,
5 M posts) into a horizontally scalable service:

| Requirement | What was built |
|---|---|
| Caching | Redis cache-aside of finished JSON responses, with single-flight, TTL jitter and a circuit breaker |
| Asynchronous processing | Transactional outbox → Kafka (KRaft); 3 consumer groups: comment counter, cache invalidator, notifier |
| Resilience patterns | Timeouts, retries with backoff and jitter (transient errors only), circuit breakers, bulkheads, rate limiter, load shedding, graceful shutdown, probes |
| Kubernetes + HPA | Docker Desktop Kubernetes (kubeadm); api 2–8 pods, worker 1–3 pods, scaled on CPU by metrics-server |
| Load test | k6 as an in-cluster Job, open-model arrival rate; a monitor samples the server side every 5 s |
| Bottleneck analysis | [Section 6](#6-bottleneck-analysis): capacity curve, CPU-per-request breakdown, seven bottlenecks found and fixed |

**Contents:** [1 Architecture](#1-architecture) · [2 Patterns](#2-patterns-and-why) · [3 Kubernetes](#3-kubernetes) ·
[4 How to run](#4-how-to-run) · [5 Results](#5-load-test-results) · [6 Bottleneck analysis](#6-bottleneck-analysis) ·
[7 Defense notes](#7-defense-notes)

---

## 1. Architecture

```
                          Kubernetes (Docker Desktop, 1 node: 8 vCPU, 7.6 GiB)
   k6 Job  ──HTTP──►  Service blog-api (L4) ──►  blog-api pods (2..8, HPA)  ──GET/SET──►  Redis
   (load)                                         │  reads ─────────────────────────────►  pg-replica ┐
                                                  │  writes + outbox row (1 transaction) ►  pg-primary │ outside the
                                                  ▼                                                     │ cluster
                                         blog-worker pods (1..3, HPA)                                   │ (SIS #3
                                           OutboxRelay: outbox ──► Kafka (blog.posts, blog.comments)    │ docker
                                           CommentCounter  ◄── Kafka  ──► batched UPDATE post ────────► │ compose)
                                           CacheInvalidator ◄── Kafka ──► DEL feed/comments keys in Redis
                                           Notifier        ◄── Kafka  (stub: 2 ms "send")
```

One image, two roles (`BLOG_ROLE`):

* **api** — the 6 REST endpoints. Talks only to Redis and PostgreSQL, **never to Kafka**: a Kafka outage cannot fail
  a user request.
* **worker** — no HTTP traffic: moves outbox rows to Kafka and runs the consumers. Scaled separately (Kafka work and
  HTTP work have different bottlenecks).

| Endpoint | Purpose | Cache |
|---|---|---|
| `GET /v1/posts/{id}` | one post | `post:{id}`, 10 min |
| `GET /v1/authors/{id}/posts?limit&cursor` | author feed (keyset pages) | first page only, `feed:{id}`, 60 s |
| `GET /v1/posts/{id}/comments?limit&cursor` | top-level comments | first page only, `comments:{id}`, 30 s |
| `GET /v1/comments/{id}/replies` | replies | not cached (long tail) |
| `POST /v1/posts` | create post (`Idempotency-Key` header) | — |
| `POST /v1/posts/{id}/comments` | add comment / reply (`Idempotency-Key`) | — |

Why REST and not the SIS #2 gRPC: a Kubernetes Service balances **connections** (L4). gRPC keeps one HTTP/2
connection per client, so all requests of a client stick to one pod and new HPA pods get nothing. With HTTP/1.1
keep-alive pools of many connections, the L4 Service spreads load without a service mesh.

**Ids** are Snowflake ids (`time | node | sequence`): generated in the pod, no DB round trip, sortable by time. The
node number is leased from a PostgreSQL sequence (`node_id_seq`), so every new HPA pod gets a unique one. They exceed
2^53, so the JSON carries them as **strings** (JavaScript would round them).

## 2. Patterns and why

### 2.1 Cache-aside in Redis (`core/ResponseCache.java`)
`GET key → hit: return the stored JSON` / `miss: load from the DB, SET with TTL`. The finished JSON is stored, so a hit
costs one GET and no serialisation.

* **Shared Redis, not a cache inside each pod**: the HPA adds pods exactly when load is high; a new pod with an empty
  local cache would send all its traffic to the DB at the worst moment.
* **Single-flight** per key per pod: when a hot key expires, only one request loads it; the others wait for that result
  (no cache stampede).
* **TTL jitter ±10 %**: keys written together do not expire together.
* **Invalidation by deletion, asynchronously** (Kafka `CacheInvalidator`): a new post deletes `feed:{author}`, a new
  top-level comment deletes `comments:{post}`. Delete, never update: two concurrent updates could leave the older value.
  The short TTL bounds staleness if an event is late. `post:{id}` is *not* invalidated by new comments: its
  `comment_count` may be up to 10 min old — an accepted trade-off for the hottest key.
* **Circuit breaker `redis`**: Redis down → stop calling it for 5 s and serve from the DB. The cache is an
  optimisation, its failure must cost latency, not errors. (See [6.3](#63-the-cache-breaker-feedback-loop) for the
  limit of this idea under CPU overload.)

### 2.2 Transactional outbox + Kafka (`worker/*`)
Writing the comment and publishing "CommentAdded" must both happen or neither. A Kafka send inside the request cannot
be atomic with the DB commit (dual-write problem). So:

1. The API inserts the comment **and** an `outbox` row in **one DB transaction**.
2. `OutboxRelay` (worker): `SELECT … FOR UPDATE SKIP LOCKED LIMIT 500` → send to Kafka → wait for acks (`acks=all`,
   idempotent producer) → `DELETE` → `COMMIT`. `SKIP LOCKED` lets several worker pods share the work.
3. Delivery is **at least once** (crash after send, before delete → resent). Consumers are therefore **idempotent**:
   `CommentCounter` records each `comment_id` in `comment_counted` with `ON CONFLICT DO NOTHING RETURNING`, and only
   newly inserted ids are counted.

What it removed from the hot path: SIS #3 did `UPDATE post SET comment_count = comment_count + 1` inside every
AddComment — a **row lock on the hot post** that serialised all comments on popular posts. Now the request only takes
the FK check's `FOR KEY SHARE`, and the counter applies **one batched UPDATE per post per batch**
(`UPDATE post … FROM unnest(ids, counts)`, sorted by id to avoid deadlocks).

Topics: `blog.posts` (key = authorId) and `blog.comments` (key = postId), 6 partitions — the key keeps all events of
one post in order on one partition; 6 partitions allow up to 6 consumers per group.
Errors: exponential backoff 0.5 s → 10 s, retried forever (nothing is silently skipped); unparsable messages are
logged and skipped (a poison message must not block a partition).

### 2.3 Resilience4j (`core/BlogService.java`, `application.yml`)

| Pattern | Setting | Why |
|---|---|---|
| **Timeouts everywhere** | Hikari `connectionTimeout` 1 s, `statement_timeout` 2 s, Redis command 250 ms, Kafka `delivery.timeout` 10 s | a slow dependency must not hold a thread forever |
| **Retry** | 3 attempts, 20 ms × 2, jitter 0.5; **only** transient SQL errors (08xxx, 40001, 40P01, 57P01) | retrying "pool exhausted" or a 404 would multiply load exactly when the system is overloaded (retry storm) |
| **Circuit breakers** | `db-read`, `db-write` (50 % failures or 80 % calls > 1 s → open 5 s), `redis` | stop hammering a dead dependency; give it time to recover; fail fast |
| **Bulkheads** | `db-read` 48 concurrent, `db-write` 24, max wait 10 ms | a burst cannot occupy all 200 Tomcat threads waiting for 16 DB connections; excess gets an immediate 503 |
| **Rate limiter** | writes 300/s per pod, no wait → 429 | protects the primary from a write flood |
| **Load shedding** | 503 + `Retry-After: 1` for bulkhead full / breaker open / DB down | fast "no" instead of a slow timeout: the client can retry elsewhere |
| **Idempotency keys** | `Idempotency-Key` + SHA-256 of the body; replay → 200 `replayed`, other body → 409 | client retries never create duplicates |

Decoration order: reads `Retry(CircuitBreaker(Bulkhead(call)))`, writes `RateLimiter(Retry(CircuitBreaker(Bulkhead(call))))`.
The bulkhead is innermost so a rejected call is not retried in a loop; the breakers ignore `BlogError` (404/400/409:
the client's fault, not the DB's) and `BulkheadFullException`.

### 2.4 Graceful shutdown and probes
`preStop: sleep 5` (Kubernetes removes the pod from the Service meanwhile) → Spring stops accepting, finishes in-flight
requests (max 20 s) → exit; `terminationGracePeriodSeconds: 40`. Liveness checks only "is the JVM alive" — **not** the
DB: a DB outage must not make Kubernetes restart every pod. Probes run on a separate management port (8081): see
[bottleneck 3](#62-bottlenecks-found-measured-and-fixed).

## 3. Kubernetes

| Manifest | Content |
|---|---|
| `00-namespace.yaml` | namespace `blog` |
| `10-config.yaml` | ConfigMap (DB URLs, Redis, Kafka, cache on/off) + Secret (DB credentials) |
| `15-postgres.yaml` | Services `pg-primary`/`pg-replica` **without selector**; `deploy.sh` writes their EndpointSlices with the compose containers' IPs |
| `20-redis.yaml` | Redis 7.4, `maxmemory 256mb allkeys-lru`, no persistence (it is a cache) |
| `30-kafka.yaml` | Kafka 3.8 KRaft (no ZooKeeper), 1 broker, StatefulSet + 2 GiB PVC |
| `40-api.yaml` | api Deployment (rolling update `maxSurge 1, maxUnavailable 0`) + LoadBalancer Service `:18081` |
| `50-worker.yaml` | worker Deployment |
| `60-hpa.yaml` | HPA api 2–8 @ 70 % CPU (fast scale-up, 60 s scale-down window); worker 1–3 |

**Resources.** api: request 500m CPU / 448Mi, limit 768Mi memory, **no CPU limit**; worker 250m / 384Mi. The HPA's
70 % is measured against the CPU *request*.

**Connection budget** (PostgreSQL `max_connections = 300` on each server):

| | per pod | max pods | total |
|---|---:|---:|---:|
| api → primary | 8 | 8 | 64 |
| api → replica | 16 | 8 | 128 |
| worker → primary | 4 | 3 | 12 |
| **primary / replica** | | | **76 / 128** of 300 |

`maxReplicas` is therefore not only a CPU decision: more pods = more connections. Beyond this a pooler (PgBouncer)
would be needed.

## 4. How to run

```powershell
cd ..\blog-db; docker compose up -d                 # SIS #3 database (primary + replica)
docker exec -i pg-primary psql -U blog -d blog -f - < ..\blog-scale\sql\20_scale.sql   # once: outbox, dedupe, node_id_seq
cd ..\blog-scale
bash scripts/deploy.sh                               # build jar + image, metrics-server, apply k8s/, verify DB connections
curl http://localhost:18081/v1/posts/7184659251200000
```

Load tests (results land in `results/`: `<name>_report.md`, `<name>_timeline.png`, `<name>_monitor.csv`, `summary.csv`):

```powershell
bash scripts/run_k6.sh capacity4 MODE=steps STEP=60s WRITE_RPS=100       # capacity curve (pin the HPA first)
bash scripts/run_steady_pair.sh 800 40                                   # cache on vs off, 4 pinned pods
bash scripts/run_k6.sh ramp_hpa MODE=ramp LOW=200 MID=700 PEAK=1100 WRITE_RPS=35
bash scripts/chaos.sh 500 25                                             # Redis down, Kafka down, pod kill
```

`scripts/monitor.py` (every 5 s): pods, HPA, server-side RPS and p50/p95/p99 from the pods' Micrometer histograms,
5xx/s, cache hit %, DB connections, outbox backlog, Kafka lag. `scripts/cpu_sample.sh` (every 10 s): CPU of every pod
and of both PostgreSQL containers.

## 5. Load test results

Environment: one laptop. Docker Desktop VM = **8 vCPU, 7.7 GiB** hosting *everything*: Kubernetes control plane,
2–8 api JVMs, worker, Kafka, Redis, both PostgreSQL servers **and the k6 load generator**. Workload = the T10 mix:
reads GetPost 35 % / Feed 30 % / Comments 30 % / Replies 5 %; writes CreatePost 30 % / AddComment 70 % (20 % replies,
5 % sent twice with the same idempotency key); 80 % of traffic on the hot set (1000 newest posts, 1000 authors).
k6 uses an **open model** (constant arrival rate): a slow server shows up as latency and *dropped iterations*, not
as a politely lower request rate (no coordinated omission). Client latency (k6) includes queueing in k6 itself;
server latency (monitor) is measured inside the pods.

### 5.1 Capacity curve (`results/capacity4_*`) — 4 api pods, warm cache, reads stepped every 60 s

| Offered reads/s | Served (server) req/s | Server p99 | Node CPU | Cache hit |
|---|---:|---:|---:|---:|
| 500 | 550–950 | 35–90 ms | 55–72 % | 60 % |
| 1000 | 1000–1400 | 30–160 ms | 55–72 % | 66–70 % |
| 1500–2000 | **1400–1900 (peak)** | 150–450 ms | 73–89 % | 70 % |
| 3000 | **650–990 (falls)** | 110–540 ms | 75–85 % | 60–66 % |
| 4000 | **430–740** | 110–200 ms | 78–84 % | 55–60 % |

Whole run: 389 990 requests, **0.01 % errors**, client p50 29 ms / p99 402 ms, 39 772 dropped iterations (k6 could not
start requests on schedule at the top steps). **Peak capacity of this machine ≈ 1.6–1.9 k req/s; beyond it throughput
falls** (congestion collapse, [6.1](#61-the-main-bottleneck-cpu-of-a-single-node)).

### 5.2 Cache on vs off — 800 reads/s + 40 writes/s, 3 min, 4 pinned pods (`steady_cache_*`, `steady_nocache_*`)

| | Cache ON | Cache OFF |
|---|---:|---:|
| achieved req/s | 791 | 834 |
| client p50 / p95 / p99 | 224 / 966 / 1593 ms | **23 / 228 / 401 ms** |
| server p99 (avg of 5 s windows) | 850 ms | **154 ms** |
| errors (503) | 5.8 % | **0 %** |
| cache hit rate | 8 % | — |
| api CPU | 3.39 cores | 2.35 cores |
| replica CPU | 0.78 cores | 0.76 cores |

The cache **lost** on this day — the opposite of the design intent, and the most instructive result. Diagnosed in
[6.3](#63-the-cache-breaker-feedback-loop): the machine was memory-starved (Windows 0.4–1.1 GB free, VM swapping) and
CPU-oversubscribed; Redis calls (0.6 ms on the wire) waited ~100 ms for a CPU, the `redis` breaker read that as "Redis
is sick" and opened, and every read paid Redis-timeout **plus** DB. The same cache gave 60–70 % hits and stable
latency in the capacity run the day before. A first attempt at 1200 reads/s (`*_1200`) collapsed in both modes.

### 5.3 HPA ramp (`results/ramp_hpa_*`) — reads 200 → 700 → 1100 → 200/s, writes 35/s, HPA api 2–6

`maxReplicas` was lowered from 8 to 6 for this run: the VM had ~2.2 GB available and 8 JVMs could trigger the VM's
OOM killer.

| t (s) | Event | api pods ready / HPA desired | served req/s | server p99 |
|---:|---|---|---:|---:|
| 0–120 | 200 → 700 reads/s | 2 / 2 | 255–570 | 34–112 ms |
| 140 | CPU 108 % of request → HPA scales up at once | 2 / **4** | 534 | 201 ms |
| 140–215 | **new pods starting (JVM boot + JIT on a busy node)** | 2 / 4 | 560–850 | 180–447 ms |
| 216–221 | new pods ready, **76 s after the decision** | **4** / 4 | 730–850 | **112 ms** |
| 266 | 1100 reads/s, node CPU ~89 % → HPA wants 6 | 4 / **6** | 680 | 626 ms |
| 266–600 | **the 2 extra pods never became ready** (startup probe failures on a saturated node) | 4 / 6 | 350–690 | 540–716 ms |
| 604–702 | load falls; desired flaps 3 → 5 → 3 | 3 / 3–5 | 215–840 | 450–540 ms |
| 750–840 | low load | 3 / 3 | 370–540 | 224 ms |

What it shows:
* **Scale-up works, but costs ~75 s** (scheduling + JVM start-up + JIT) — during which the existing pods carry the
  load alone. The 60 s scale-down window plus CPU spikes from starting pods made the desired count **flap**.
* **At the peak the node itself was saturated**, so extra pods could not even start: the HPA asked for capacity that
  the node did not have ([6.1](#61-the-main-bottleneck-cpu-of-a-single-node)). Pod autoscaling without node
  autoscaling only redistributes the same 8 cores.
* No liveness restarts and few 503s (≤ 15/s at the worst moment): the probe/GC fixes held; overload showed up as
  latency, not as crashes.

### 5.4 Failure tests — CHAOS_PLACEHOLDER

## 6. Bottleneck analysis

### 6.1 The main bottleneck: CPU of a single node

CPU per component at the capacity peak (~1600 req/s served, `capacity4_cpu.csv`, metrics-server + `docker stats`):

| Component | CPU | CPU-ms per request |
|---|---:|---:|
| api pods (Tomcat, Spring MVC, Resilience4j, Redis client, JSON) | 1.89 cores | 1.19 |
| **k6 load generator (same node!)** | 1.15 | 0.73 |
| PostgreSQL replica (cache misses ≈ 30 % of reads) | 0.89 | 0.56 |
| PostgreSQL primary + Kafka + worker + Redis | 0.86 | 0.54 |
| **sum of measured processes** | **4.8 cores** | **3.0** |
| node total (`kubectl top node`) | ~6.8 cores (85 %) | |

The ~2 unaccounted cores are the kernel network stack, kube-proxy NAT/conntrack, dockerd/containerd, kubelet, the API
server and the monitoring itself. At idle the node already uses ~1.9 cores while pods use 0.5.

* **The T10 target cannot fit on this hardware:** 4200 req/s × 3 CPU-ms ≈ 12.6 cores + ~2 cores overhead ≈ 14–15
  cores, the VM has 8 and shares them with its own load generator.
* **Congestion collapse past the knee:** CPU per request rises from 3.0 ms (1600 req/s) to 5.1 ms (820 req/s served
  while 3000 offered) and 7.0 ms (530 served while 4000 offered). More runnable threads than cores → context switches,
  GC threads and Redis I/O threads waiting for a CPU, timeouts, retried work. The 5-minute load average reached **43
  on 8 vCPUs** during the runs.
* **The HPA cannot fix this.** Pods on the same node share the same 8 cores. Worse: each new JVM costs **~1.3 cores for
  1–2 minutes** of start-up and JIT warm-up (measured: new pods at 1241–1298m while not yet serving), so scaling out
  *during* saturation first reduces capacity. Horizontal pod autoscaling needs **a cluster autoscaler** (new nodes),
  and scale-up must start *before* saturation (lower CPU target, or scale on RPS/latency).

### 6.2 Bottlenecks found, measured and fixed

The first load tests collapsed (66 % errors, p99 22 s). Each cause below was found by measurement, fixed, and the fix
verified. They are kept in the manifests/code as comments.

| # | Symptom | Measured cause | Fix | Effect |
|---|---|---|---|---|
| 1 | DB pools exhausted at only 50 writes/s | `host.docker.internal` goes through Docker Desktop's **user-space proxy**: pgbench from a pod = **5 345** round trips/s, 6.0 ms | Services without selector + EndpointSlices → container IPs (one in-kernel NAT) | **36 855** round trips/s, 0.87 ms (**7×**) |
| 2 | JVM frozen; Hikari "*housekeeper delta = 1m5s*" | JVM ergonomics picked **SerialGC** (< 1792 MB memory = "not a server-class machine"): minor pauses **172 ms** avg, full GC **1.44 s**, all threads stopped | `-XX:+UseG1GC -XX:MaxGCPauseMillis=100` in the image | concurrent collection, short pauses |
| 3 | Pods restarted under load ("failed liveness probe"), capacity dropped exactly at peak | liveness on the **busy port 8080** behind 200 request threads, Kubernetes' default **1 s timeout** | actuator on **port 8081** (own connector), liveness timeout 3 s × 6 | no liveness restarts in later runs |
| 4 | Throttled pods, missed probes | **CPU limit 1.5** → CFS throttling freezes the whole JVM | no CPU limit, fairness via requests | |
| 5 | HPA wanted 6 pods, 3 stayed `Pending` | memory request 640Mi × pods > node allocatable ("Insufficient memory") | request 448Mi (measured ~220–350 Mi) | 8 pods fit by requests (the ramp used max 6: VM memory) |
| 6 | Cache hit 0 % under load | Redis timeout 100 ms + slow-call rule 50 ms: busy-CPU latency opened the breaker | 250 ms timeout, 200 ms slow-call rule | partial — see 6.3 |
| 7 | New pods never ready; startup probe killed them | JVM start-up on a saturated node > 120 s | (finding) scale before saturation; warm-up | |
| 8 | Service to the node IP timed out | **double NAT**: kube-proxy rewrote to `node:15432`, the kernel NATs a connection once, Docker's rewrite never ran | EndpointSlice → container IP:5432 | `deploy.sh` now fails if pods hold no DB connections |

Tooling bugs that hid all of this (worth stating honestly): the monitor's metric regex stopped at the first `}`, but
label values contain braces (`uri="/v1/posts/{id}"`), so only `POST /v1/posts` was counted (≈30 req/s instead of
≈1000); and cache-error counters with an extra `cause` tag were silently dropped by Prometheus (all series of one
metric must share label keys). Both fixed.

### 6.3 The cache-breaker feedback loop

A circuit breaker judges a dependency by **client-side** latency, which includes the client's own CPU queueing. Under
local overload:

```
node CPU saturated → Redis GET (0.6 ms on the wire, measured with redis-cli --latency) waits ~100 ms for a CPU
  → timeouts / slow calls → breaker "redis" opens → every read goes to PostgreSQL (more expensive than a cache hit)
  → more CPU per request → more queueing → ...
```

Measured at only 300 req/s right after an overloaded run: successful Redis calls averaged **103 ms**, failed ones
**3.8 s**; 1 247 timeouts and 5 152 breaker-open bypasses vs 4 714 hits. A fallback that is **more expensive** than the
call it replaces amplifies overload instead of absorbing it. What bounds it here is the DB bulkhead (48 concurrent, then
an immediate 503). Better designs, in order of value:

1. Count only **connection failures** (Redis really down) toward the cache breaker, not timeouts.
2. When the cache is unavailable, **shed load** (bounded DB fallback, then 503) rather than send everything to the DB.
3. A small **in-process L1 cache** (e.g. Caffeine, 1–5 s TTL) for the hottest keys: no network, no event-loop thread.
4. Above all: keep the node below saturation (capacity planning, autoscale earlier).

Cache efficiency also depends on **requests per key × TTL**: at 300 req/s each hot post's comment page is requested
~0.07 times/s, so with a 30 s TTL about half of the lookups miss anyway; at 1000–1600 req/s the hit rate was 60–70 %.
The 20 % uniform traffic over 5 M posts never hits.

### 6.4 What would reach the T10 target (4000 read / 200 write RPS, p99 < 120 ms)

| Change | Expected effect |
|---|---|
| Run k6 on a separate machine | frees ~1.15 cores (24 % of the measured work) |
| ≥ 3 worker nodes + cluster autoscaler; HPA target 50–60 % or on RPS | real horizontal capacity; scale-up before saturation |
| PostgreSQL on its own hosts (managed DB), more read replicas | removes ~0.9 cores of DB CPU from the app node, scales misses |
| L1 in-process cache + breaker counting only connection errors | cheaper hits, no feedback loop |
| PgBouncer in transaction mode | lets pods × pool exceed `max_connections` |
| Tune the api: smaller Tomcat pool (≈ 50), virtual threads (Java 21) | less context switching at saturation |

With ~3 CPU-ms per request, 4200 req/s needs ≈ 13 cores of application + DB work: three 8-vCPU nodes with k6 and the
databases elsewhere would leave ~40 % headroom.

## 7. Defense notes

* **Why the outbox and not "send to Kafka after commit"?** The process can die between commit and send → event lost.
  The outbox makes "row written" and "event will be published" one atomic fact.
* **At-least-once, effectively-once**: duplicates happen (crash after send, before delete); `comment_counted` turns
  them into no-ops.
* **Why does the API never talk to Kafka?** Availability: Kafka down = writes still succeed (backlog grows in the
  outbox, see 5.4).
* **Why is liveness not checking the DB?** A DB outage would restart every pod (restart storm) and fix nothing.
* **Why no retry on "pool exhausted"?** It means overload; retries multiply the load (retry storm).
* **Why 503 + `Retry-After` and not wait?** Fast failure frees the thread; a slow failure holds a thread and a
  connection and makes the overload worse.
* **Why can HPA make things worse?** New pods cost CPU to start (~1.3 cores × 1–2 min here) and pods on one node share
  its CPU; pod autoscaling needs node autoscaling.
* **The most important lesson of the measurements:** the first collapses were caused by the platform (proxy, GC
  ergonomics, probes, double NAT), not by the code under test — measure each layer (pgbench, redis-cli, GC metrics,
  per-process CPU) before tuning the application.
