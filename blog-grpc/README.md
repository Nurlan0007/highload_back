# Blog platform: gRPC protocol implementation (SIS #2)

Implements the service interface of the blog-platform system design (posts + comments) over
**gRPC / HTTP-2 / protobuf**, with idempotency, timeouts and retries, plus a **REST/JSON baseline**
and a benchmark of latency and payload size.

```
src/main/proto/blog.proto        the contract (single source of truth, generates Java stubs)
src/main/java/kz/blog/
  core/    BlogLogic    use cases + cache-aside (shared by gRPC AND REST -> fair comparison)
           BlogStore    stand-in for PostgreSQL (tables, indexes, keyset pagination, idempotency table)
           SimCache     stand-in for Redis (TTL + jitter, single-flight, DEL)
           SelfCheck    no-network test of the business logic
  grpc/    BlogGrpcService  server adapter      BlogClient  client: deadlines + retry + backoff
           FaultInjector    failure injection for the demo
  rest/    RestServer       REST/JSON baseline (same API as in the drawing)
  app/     ServerMain  DemoMain  BenchMain  Seed
plot.py                          charts from the benchmark CSVs
```

## Requirements
JDK 17+ and Maven 3.8+ (`java -version`, `mvn -version`). Python 3 + `matplotlib pandas` only for the charts.
No Docker, PostgreSQL or Redis needed: the store and cache run in memory (see "Going further").

## Run it

All commands are run from this folder. (PowerShell: put each `-D...` in quotes, e.g. `"-Dexec.mainClass=kz.blog.app.DemoMain"`.)

```bash
# 0. build (downloads dependencies, generates the gRPC stubs from blog.proto)
mvn -q compile

# 1. sanity test of the business logic (idempotency under 200 concurrent retries, pagination, cache)
mvn -q exec:java -Dexec.mainClass=kz.blog.core.SelfCheck

# 2. PROOF for the report: timeouts + retries + idempotency under injected failures
mvn -q exec:java -Dexec.mainClass=kz.blog.app.DemoMain

# 3. start the servers   (terminal 1)   gRPC :9090  +  REST :8080
mvn -q exec:java -Dexec.mainClass=kz.blog.app.ServerMain

# 4. benchmark gRPC vs REST   (terminal 2, while the server runs)
mvn -q exec:java -Dexec.mainClass=kz.blog.app.BenchMain
#    quicker run:  -Dexec.args="--warmup 500 --calls 2000"

# 5. charts for the report -> results/latency.png, throughput.png, payload.png
pip install matplotlib pandas
python plot.py
```

Try the REST side by hand while the server is running:

```bash
curl "localhost:8080/v1/authors/1/posts?limit=3"
curl -X POST localhost:8080/v1/posts -H "Idempotency-Key: k1" -d '{"author_id":1,"title":"Hi","body":"Hello"}'
curl -X POST localhost:8080/v1/posts -H "Idempotency-Key: k1" -d '{"author_id":1,"title":"Hi","body":"Hello"}'   # replay: HTTP 200, same post_id
```

Optional: call gRPC by hand with [grpcurl](https://github.com/fullstorydev/grpcurl):
`grpcurl -plaintext -import-path src/main/proto -proto blog.proto -d '{"author_id":1,"limit":2}' localhost:9090 blog.v1.BlogService/ListAuthorPosts`

## Where each requirement of the task lives

| Requirement | Implementation |
|---|---|
| Service interface in Java over the SIS #1 protocol | `blog.proto` + `BlogGrpcService` (server), `BlogClient` (client) |
| **Idempotency** | Client creates one UUID `idempotency_key` per logical write and re-sends it on every retry. `BlogStore` keeps `key -> (request hash, result)` and checks it inside the same "transaction" as the insert, so a retry returns the stored result and runs nothing twice. Same key + different payload -> `INVALID_ARGUMENT`. |
| **Timeouts** | gRPC deadline on every attempt (`withDeadlineAfter`): 150 ms reads (p99 target is 120 ms), 500 ms writes. The server notices a cancelled call and doesn't answer it (`lostResponses`). |
| **Retries** | `BlogClient.call`: max 4 attempts, exponential backoff with full jitter, **only** for `UNAVAILABLE` and `DEADLINE_EXCEEDED`. `INVALID_ARGUMENT` / `NOT_FOUND` are never retried. |
| Evidence that they work | `DemoMain` (see below) |
| **Latency** vs REST/JSON baseline | `BenchMain` -> `results/latency.csv` (mean, p50, p95, p99, req/s at concurrency 1/10/50, after warm-up) |
| **Payload size** vs REST/JSON baseline | `BenchMain` -> `results/payload.csv` (protobuf `getSerializedSize()` vs JSON bytes on the wire) |

### What `DemoMain` shows
It starts a server that fails 45% of write attempts: 15% before the commit, 15% after the commit (response lost),
15% after the commit but too slow for the client's deadline. Then:
1. 20 comments with idempotency keys: retries happen, **exactly 20 rows and `comment_count` = 20**.
2. The same faults with a *new key per retry* (no idempotency): **duplicate comments appear**.
3. Same key, different payload: rejected with `INVALID_ARGUMENT`.
4. `NOT_FOUND` is not retried.

## Benchmark notes (put these in the report)
- Both protocols call the same `BlogLogic`, same data, same machine, same payloads; REST uses HTTP/1.1 + JSON,
  gRPC uses one HTTP/2 connection + protobuf. The JDK REST server runs with TCP_NODELAY (otherwise Nagle/delayed-ACK adds ~40 ms
  and would make REST look unfairly slow).
- Warm-up runs first (JIT, connections). Report the CPU/cores and Java version printed at the top of the run.
- Everything runs on `localhost` with an in-memory store, so the network and database cost are near zero. This isolates
  serialization + protocol overhead, but it also means latency differences can be small or even favour REST
  for tiny messages. Report what you measure. The clear, reproducible gRPC advantage is **payload size**
  (lists of 20 items are ~3x smaller). To see a database in the picture run the server with
  `-Ddb.delay.ms=3` (e.g. `mvn -q exec:java -Dexec.mainClass=kz.blog.app.ServerMain -Ddb.delay.ms=3`).
- Payload sizes are application payload only. HTTP headers (REST) and gRPC framing/HTTP-2 headers are not included.
  Wireshark can give on-the-wire numbers if you want them.

## Mapping to the system design
| Drawing | Here |
|---|---|
| API GW / app pods | gRPC server (`BlogGrpcService`) |
| Redis cache-aside (`post:{id}` 10 min, `feed:{a}:p1` 60 s, `comments:{p}:p1` 30 s, jitter, single-flight) | `SimCache` + `BlogLogic` |
| PostgreSQL primary, one tx per write | `BlogStore` (`synchronized` block = transaction) |
| Keyset pagination `(published_at, post_id)` | `BlogStore.listAuthorPosts`, opaque `cursor` |
| Validate + sanitize (XSS) | `BlogLogic` (HTML is escaped) |

One small deviation: a new comment also deletes `post:{id}` from the cache so `comment_count` is fresh
(the drawing only deletes `comments:{post}:p1`). Remove that argument in `BlogLogic.addComment` to follow the drawing exactly.
`author_id` / `user_id` are request fields; in the real system the gateway would take them from the JWT.

## Going further
- **Real PostgreSQL:** reimplement the methods of `BlogStore` with JDBC; the idempotency check becomes
  `INSERT INTO idempotency_key ... ON CONFLICT DO NOTHING` inside the same transaction.
- **Real Redis:** implement `getOrLoad` / `del` of `SimCache` with Jedis or Lettuce.
- **TLS / auth:** `usePlaintext()` in `BlogClient` is for localhost only.
