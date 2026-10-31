# Blog Platform: gRPC service (SIS #2)

Service interface of a blog platform (posts + comments) implemented in Java over **gRPC / HTTP-2 / protobuf**,
with **idempotency, timeouts and retries**, a **REST/JSON baseline** of the same API, and a benchmark that compares
**latency and payload size** of both protocols.

> All diagrams below are [Mermaid](https://mermaid.js.org/) and render directly on GitHub.

**Contents**
1. [Architecture](#1-architecture)
2. [How a gRPC call works](#2-how-a-grpc-call-works)
3. [Request flows: write and read](#3-request-flows-write-and-read)
4. [Reliability: timeouts, retries, idempotency](#4-reliability-timeouts-retries-idempotency)
5. [Data model](#5-data-model)
6. [Benchmark](#6-benchmark)
7. [How to run](#7-how-to-run)
8. [Project structure](#8-project-structure)
9. [Mapping to the system design](#9-mapping-to-the-system-design)

---

## 1. Architecture

One process (`ServerMain`) starts **two servers on top of the same business logic**. The gRPC server is the implementation
of this assignment, the REST server is only the baseline. Because both call the same `BlogLogic`, the benchmark
measures the protocols, not different code.

```mermaid
flowchart LR
    subgraph clients["Clients"]
        GC["BlogClient (Java)<br/>deadline, retry, idempotency key"]
        HC["curl / browser / HttpClient"]
    end
    subgraph jvm["ServerMain (one JVM)"]
        GS["BlogGrpcService<br/>:9090, HTTP/2 + protobuf"]
        RS["RestServer<br/>:18080, HTTP/1.1 + JSON"]
        BL["BlogLogic<br/>validate, sanitize, cache-aside"]
        CA[("SimCache<br/>Redis stand-in")]
        ST[("BlogStore<br/>PostgreSQL stand-in")]
    end
    GC -->|"gRPC"| GS
    HC -->|"REST"| RS
    GS --> BL
    RS --> BL
    BL --> CA
    BL --> ST
```

The contract is [`blog.proto`](blog-grpc/src/main/proto/blog.proto). Every RPC mirrors one route of the REST API from the system-design drawing:

| gRPC call | REST route | Notes |
|---|---|---|
| `CreatePost` | `POST /v1/posts` | idempotent (`idempotency_key` / `Idempotency-Key` header) |
| `GetPost` | `GET /v1/posts/{id}` | cached, TTL 10 min |
| `ListAuthorPosts` | `GET /v1/authors/{id}/posts?limit&cursor` | keyset pagination, page 1 cached 60 s |
| `AddComment` | `POST /v1/posts/{id}/comments` | idempotent |
| `ListComments` | `GET /v1/posts/{id}/comments?limit&cursor` | top-level comments, page 1 cached 30 s |
| `ListReplies` | `GET /v1/comments/{id}/replies?limit&cursor` | not cached |

---

## 2. How a gRPC call works

The `.proto` file is compiled by `protoc` (run by Maven) into Java classes: message classes, a **client stub** and a **server base class**.
The client calls a normal Java method, the stub turns it into protobuf bytes and sends it over **one long-lived HTTP/2 connection**
(many calls share it at the same time).

```mermaid
sequenceDiagram
    participant App as Your code
    participant Stub as Generated stub
    participant Net as HTTP/2 connection
    participant Srv as BlogGrpcService
    App->>Stub: stub.getPost(request)
    Stub->>Net: protobuf bytes + deadline
    Net->>Srv: decoded GetPostRequest
    Srv-->>Net: Post message
    Net-->>Stub: protobuf bytes
    Stub-->>App: Post object
```

---

## 3. Request flows: write and read

### 3.1 Write: `AddComment`

The write path does three things in order: validate, run **one transaction** that also checks the idempotency key, then invalidate the cache.

```mermaid
sequenceDiagram
    autonumber
    participant C as BlogClient
    participant G as BlogGrpcService
    participant L as BlogLogic
    participant S as BlogStore
    participant K as SimCache
    C->>G: AddComment(idempotency_key, post_id, user_id, text)
    G->>L: addComment(...)
    L->>L: validate, escape HTML, SHA-256 of the payload
    L->>S: addComment(key, hash, ...)
    Note over S: synchronized block = one transaction
    alt key not seen before
        S->>S: INSERT comment, comment_count + 1, store key with result
        S-->>L: Created(id, replayed = false)
    else same key and same payload
        S-->>L: stored result, nothing executed again
    else same key but different payload
        S-->>L: CONFLICT, answered as INVALID_ARGUMENT
    end
    L->>K: delete comments page 1 and the cached post
    L-->>G: Created
    G-->>C: AddCommentResponse(comment_id)
```

`CreatePost` follows the same pattern and deletes the author's cached feed page 1.

### 3.2 Read: cache-aside with single-flight

Reads of `GetPost`, feed page 1 and comments page 1 go through the cache. When many requests miss the same key at once,
only **one** of them loads from the store and the rest wait for its result (no cache stampede). TTLs get a random +-10% jitter.

```mermaid
flowchart TD
    R["GetPost / feed page 1 / comments page 1"] --> H{"In cache and not expired?"}
    H -->|"hit"| OUT["Return cached value"]
    H -->|"miss"| F{"Is another request already loading this key?"}
    F -->|"yes"| W["Wait for that result (single-flight)"]
    F -->|"no"| LD["Load from BlogStore"]
    LD --> PUT["Put in cache with TTL +-10% jitter"]
    PUT --> OUT
    W --> OUT
```

| Cache key | TTL | Deleted when |
|---|---|---|
| `post:{id}` | 10 min | a comment is added |
| `feed:{author}:p1` | 60 s | the author publishes a post |
| `comments:{post}:p1` | 30 s | a comment is added to that post |

Deeper pages (with a `cursor`) and replies are read straight from the store. Pagination is **keyset-based**:
the cursor encodes `(published_at, post_id)` of the last item, so pages stay stable when new posts arrive.

---

## 4. Reliability: timeouts, retries, idempotency

The three mechanisms work together. **Timeouts** stop the client from waiting forever, **retries** hide short failures,
and **idempotency keys** make retries safe for writes.

| Mechanism | Where | Policy |
|---|---|---|
| Timeout | `BlogClient.call` | gRPC deadline per attempt: 150 ms reads (p99 target is 120 ms), 500 ms writes |
| Retry | `BlogClient.call` | max 4 attempts, exponential backoff with full jitter (50 ms base, 1 s cap), **only** `UNAVAILABLE` and `DEADLINE_EXCEEDED` |
| Idempotency | `BlogLogic` + `BlogStore` | UUID key created **once per logical call** and re-sent on every retry; server stores `key -> (payload hash, result)` in the same transaction as the insert |

### 4.1 Client retry decision

```mermaid
flowchart TD
    A["Send RPC with a fresh deadline"] --> B{"Result"}
    B -->|"OK"| Z["Return response"]
    B -->|"UNAVAILABLE or DEADLINE_EXCEEDED"| C{"Attempts left?"}
    B -->|"INVALID_ARGUMENT, NOT_FOUND, others"| X["Throw: never retried"]
    C -->|"no"| X2["Throw the last error"]
    C -->|"yes"| D["Sleep: random 0 .. min(cap, base x 2^n)"]
    D --> A
```

### 4.2 The dangerous case: the response is lost

The server saved the data, but the client did not get the answer. Without idempotency a retry would create a **duplicate**.
With the key, the server recognizes the retry and returns the stored result.

```mermaid
sequenceDiagram
    autonumber
    participant C as BlogClient
    participant S as Server
    participant DB as BlogStore
    Note over C: key K = random UUID, created once for this logical call
    C->>S: AddComment(key K), deadline 500 ms
    S->>DB: execute transaction
    DB-->>S: comment saved
    S--xC: response lost or too slow
    Note over C: DEADLINE_EXCEEDED is transient, so retry after a jittered pause
    C->>S: AddComment(same key K)
    S->>DB: is key K already stored?
    DB-->>S: yes, return the stored comment_id
    S-->>C: AddCommentResponse(same comment_id)
    Note over DB: exactly one comment exists
```

### 4.3 Proof with failure injection (`DemoMain`)

`DemoMain` starts its own server where write calls are disturbed on purpose by `FaultInjector`
(roughly 40% of attempts are disturbed in total):

```mermaid
flowchart TD
    REQ["Write request arrives"] --> B{"before(): 15%"}
    B -->|"yes"| E1["UNAVAILABLE, nothing saved"]
    B -->|"no"| TX["Execute transaction: data is saved"]
    TX --> A{"after()"}
    A -->|"15% slow"| E2["Sleep 400 ms but client deadline is 200 ms: DEADLINE_EXCEEDED, response lost"]
    A -->|"15% error"| E3["UNAVAILABLE, response lost"]
    A -->|"rest"| OK["Response delivered"]
```

The demo then shows four things:

1. 20 comments **with** idempotency keys: retries happen, but there are **exactly 20 rows** and `comment_count` is 20.
2. The same faults with a **new key on every retry** (no idempotency): **duplicate comments appear**.
3. Same key with a different payload: rejected with `INVALID_ARGUMENT`.
4. `NOT_FOUND` is not retried.

---

## 5. Data model

The in-memory `BlogStore` keeps the same tables and access paths as the PostgreSQL design.

```mermaid
erDiagram
    BLOG_USER ||--o{ POST : writes
    BLOG_USER ||--o{ COMMENT : writes
    POST ||--o{ COMMENT : has
    COMMENT ||--o{ COMMENT : "has replies"
    BLOG_USER {
        bigint user_id PK
        string name
    }
    POST {
        bigint post_id PK
        bigint author_id FK
        string title
        string body
        bigint published_at
        int comment_count
    }
    COMMENT {
        bigint comment_id PK
        bigint post_id FK
        bigint user_id FK
        bigint parent_id "0 means top level"
        string body
        bigint created_at
    }
    IDEMPOTENCY_KEY {
        string key PK "operation name + client UUID"
        string request_hash "SHA-256 of the payload"
        bigint result_id "post_id or comment_id"
    }
```

Indexes (used for keyset pagination): `post(author_id, published_at DESC, post_id DESC)`,
`comment(post_id, created_at, comment_id)` for top-level comments, `comment(parent_id, created_at)` for replies.
IDs are time-ordered 64-bit numbers (`millis << 12 | sequence`).

---

## 6. Benchmark

`BenchMain` talks to the running `ServerMain` through both protocols and writes CSV files that `plot.py` turns into charts.

```mermaid
flowchart LR
    B["BenchMain<br/>warm-up, then 1 / 10 / 50 threads"] -->|"gRPC, one HTTP/2 connection"| G["gRPC :9090"]
    B -->|"HTTP/1.1 + JSON"| R["REST :18080"]
    G --> L["same BlogLogic"]
    R --> L
    B --> CSV["results/latency.csv<br/>results/payload.csv"]
    CSV --> P["plot.py"]
    P --> PNG["latency.png, throughput.png, payload.png"]
```

Scenarios: `GetPost` (5 KB and 50 KB body), `ListAuthorPosts` (20 items), `ListComments` (20 items), `AddComment` (write).
Per scenario and protocol: warm-up first, then measured calls at concurrency 1, 10 and 50.
Reported: mean, p50, p95, p99 latency, throughput (req/s), and payload bytes (protobuf `getSerializedSize()` vs JSON bytes).

Methodology notes:

- Both protocols call the same `BlogLogic` with the same data on the same machine. REST uses HTTP/1.1 + JSON, gRPC uses one HTTP/2 connection + protobuf.
- The REST server runs with TCP_NODELAY, otherwise Nagle's algorithm plus delayed ACK adds about 40 ms and the baseline would look unfairly slow.
- Everything runs on `localhost` with an in-memory store, so network and database time are close to zero. This isolates serialization and protocol overhead, and latency differences can be small. Run the server with `-Ddb.delay.ms=3` to simulate database latency.
- Payload sizes are application payload only (HTTP headers and gRPC framing are not included).

### Results

<!--
After running BenchMain and plot.py, copy the charts from blog-grpc/results/ next to this README or commit the results folder,
then replace this comment with:

![Latency](blog-grpc/results/latency.png)
![Throughput](blog-grpc/results/throughput.png)
![Payload size](blog-grpc/results/payload.png)
-->

| Scenario | gRPC p50 / p99 (ms) | REST p50 / p99 (ms) | gRPC bytes | REST bytes |
|---|---|---|---|---|
| _fill in from `results/latency.csv` and `results/payload.csv`_ | | | | |

Test machine: _CPU / cores / Java version (printed on the first line of the BenchMain output)_.

---

## 7. How to run

Requirements: **JDK 17+** and **Maven** (IntelliJ IDEA has Maven built in). Python 3 with `matplotlib pandas` only for charts.
No Docker, PostgreSQL or Redis is needed.

**In IntelliJ IDEA:** open the Maven panel, run **blog-grpc -> Lifecycle -> compile** once (it downloads dependencies and generates the gRPC classes
from `blog.proto`), then run the `main` methods with the green button:

| Step | Class | What it does |
|---|---|---|
| 1 | `kz.blog.core.SelfCheck` | tests the business logic without network (idempotency under 200 concurrent retries, pagination, cache) |
| 2 | `kz.blog.app.DemoMain` | proof of retries + idempotency under injected failures (needs no server) |
| 3 | `kz.blog.app.ServerMain` | starts gRPC on `:9090` and REST on `:18080`, keep it running |
| 4 | `kz.blog.app.BenchMain` | benchmark, needs step 3 running; writes `results/*.csv` |

**From the command line** (inside the `blog-grpc` folder; in PowerShell put each `-D...` in quotes):

```bash
mvn -q compile
mvn -q exec:java -Dexec.mainClass=kz.blog.core.SelfCheck
mvn -q exec:java -Dexec.mainClass=kz.blog.app.DemoMain
mvn -q exec:java -Dexec.mainClass=kz.blog.app.ServerMain      # terminal 1
mvn -q exec:java -Dexec.mainClass=kz.blog.app.BenchMain       # terminal 2
pip install matplotlib pandas && python plot.py
```

Ports can be changed: `ServerMain --grpc-port 9090 --rest-port 18080`, `BenchMain --grpc localhost:9090 --rest localhost:18080 --warmup 1000 --calls 5000`.

Try the REST side by hand while the server is running:

```bash
curl "http://localhost:18080/v1/authors/1/posts?limit=3"
curl -X POST http://localhost:18080/v1/posts -H "Idempotency-Key: k1" -d '{"author_id":1,"title":"Hi","body":"Hello"}'
curl -X POST http://localhost:18080/v1/posts -H "Idempotency-Key: k1" -d '{"author_id":1,"title":"Hi","body":"Hello"}'   # replay: HTTP 200, same post_id
```

---

## 8. Project structure

```
blog-grpc/
├── pom.xml                         dependencies + protobuf code generation
├── plot.py                         charts from the benchmark CSVs
└── src/main/
    ├── proto/blog.proto            the contract (generates Java stubs)
    └── java/kz/blog/
        ├── core/
        │   ├── BlogLogic.java      use cases + cache-aside (shared by gRPC and REST)
        │   ├── BlogStore.java      PostgreSQL stand-in: tables, indexes, idempotency table
        │   ├── SimCache.java       Redis stand-in: TTL + jitter, single-flight, delete
        │   ├── Models.java         transport-independent data shapes
        │   ├── BlogException.java  business errors (mapped to gRPC status / HTTP code)
        │   └── SelfCheck.java      network-free test of the logic
        ├── grpc/
        │   ├── BlogGrpcService.java  server adapter: protobuf <-> BlogLogic
        │   ├── BlogClient.java       client: deadlines, retry + backoff, idempotency key
        │   └── FaultInjector.java    failure injection for the demo
        ├── rest/RestServer.java      REST/JSON baseline (same API, same logic)
        └── app/
            ├── ServerMain.java       starts gRPC + REST
            ├── DemoMain.java         retries + idempotency proof
            ├── BenchMain.java        latency + payload benchmark
            └── Seed.java             demo data (10 users, 360 posts, 55 comments)
```

---

## 9. Mapping to the system design

| Design element | Implementation |
|---|---|
| API gateway / app pods | `BlogGrpcService` |
| Redis cache-aside (TTLs, jitter, single-flight, DEL) | `SimCache` + `BlogLogic` |
| PostgreSQL primary, one transaction per write | `BlogStore` (`synchronized` block) |
| Keyset pagination `(published_at, post_id)` | `BlogStore.listAuthorPosts`, opaque `cursor` |
| Validate + sanitize (XSS) | `BlogLogic` escapes HTML |

Deviations and notes:

- A new comment also deletes the cached `post:{id}`, so `comment_count` is fresh (the drawing only deletes the comments page).
- `author_id` and `user_id` are request fields. In the real system the gateway would take them from the JWT.
- `usePlaintext()` in `BlogClient` is for localhost only. Production needs TLS.

**Going further:** replace `BlogStore` with JDBC (the idempotency check becomes `INSERT ... ON CONFLICT DO NOTHING` in the same transaction)
and `SimCache` with Jedis or Lettuce to use real PostgreSQL and Redis.
