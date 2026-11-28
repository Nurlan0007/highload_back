# Blog Platform: database tuning (SIS #3)

Topic **T10 Blog Platform (posts & comments)**: publishing, an author's feed of posts, pagination.
Non-functional requirements: **~4 000 reads/s, 200 writes/s, 5 million posts, p99 < 120 ms**.

This module replaces the in-memory `BlogStore` of SIS #2 with **PostgreSQL 18**: schema and indexes designed for the
workload, query plans analysed with `EXPLAIN (ANALYZE, BUFFERS)`, partitioning, a streaming **read replica** and
**HikariCP** connection pooling, with a before/after benchmark (p50 / p95 / p99) after every single change.

**Contents**
1. [Workload analysis](#1-workload-analysis)
2. [Stack and why](#2-stack-and-why)
3. [Schema design](#3-schema-design)
4. [How to read a query plan](#4-how-to-read-a-query-plan)
5. [Benchmark method](#5-benchmark-method)
6. [Tuning steps and results](#6-tuning-steps-and-results)
7. [How to run](#7-how-to-run)
8. [Project structure](#8-project-structure)

---

## 1. Workload analysis

Every operation of the SIS #2 API becomes one SQL access path:

| API call (SIS #2) | Kind | SQL shape |
|---|---|---|
| `GetPost` | read | `WHERE post_id = ?` (primary-key lookup) |
| `ListAuthorPosts` | read | `WHERE author_id = ? ORDER BY published_at DESC, post_id DESC LIMIT 20` + cursor |
| `ListComments` | read | `WHERE post_id = ? AND parent_id IS NULL ORDER BY created_at, comment_id LIMIT 20` + cursor |
| `ListReplies` | read | `WHERE parent_id = ? ORDER BY created_at, comment_id LIMIT 20` + cursor |
| `CreatePost` | write | `INSERT idempotency_key` + `INSERT post`, one transaction |
| `AddComment` | write | `INSERT idempotency_key` + `UPDATE post.comment_count` + `INSERT comment`, one transaction |

What the numbers imply:

- **Reads : writes = 20 : 1.** Reads can be moved to replicas; writes must go to the one primary.
- **Volume.** 5 M posts with a ~0.5 KB body = 3.7 GB; comments grow faster than posts (5 per post on average
  = 25 M rows, 3.3 GB). Together far more than the 1 GB `shared_buffers`, so data really comes from disk / OS cache.
- **Every hot read is "filter by one key, sort, take 20".** With a matching index this reads ~20 index entries;
  without one it reads the whole table and sorts. This is the biggest single gain.
- **Connections (Little's law).** busy connections = rate x time per query = 4 200/s x ~2 ms ≈ 8.
  A small pool (≈ 16) is enough; one new connection per request is not (see step 1 and 2).
- **Latency budget.** p99 < 120 ms is for the whole request (network, gRPC, cache, DB). The database target is
  **p99 ≤ 20 ms at full load**.

## 2. Stack and why

| Choice | Reason |
|---|---|
| **PostgreSQL 18** | Native `EXPLAIN (ANALYZE, BUFFERS)`, declarative partitioning, built-in streaming replication, foreign keys on partitioned tables. Already named in the SIS #2 design. |
| **Docker Compose** | One file starts the primary and the replica with identical settings; anyone can reproduce it. |
| **Streaming replica** | A physical copy that applies the primary's WAL continuously and serves read-only queries (hot standby). |
| **HikariCP** | The standard JDBC pool for Java services: a fixed set of open connections that requests borrow. |
| **Fixed-rate Java benchmark** | Sends the T10 mix at exactly 4 000 + 200 req/s and measures from the *scheduled* time (see section 5). |

```mermaid
flowchart LR
    B["LoadBench (Java)<br/>fixed rate 4000 r/s + 200 w/s"] --> R["BlogRepository (JDBC)"]
    R -->|"writes"| HP["HikariCP pool: primary"]
    R -->|"reads"| HR["HikariCP pool: replica"]
    HP --> P[("pg-primary :15432")]
    HR --> S[("pg-replica :15433<br/>hot standby, read-only")]
    P -->|"WAL stream<br/>(replication slot replica1)"| S
```

Server settings (same for every step, in `docker-compose.yml`): `shared_buffers=1GB`, `effective_cache_size=3GB`,
`work_mem=16MB`, `random_page_cost=1.1` (SSD), `max_connections=300`, `track_io_timing=on`, `pg_stat_statements`.
Keeping them fixed means a gain always comes from the step itself, not from a config change.

## 3. Schema design

The schema is designed **from the queries**, not from the entities: each hot query of section 1 must have one access path.

```mermaid
erDiagram
    BLOG_USER ||--o{ POST : writes
    BLOG_USER ||--o{ COMMENT : writes
    POST ||--o{ COMMENT : has
    COMMENT ||--o{ COMMENT : "has replies"
    BLOG_USER { bigint user_id PK
                text name }
    POST { bigint post_id PK "time-ordered: epoch_ms << 12 | seq"
           bigint author_id FK
           text title
           text body
           timestamptz published_at
           int comment_count "denormalised, updated in the write transaction" }
    COMMENT { bigint comment_id PK
              bigint post_id FK
              bigint user_id FK
              bigint parent_id FK "NULL = top level"
              text body
              timestamptz created_at }
    IDEMPOTENCY_KEY { text key PK
                      bytea request_hash "SHA-256 of the request"
                      bigint result_id
                      timestamptz created_at }
```

Design decisions:

- **`parent_id NULL` for top-level comments** (SIS #2 used `0`): NULL is the SQL meaning of "no parent" and allows a
  real foreign key `parent_id -> comment`.
- **`comment_count` is stored in `post`**, not computed with `COUNT(*)` on every read. It is updated in the same
  transaction as the comment insert, so it is always exact.
- **`fillfactor = 90` on `post`**: each page keeps 10 % free, so `UPDATE ... comment_count + 1` writes the new row
  version on the same page (**HOT update**) and does not touch any index.
- **`comment_count` is in no index**, on purpose: an indexed column changing on every comment would turn every
  HOT update into an index write.
- **`text` + `CHECK (length(...))` instead of `varchar(n)`**: same storage and speed in PostgreSQL, easier to change.
- **Idempotency in the database**: `INSERT ... ON CONFLICT (key) DO NOTHING` in the same transaction as the write.
  A concurrent duplicate waits for the first transaction, then inserts nothing and returns the stored result.
- **Bulk load first, constraints after** (`02_seed.sql` then `03_constraints.sql`): building an index once over loaded
  data is much faster than updating it 30 million times.

Indexes (added in step 1, `sql/10_indexes.sql`): **equality columns first, then the ORDER BY columns in the same
order and direction**, so the index returns rows already sorted and the scan stops after `LIMIT` rows.

| Index | Query | Note |
|---|---|---|
| `post (author_id, published_at DESC, post_id DESC)` | author feed | `post_id` breaks ties so a cursor points to exactly one row |
| `comment (post_id, created_at, comment_id) WHERE parent_id IS NULL` | top-level comments | partial: only top-level rows, smaller |
| `comment (parent_id, created_at, comment_id) WHERE parent_id IS NOT NULL` | replies | partial; also serves the `parent_id` foreign key |

## 4. How to read a query plan

`EXPLAIN (ANALYZE, BUFFERS)` runs the query and shows the plan tree with real numbers. Read it from the innermost node
outwards. All plans are in `results/explain_*.txt` (made by `sql/explain.sql`, same SQL text as the Java code).

| In the plan | Meaning |
|---|---|
| `Seq Scan` / `Index Scan` / `Index Only Scan` / `Bitmap Heap Scan` | how rows are found: whole table / walk an index then fetch rows / index alone / collect row positions then fetch |
| `cost=0.43..2.65 rows=1` | the planner's **estimate** (abstract units, estimated rows) |
| `actual time=0.013..0.014 rows=1 loops=1` | what really happened: ms to first row .. last row, rows per loop |
| `Buffers: shared hit=4 read=370714` | 8 KB pages found in `shared_buffers` (hit) vs fetched from the OS / disk (read) |
| `Rows Removed by Filter: 1666662` | rows read and thrown away: work an index could avoid |
| `Sort Method: quicksort` / `top-N heapsort` | rows had to be sorted because no index gave the order |
| `Index Cond:` vs `Filter:` | condition used to *navigate* the index vs checked row by row afterwards |
| estimated `rows` far from actual `rows` | stale or insufficient statistics: the planner may choose a bad plan |

## 5. Benchmark method

`LoadBench` has two modes, both written to `results/bench.csv`:

- **single**: each operation alone, one call at a time. Shows the cost of one query (what EXPLAIN explains) plus
  the connection cost.
- **mixed (the NFR test)**: the T10 mix at a **fixed rate** of 4 000 reads/s + 200 writes/s, 15 s warm-up, 60 s measured.
  Read mix: GetPost 35 %, ListAuthorPosts 30 %, ListComments 30 %, ListReplies 5 %. Write mix: CreatePost 30 %,
  AddComment 70 % (20 % of them replies). 5 % of writes are client retries with the same idempotency key.
  25 % of feed requests and 25 % of hot-post comment requests ask for the next page, so pagination goes deep.

Why fixed rate: a closed-loop test ("N threads, send the next request when the previous one returns") slows down
when the database slows down, so the slow periods get fewer samples and p99 looks better than it is
(*coordinated omission*). Here latency = **finish time - scheduled start time**, so time spent waiting in the queue
counts. A request that fails (5 s `statement_timeout`, no free connection within 2 s) or never starts counts as
infinitely slow: **p99 = inf means more than 1 % of requests failed**.

Environment: Windows 11, 8 logical CPUs, 16 GB RAM; Docker Desktop VM with 8 CPUs / 8 GB; Java 17; PostgreSQL 18.7.
The load generator runs on the same machine as the databases, so absolute numbers are higher than on separate
servers; the comparison between steps is what matters. Other containers were stopped during the runs, and the PC
was kept from sleeping.

## 6. Tuning steps and results

Each step changes **one** thing, so each gain has one cause.

| Step | Change | Pool | Paging | Reads go to |
|---|---|---|---|---|
| 0 before | primary keys + foreign keys only | none | OFFSET | primary |
| 1 indexes | the three indexes of section 3 | none | OFFSET | primary |
| 2 pool | HikariCP | Hikari | OFFSET | primary |
| 3 keyset | cursor pagination | Hikari | KEYSET | primary |
| 4 partitioning | _to be decided after step 3's plans_ | Hikari | KEYSET | primary |
| 5 replica | reads to the streaming replica | Hikari | KEYSET | replica |

_Results are filled in as each step is measured._

## 7. How to run

PowerShell, in `blog-db/`. Maven is not on PATH here, so the one bundled with IntelliJ is used.

```powershell
docker compose up -d
docker exec pg-primary psql -U blog -d blog -v ON_ERROR_STOP=1 -f /sql/01_schema.sql      # drops and creates tables
docker exec pg-primary psql -U blog -d blog -v ON_ERROR_STOP=1 -f /sql/02_seed.sql        # ~6 min
docker exec pg-primary psql -U blog -d blog -v ON_ERROR_STOP=1 -f /sql/03_constraints.sql # ~4 min
& "C:\Program Files\JetBrains\IntelliJ IDEA 2024.3.2.2\plugins\maven\lib\maven3\bin\mvn.cmd" -q package

# one step: plans + single queries + T10 load
docker exec pg-primary psql -U blog -d blog -f /sql/explain.sql | Out-File -Encoding utf8 results\explain_before.txt
java -jar target\blog-db.jar --step "0 before" --mode single --pool none --paging offset --single-max-sec 60 --statement-timeout-ms 60000
java -jar target\blog-db.jar --step "0 before" --mode mixed  --pool none --paging offset

docker exec pg-primary psql -U blog -d blog -v ON_ERROR_STOP=1 -f /sql/10_indexes.sql     # step 1
java -jar target\blog-db.jar --step "2 pool" --mode both --pool hikari --pool-size 16 --paging offset

pip install pandas matplotlib; python plot.py                                              # charts in results/
```

Switches: `--pool none|hikari` (+ `--pool-size N`), `--paging offset|keyset`, `--replica off|on`,
`--read-rps` / `--write-rps`, `--duration` / `--warmup` (seconds), `--step` (label in `bench.csv`).
`docker compose stop` keeps the data; `docker compose down -v` deletes it.

## 8. Project structure

```
blog-db/
├── docker-compose.yml           primary + streaming replica, shared server settings
├── docker/
│   ├── primary-init.sh          replication role, pg_hba rule, pg_stat_statements
│   └── replica-entrypoint.sh    pg_basebackup -R -X stream -C -S replica1, then postgres
├── sql/
│   ├── 01_schema.sql            tables (fillfactor, CHECKs)
│   ├── 02_seed.sql              5M posts, 25M comments, 200k users (deterministic formulas)
│   ├── 03_constraints.sql       primary keys, foreign keys, VACUUM ANALYZE
│   ├── 10_indexes.sql           step 1
│   └── explain.sql              EXPLAIN (ANALYZE, BUFFERS) of every query
├── src/main/java/kz/blog/db/
│   ├── Db.java                  connection source: new connection per call or HikariCP; primary / replica routing
│   ├── BlogRepository.java      the six operations in JDBC, OFFSET / KEYSET paging, idempotency
│   ├── LoadBench.java           single + fixed-rate mixed benchmark -> results/bench.csv
│   └── Seed.java                the seed formulas, so the benchmark picks valid ids
├── plot.py                      charts from results/bench.csv
└── results/                     bench.csv, explain_*.txt, run_*.txt, charts
```
