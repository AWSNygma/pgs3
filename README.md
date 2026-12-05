# pgs3: a stateless Postgres-wire proxy that stores tables in S3

Applications connect with a normal Postgres driver. The proxy parses and runs the SQL
(GlueSQL engine), but holds no database: every statement reads the rows it needs from S3
and writes changes back to S3 with conditional writes. Any number of proxies, in any AZ,
can serve the same bucket, and any proxy can be killed at any time.

This is an experiment, not a replacement for Postgres.

## What is in S3

```
s3://bucket/<prefix>/
  catalog/tables/<table>.json          columns, Postgres types, indexes, generation id
  catalog/indexes/<index>.json         index -> table
  catalog/seqs/<sequence>.json         sequence value (compare-and-swap on nextval)
  data/<gen>/r/<row key>               one object per row: {"k":key,"v":{colid:value},"lock":...}
  data/<gen>/i/<index>/<v1>/.../<key>  secondary index entry (empty object)
  data/<gen>/u/<index>/<v1>/...        unique-value claim {"k":key}
  txns/<id>.json                       commit record of a multi-row transaction (deleted after use)
```

Rows are stored by stable column id, so `ADD/DROP/RENAME COLUMN` never rewrite rows.
`TRUNCATE` and `DROP`+`CREATE` switch to a new generation id instead of deleting objects.

| File | Role |
|---|---|
| `src/server.rs` | Postgres wire protocol (pgwire): auth, simple + extended query, type encoding |
| `src/session.rs` | Transactions, the lock-and-retry loop for writes, RETURNING, FOR UPDATE |
| `src/rowstore.rs` | S3 layout, row reads, row locks, commit/rollback protocol, unique claims |
| `src/storage.rs` | GlueSQL storage for one statement (reads S3, keeps per-statement scratch only) |
| `src/planner.rs` | Turns WHERE/JOIN equalities into primary-key GETs or index LISTs |
| `src/ddl.rs` | CREATE/ALTER/DROP applied to table definitions in S3 with compare-and-swap |
| `src/sql.rs` | Postgres → GlueSQL rewriting (case folding, `public.`, types, params, joins) |
| `src/catalog.rs` | Answers pgjdbc `DatabaseMetaData` catalog queries from S3 table definitions |
| `src/objstore.rs` | S3 calls: conditional PUT (If-None-Match / If-Match), GET with ETag, LIST, DELETE |

## What a proxy keeps in memory

Nothing between statements. During a statement it holds the rows that statement read.
During an explicit transaction it holds that transaction's uncommitted writes, the same
thing a Postgres backend holds for its session; the transaction's row locks are in S3.
If a proxy dies, its open transactions are lost (as with a Postgres crash) and their row
locks expire; other proxies clean them up.

## How concurrent writers on different proxies are kept apart

- **Reads** never wait. A row object always carries its last committed value.
- **Row locks**: a writer rewrites the row object with a `lock` field, conditional on the
  ETag it read (`If-Match`), or on absence for a new row (`If-None-Match`). A second writer
  on any proxy finds the lock and waits until it clears (like a Postgres row lock), then
  re-runs its statement on the new data (Postgres READ COMMITTED behaviour).
- **Lost updates are impossible**: a lock is only granted if the row still has the ETag the
  statement read, so a value computed from stale data is never written.
- **Single-row autocommit statements** skip the lock: the final PUT is conditional on the
  ETag read; if it fails, the statement re-runs.
- **Multi-row transactions** commit by creating `txns/<id>.json` with `If-None-Match`.
  That one PUT makes all the rows visible together: readers that meet a row locked by a
  committed transaction take the new value from the record. The proxy then rewrites the
  rows without the lock and deletes the record.
- **Crashed proxies**: locks carry a lease (`PGS3_LOCK_LEASE_MS`, 60 s). A writer that meets
  an expired lock creates the holder's `txns/<id>.json` as "aborted". Commit and abort race
  on the same key, so exactly one wins; the row is then rolled forward or back.
- **Unique indexes** are enforced by claim objects created with `If-None-Match`, so two
  proxies can't insert the same unique value.
- **Deadlocks** end with SQLSTATE 40P01 after `PGS3_LOCK_WAIT_MS` (20 s).

## Reads and indexes

The planner looks at top-level `AND` equalities and `IN` lists in `WHERE` and `JOIN ... ON`
(with transitivity, so `A.issueid = 5 AND A.issueid = I.ID` finds `I.ID = 5`). A bound
primary key becomes a GET per value; a bound prefix of a declared index becomes a LIST of
that index prefix plus a GET per matching row. Otherwise the table is listed and every row
fetched. The full WHERE is always re-evaluated, so stale index entries are harmless.

## Differences from Postgres

- DDL takes effect immediately; it is not part of the surrounding transaction.
- A statement that reads many rows can see another transaction's commit land part-way
  through (per-row, not per-statement, snapshot).
- `SET TRANSACTION ISOLATION LEVEL` is accepted but everything runs as READ COMMITTED.
- `ORDER BY ... NULLS FIRST/LAST` is accepted and ignored.
- Unsupported: `ON CONFLICT`, `UNION`, window functions other than `count(*) over ()`,
  COPY, foreign key and CHECK enforcement, varchar length enforcement, TLS.
- `CREATE INDEX` on a table that other sessions are writing at that moment can miss rows.

## Running locally

Requirements: Rust, Docker (for psql and the Jira image, which has JDK 21 and pgjdbc 42.7.3).
Open-source MinIO is archived and no longer distributed, so the local S3 is SeaweedFS
(`bin/weed`), which enforces `If-None-Match` conditional PUTs.

```sh
cargo build --release
scripts/dev.sh s3                 # SeaweedFS on :8333, bucket pgs3-test
scripts/dev.sh start mydb [ms]    # proxies on :5433 (proxy-a-az1) and :5434 (proxy-b-az2),
                                  # optional simulated per-request S3 latency in ms
THREADS=4 SECONDS_RUN=30 scripts/jirasim.sh   # Jira-like JDBC workload against both proxies
docker run --rm -it -e PGPASSWORD=devpass postgres:15 psql -h host.docker.internal -p 5433 -U jira jira
#   SHOW pgs3_stats;               engine + S3 request counters
```

Configuration (environment): `PGS3_BUCKET`, `PGS3_PREFIX`, `PGS3_PASSWORD` (required;
clients log in with it), `PGS3_LISTEN`, `PGS3_PROXY_ID`, `PGS3_S3_ENDPOINT` (omit for real
S3), `PGS3_LOCK_LEASE_MS` (60000), `PGS3_LOCK_WAIT_MS` (20000), `PGS3_SIM_LATENCY_MS`. Standard AWS credential env/profile settings apply.

Real Jira against the proxy:

```sh
docker run -d --name pgs3-jira -p 18081:8080 \
  -e ATL_JDBC_URL=jdbc:postgresql://host.docker.internal:5433/jira -e ATL_JDBC_USER=jira \
  -e ATL_JDBC_PASSWORD=devpass -e ATL_DB_DRIVER=org.postgresql.Driver -e ATL_DB_TYPE=postgres72 \
  atlassian/jira-software:latest
```

## Results (stateless design, AWS us-east-1, real S3, proxies in two AZs)

**JiraSim** (8 JDBC threads from the AZ-a host, half to each proxy, 60 s): **PASS**. Row counts,
per-project issue counters (1..n, no gaps or duplicates) and content identical through both
proxies; no duplicate id blocks. Writers waited on S3 row locks instead of failing: 0 client
retries (the in-memory design needed 386 under the same load).

| Operation | p50 | p95 | (in-memory design p50) |
|---|---|---|---|
| read issue by id | 50 ms | 64 ms | 35 ms |
| search project, 50 rows, index | 83 ms | 122 ms | 33 ms |
| comments join | 75 ms | 109 ms | 36 ms |
| add comment (autocommit insert) | 89 ms | 111 ms | 78 ms |
| create issue (5-statement transaction) | 566 ms | 2.1 s | 245 ms |
| update issue (transaction) | 411 ms | 489 ms | 227 ms |

S3 from the proxies: PUT 30 ms, GET 24 ms average.

**Jira 11.3.7** on the AZ-a host through proxy A:

- First boot (create ~445 tables) to plugin start: ~20 min. Setup wizard: ~1 h, mostly
  Jira's default-data import and its two internal restarts, each of which re-reads its
  configuration tables row by row from S3.
- Functional suite: **27/27 passed** (users, project, issues, edit/changelog, comments,
  transitions, worklog, links, attachments, watchers, board/sprint/rank, JQL, 10 parallel
  creates + 10 parallel comments, delete, UI pages and comment editor). REST issue create
  p50 8.8 s. UI: dashboard 0.9 s, issue view 11 s, issue navigator 9 s, backlog 7.6 s,
  active sprint 4 s, project settings 4.6 s.
- Failover: proxy A stopped, Jira restarted against proxy B in AZ b (11 min): **5/5 passed**,
  all 29 issues, comments, edits and the active sprint present, new issues writable.
- Proxy restart is instant: there is nothing to load.
- Jira keeps the database URL in `dbconfig.xml`, so failing over meant editing it. In a real
  deployment, put an internal Network Load Balancer across the proxies and give Jira its address.

Storage after the Jira run: 14,707 objects, 1.8 MB.

## Results from the earlier in-memory design (main branch history)

The sections below describe the first version, where each proxy kept a full in-memory copy
of the database. They are kept for comparison.

### Test results (laptop, SeaweedFS, 2 proxies, 8 JDBC threads)

`harness/JiraSim.java` creates Jira's real DDL for the tables involved, runs the
`DatabaseMetaData` checks Jira's entity engine runs at startup, then mixes: create issue
(transaction: `SELECT pcounter ... FOR UPDATE`, update counter, insert issue + changegroup +
changeitem), edit issue, add comment, Active Objects-style `nextval` + insert, reads/joins.
Ids come from `SEQUENCE_VALUE_ITEM` banking exactly as Jira does. After the run it checks,
on **both** proxies: row counts match client-acknowledged commits, every project's
`pcounter == count == max(issuenum)` with issue numbers 1..n and no gaps or duplicates, no
duplicate id blocks, and identical content fingerprints.

| Scenario | Result |
|---|---|
| No added latency, 30 s | PASS. ~170 issue-create txns/s, p50 14 ms; ~11 k commits written as ~10.6 k log entries |
| 15 ms simulated S3 latency per request, 60 s | PASS. create-issue p50 221 ms, reads p50 ~39 ms; ~11 commits/s per proxy |
| `kill -9` proxy A mid-run, restart | PASS. Restart loaded checkpoint 9000, replayed to head; 4 in-flight txns in-doubt (as with any DB crash) |
| Real Jira 11.3.7 boot through the proxy | Reaches the setup wizard with the same single startup error as Jira on real Postgres (automation plugin "All AO tasks are not completed yet") |

Contention: with 5 projects and 8 writers, ~40 % of create-issue attempts hit `40001` on
the project counter row and were retried by the client. That rate is the cost of
optimistic concurrency on a hot row.

S3 request load in the 15 ms run, per proxy per minute: ~1,000 PUT, ~12,000 GET. At
published S3 Standard rates (PUT $0.005/1k, GET $0.0004/1k) that is roughly $0.30/hour per
proxy in PUTs and $0.29/hour in GETs, before storage. Most GETs are freshness probes;
`PGS3_FRESHNESS_MS` trades cross-proxy staleness for fewer requests.

## Known limits

- Entire database is held in memory on every proxy; table scans are full scans (indexes are
  tracked for the catalog and uniqueness, not used for lookups except the primary key).
- Unique checks at commit scan the table: O(rows) per commit on tables with unique indexes.
- Log entries are never garbage-collected (checkpoints make startup fast, not storage small).
- Catalog support is the pgjdbc `DatabaseMetaData` query set plus a few functions; `psql \d`
  does not work. Other drivers' catalog queries return `0A000` and are logged.
- Not supported: `ON CONFLICT`, `UNION`, window functions other than `count(*) over ()`, COPY,
  foreign key enforcement, CHECK constraints, varchar length enforcement, TLS.
- Auth is a single shared cleartext password (no TLS): fine for a test rig, not for a network.

## AWS test (us-east-1, real S3, two AZs)

`scripts/aws-up.sh` builds: a private bucket (public access blocked), an IAM role limited
to that bucket plus SSM, a dedicated VPC with one subnet in us-east-1a (use1-az4) and one in
us-east-1b (use1-az6), no internet gateway (the account has VPC Block Public Access set to
block-ingress), an S3 gateway endpoint, SSM interface endpoints, and one t4g.medium
(Amazon Linux 2023, arm64) per AZ running the proxy under systemd. Port 5433 is open only
within the proxies' security group. `scripts/aws-down.sh` removes all of it, bucket included.

The workload ran on the AZ-a instance against both proxies (8 JDBC threads, 60 s):

| | Run 1 | Run 2 (proxy B `kill -9` at ~40 s) |
|---|---|---|
| Verification on both proxies | PASS | PASS (4 in-doubt txns from the killed connections) |
| create-issue txn p50 / p95 | 245 / 445 ms | 228 / 390 ms |
| add comment (autocommit insert) p50 | 78 ms | 73 ms |
| read by id / search / join p50 | 35 / 33 / 36 ms | 34 / 30 / 33 ms |
| issue creates/s (both proxies) | 9.6 | 8.6 |
| S3 latency from the proxies (avg) | | PUT 31.7 ms, GET 12.3 ms, LIST 41.2 ms |
| Proxy B recovery | | restarted by systemd, loaded checkpoint 500, replayed 266 commits in 0.46 s |

20 concurrent conditional PUTs to one key on real S3: 1 succeeded, 19 got PreconditionFailed.

Reads cost about three S3 GET round trips per statement (freshness probe), and a commit
costs a PUT plus a probe. That is the floor for this design: tens of milliseconds per
statement, versus well under 1 ms for Postgres in the same AZ.

## Jira 11.3.7 on AWS through the proxies

Everything runs inside the private VPC: a t4g.2xlarge Jira host in us-east-1a (Docker,
images loaded from the bucket) pointed at proxy A, Playwright on the same host for UI
tests, both proxies on one S3 prefix. `scripts/aws-jira-up.sh` launches it;
`scripts/e2e-bg.sh <script>` runs a test script there via SSM.

Setup wizard (`e2e/setup.mjs`) completed: default data import, Atlassian's published
3-hour Data Center timebomb license, admin account, mail settings, dashboard.

Functional suite (`e2e/functional.mjs`, REST over a logged-in browser session because Jira 11
disables basic auth): **27/27 passed**

- users and groups (with WebSudo), create Scrum project from template
- create 20 issues, read back (quotes, unicode, labels, priority), edit with changelog
- comments (add/edit/delete), workflow transitions, worklog, issue links, attachment
  upload/download, watchers
- agile: board, sprint create/start, add issues, rank
- JQL search (Lucene index): project, status, labels, `sprint in openSprints()`
- 10 parallel issue creates (unique keys) + 10 parallel comments on one issue
- delete issue
- UI: dashboard 0.6 s, issue view 2.4 s, issue navigator 2.9 s, backlog 1.9 s, active sprint
  1.6 s, project settings 1.0 s, add a comment in the editor

Failover: proxy A stopped, Jira restarted against proxy B (us-east-1b). All 29 issues,
comments, edits and the active sprint were present; after a reindex JQL matched; new issues
could be created and transitioned. **5/5 passed.** Proxy A was then restarted, loaded
checkpoint 23500 and caught up.

Speed: REST issue create p50 3.6 s (each create is dozens of statements, each a few S3
round trips). Jira first boot on an empty database took ~9 minutes, restart ~5 minutes.

Proxy changes needed for Jira beyond the boot: `INSERT/UPDATE/DELETE ... RETURNING`,
`count(*) over ()`, Postgres column labels for quoted identifiers, `interval '-315 seconds'`,
`ORDER BY ... NULLS FIRST/LAST` (ignored), `pg_class.reltuples`, `information_schema`
collation lookup, and local row locks so concurrent transactions on one proxy wait for each
other like Postgres instead of failing with 40001. Cross-proxy conflicts still fail with 40001.
