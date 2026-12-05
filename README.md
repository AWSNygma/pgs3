# pgs3: a Postgres-wire proxy that stores tables in S3

Applications connect with a normal Postgres driver. The proxy runs the SQL itself
(GlueSQL engine) and keeps all durable state in one S3 bucket. Any number of proxies, in
any AZ, can share the bucket; S3 conditional writes keep them from overwriting each other.

This is an experiment. It is meant to show how far the idea goes, not to replace Postgres.

## Layout

```
app (JDBC) ──► proxy A (AZ1) ──┐
app (JDBC) ──► proxy B (AZ2) ──┴──► s3://bucket/<prefix>/
                                      log/00000000000000000042.json      one object per commit
                                      checkpoints/<v>/<table>.json       full tables as of version v
                                      checkpoints/<v>/_manifest.json     written last (If-None-Match)
                                      checkpoints/_latest.json           hint for fast startup
```

| File | Role |
|---|---|
| `src/server.rs` | Postgres wire protocol (pgwire): auth, simple + extended query, type encoding |
| `src/session.rs` | Transactions, savepoints, autocommit retry, DDL, sequences, FOR UPDATE |
| `src/sql.rs` | Postgres → GlueSQL rewriting (case folding, `public.`, types, params, joins) |
| `src/catalog.rs` | Answers pgjdbc `DatabaseMetaData` catalog queries from our metadata |
| `src/engine.rs` | Commit log, conflict detection, group commit, refresh, checkpoints |
| `src/storage.rs` | GlueSQL storage adapter over an in-memory snapshot |
| `src/objstore.rs` | S3 calls (conditional PUT, GET, LIST), request counters |

## How collisions are avoided

1. Each proxy holds the database in memory as an immutable snapshot at log version *V*.
2. A transaction runs against the snapshot and records its writes (row puts/deletes,
   schema changes, sequence moves).
3. On COMMIT, the proxy's single committer task takes every transaction waiting at that
   moment and writes them as one object, `log/(V+1)`, using `PUT` with `If-None-Match: *`.
   S3 accepts exactly one writer per version, across all proxies and AZs.
4. If the PUT is rejected (412/409), another proxy won version V+1. The committer reads
   the new entries and checks each waiting transaction:
   - If no newer commit wrote a row it wrote, and unique constraints still hold, it
     retries at the new head (a "rebase").
   - Otherwise that transaction fails with SQLSTATE `40001` and the rest proceed.
5. Unique constraints (PK, `UNIQUE`, `CREATE UNIQUE INDEX`, composite PKs) are re-checked
   against the newest state at commit, so two proxies can't insert the same key.
6. Each LogEntry carries a batch id. If a PUT succeeded but its response was lost, the
   retry's 412 is recognised as our own write, not a conflict.

Reads: before each statement (autocommit) or transaction statement (READ COMMITTED), the
proxy fetches any newer log entries. It probes `GET log/V+1..V+4` in parallel; a 404 shows
the proxy is current. So a commit acknowledged on proxy A is visible to the next statement
on proxy B, because S3 is strongly consistent within a region and both AZs see the same
bucket. (S3 Express One Zone would not work for this: it is single-AZ.)

## Isolation compared with Postgres

| | Postgres (default READ COMMITTED) | pgs3 |
|---|---|---|
| Autocommit `UPDATE t SET n=n+1` racing on one row | second waits, then applies | second gets a conflict internally, re-runs on fresh data automatically: same result |
| Explicit transaction, two writers on one row | second blocks until first commits | second gets `40001` at its next statement or COMMIT; the app must retry |
| `SELECT ... FOR UPDATE` | row lock, others block | rows join the write set; a concurrent writer of those rows loses with `40001` |
| Reads inside a transaction | latest committed per statement | same (rebased per statement); `SET ... ISOLATION LEVEL REPEATABLE READ` gives a snapshot at BEGIN |
| `nextval()` | non-transactional, gaps allowed | same; each proxy reserves blocks of 100 via the log |

The one material difference: **no blocking across proxies.** Contended explicit transactions
fail and must be retried, as under Postgres SERIALIZABLE. Jira's own code does not retry
these everywhere, so hot rows (project counters, SEQUENCE_VALUE_ITEM) are where it would hurt.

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
S3), `PGS3_CHECKPOINT_EVERY` (500), `PGS3_ISOLATION` (`read_committed` | `repeatable_read`),
`PGS3_PROBE_WINDOW` (4; 0 = use LIST), `PGS3_FRESHNESS_MS` (0 = strict cross-proxy freshness),
`PGS3_SIM_LATENCY_MS`. Standard AWS credential env/profile settings apply.

Real Jira against the proxy:

```sh
docker run -d --name pgs3-jira -p 18081:8080 \
  -e ATL_JDBC_URL=jdbc:postgresql://host.docker.internal:5433/jira -e ATL_JDBC_USER=jira \
  -e ATL_JDBC_PASSWORD=devpass -e ATL_DB_DRIVER=org.postgresql.Driver -e ATL_DB_TYPE=postgres72 \
  atlassian/jira-software:latest
```

## Test results (laptop, SeaweedFS, 2 proxies, 8 JDBC threads)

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
