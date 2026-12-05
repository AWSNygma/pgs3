//! Storage engine: an ordered commit log in S3 plus periodic per-table checkpoints.
//!
//! S3 layout (under the configured prefix):
//!   log/00000000000000000042.json        one object per committed transaction
//!   checkpoints/<version>/<table>.json   full table contents as of <version>
//!   checkpoints/<version>/_manifest.json written last; marks the checkpoint complete
//!   checkpoints/_latest.json             hint pointing at the newest checkpoint
//!
//! Commit protocol (optimistic, snapshot isolation, first committer wins):
//!   1. A transaction runs against an immutable snapshot at version V.
//!   2. On COMMIT it PUTs log/(V+1) with `If-None-Match: *`.
//!   3. If S3 rejects the PUT, another writer (any proxy, any AZ) took V+1. We read the
//!      new entries, and if none of them touched the rows/tables we wrote, we re-check
//!      unique constraints and retry at the new head. Otherwise the transaction aborts
//!      with SQLSTATE 40001 (serialization failure).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Context, Result};
use futures::stream::{self, StreamExt, TryStreamExt};
use gluesql_core::data::{Key, Schema, Value};
use serde::{Deserialize, Serialize};

use crate::objstore::{ObjStore, PutOutcome};

// ---------------------------------------------------------------------------
// Metadata we keep alongside GlueSQL's schema so we can answer like Postgres.

#[derive(Clone, Debug, Serialize, Deserialize, Default, PartialEq)]
pub struct PgCol {
    /// Postgres type name as reported to clients: int2, int4, int8, numeric, varchar,
    /// bpchar, text, bool, bytea, float4, float8, date, timestamp, timestamptz, oid.
    pub type_name: String,
    /// atttypmod as Postgres reports it (-1 when none).
    pub typmod: i32,
    /// Sequence feeding this column when it was declared SERIAL/BIGSERIAL.
    pub serial_seq: Option<String>,
    /// Original DEFAULT expression text, for catalog queries.
    pub default_sql: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default, PartialEq)]
pub struct IndexDef {
    pub name: String,
    pub columns: Vec<String>,
    pub unique: bool,
    pub primary: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default, PartialEq)]
pub struct TableMeta {
    pub pg_cols: BTreeMap<String, PgCol>,
    pub indexes: Vec<IndexDef>,
    pub oid: u32,
}

impl TableMeta {
    /// Columns of a multi-column primary key (GlueSQL only handles single-column keys
    /// natively, so composite keys become a deterministic row key we derive ourselves).
    pub fn composite_pk(&self) -> Option<&IndexDef> {
        self.indexes.iter().find(|i| i.primary && i.columns.len() > 1)
    }
}

#[derive(Clone, Debug)]
pub struct TableState {
    pub schema: Schema,
    pub meta: TableMeta,
    pub rows: im::OrdMap<Key, Arc<Vec<Value>>>,
}

#[derive(Clone, Debug, Default)]
pub struct DbState {
    pub version: u64,
    pub tables: im::OrdMap<String, TableState>,
    pub seqs: im::OrdMap<String, i64>,
}

// ---------------------------------------------------------------------------
// Log records

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    /// Create a table or replace its schema/metadata. Existing rows are kept.
    PutTable { schema: Schema, meta: TableMeta },
    DropTable { name: String },
    Put { table: String, key: Key, row: Vec<Value> },
    Del { table: String, key: Key },
    /// Set a sequence's last-allocated value (absolute, so replay is deterministic).
    SeqSet { name: String, value: i64 },
    SeqDrop { name: String },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LogEntry {
    pub v: u64,
    pub proxy: String,
    /// Unique per commit attempt batch; lets a writer recognise its own entry when a
    /// PUT succeeded but the response was lost and a retry got 412.
    #[serde(default)]
    pub batch: String,
    /// Number of client transactions folded into this entry (group commit).
    #[serde(default)]
    pub txns: u32,
    pub ts_ms: i64,
    pub ops: Vec<Op>,
}

impl DbState {
    pub fn apply(&mut self, op: &Op) {
        match op {
            Op::PutTable { schema, meta } => {
                let name = schema.table_name.clone();
                match self.tables.get_mut(&name) {
                    Some(t) => {
                        t.schema = schema.clone();
                        t.meta = meta.clone();
                    }
                    None => {
                        self.tables.insert(
                            name,
                            TableState { schema: schema.clone(), meta: meta.clone(), rows: Default::default() },
                        );
                    }
                }
            }
            Op::DropTable { name } => {
                self.tables.remove(name);
            }
            Op::Put { table, key, row } => {
                if let Some(t) = self.tables.get_mut(table) {
                    t.rows.insert(key.clone(), Arc::new(row.clone()));
                }
            }
            Op::Del { table, key } => {
                if let Some(t) = self.tables.get_mut(table) {
                    t.rows.remove(key);
                }
            }
            Op::SeqSet { name, value } => {
                self.seqs.insert(name.clone(), *value);
            }
            Op::SeqDrop { name } => {
                self.seqs.remove(name);
            }
        }
    }

    pub fn next_oid(&self) -> u32 {
        16384 + self.tables.values().map(|t| t.meta.oid.saturating_sub(16384)).max().unwrap_or(0) + 64
    }
}

/// What a committed entry touched; used for conflict checks.
#[derive(Default, Debug)]
pub struct WriteSummary {
    batch: String,
    keys: HashSet<(String, Key)>,
    schema_tables: HashSet<String>,
    touched_tables: HashSet<String>,
    seqs: HashSet<String>,
}

impl WriteSummary {
    pub fn of(ops: &[Op]) -> Self {
        let mut s = WriteSummary::default();
        for op in ops {
            match op {
                Op::PutTable { schema, .. } => {
                    s.schema_tables.insert(schema.table_name.clone());
                    s.touched_tables.insert(schema.table_name.clone());
                }
                Op::DropTable { name } => {
                    s.schema_tables.insert(name.clone());
                    s.touched_tables.insert(name.clone());
                }
                Op::Put { table, key, .. } | Op::Del { table, key } => {
                    s.keys.insert((table.clone(), key.clone()));
                    s.touched_tables.insert(table.clone());
                }
                Op::SeqSet { name, .. } | Op::SeqDrop { name } => {
                    s.seqs.insert(name.clone());
                }
            }
        }
        s
    }

    fn merge(&mut self, o: &WriteSummary) {
        self.keys.extend(o.keys.iter().cloned());
        self.schema_tables.extend(o.schema_tables.iter().cloned());
        self.touched_tables.extend(o.touched_tables.iter().cloned());
        self.seqs.extend(o.seqs.iter().cloned());
    }

    /// Returns a human-readable reason if `self` (ours) conflicts with `other` (theirs).
    fn conflicts_with(&self, other: &WriteSummary) -> Option<String> {
        if let Some((t, k)) = self.keys.iter().find(|k| other.keys.contains(*k)) {
            return Some(format!("row {k:?} in table {t} was modified concurrently"));
        }
        if let Some(t) = self.touched_tables.iter().find(|t| other.schema_tables.contains(*t)) {
            return Some(format!("table {t} was altered concurrently"));
        }
        if let Some(t) = self.schema_tables.iter().find(|t| other.touched_tables.contains(*t)) {
            return Some(format!("table {t} was written while being altered"));
        }
        if let Some(s) = self.seqs.iter().find(|s| other.seqs.contains(*s)) {
            return Some(format!("sequence {s} was advanced concurrently"));
        }
        None
    }
}

#[derive(Debug)]
pub enum CommitError {
    /// SQLSTATE 40001
    Serialization(String),
    /// SQLSTATE 23505
    Unique(String),
    Other(anyhow::Error),
}

impl std::fmt::Display for CommitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CommitError::Serialization(m) => write!(f, "could not serialize access: {m}"),
            CommitError::Unique(m) => write!(f, "{m}"),
            CommitError::Other(e) => write!(f, "storage error: {e:#}"),
        }
    }
}

#[derive(Default, Debug)]
pub struct EngineStats {
    pub commits: AtomicU64,
    pub commit_attempts: AtomicU64,
    pub rebases: AtomicU64,
    pub aborts_conflict: AtomicU64,
    pub aborts_unique: AtomicU64,
    pub refreshes: AtomicU64,
    pub refreshes_coalesced: AtomicU64,
    pub entries_applied: AtomicU64,
    pub commit_us_total: AtomicU64,
    pub commit_us_max: AtomicU64,
    pub checkpoints: AtomicU64,
    pub batches: AtomicU64,
    pub ambiguous_resolved: AtomicU64,
}

const RECENT_KEEP: usize = 50_000;
const SEQ_BLOCK: i64 = 100;

/// Row locks among transactions on this proxy, held from first write until commit or
/// rollback, so local writers wait for each other like Postgres instead of failing with
/// 40001. Writers on different proxies still resolve optimistically at commit.
#[derive(Default)]
pub struct LockTable {
    held: Mutex<HashMap<(String, Key), u64>>,
    by_txn: Mutex<HashMap<u64, Vec<(String, Key)>>>,
    waits_for: Mutex<HashMap<u64, u64>>,
    released: tokio::sync::Notify,
    pub waits: AtomicU64,
    pub deadlocks: AtomicU64,
}

pub enum LockWait {
    Acquired,
    Deadlock,
    Timeout,
}

impl LockTable {
    /// Take all `keys` for `txn`, or return the first other transaction holding one.
    pub fn try_acquire(&self, txn: u64, keys: &[(String, Key)]) -> Result<(), u64> {
        let mut held = self.held.lock().unwrap();
        if let Some(h) = keys.iter().find_map(|k| held.get(k).copied().filter(|h| *h != txn)) {
            return Err(h);
        }
        let mut by = self.by_txn.lock().unwrap();
        let mine = by.entry(txn).or_default();
        for k in keys {
            if held.insert(k.clone(), txn).is_none() {
                mine.push(k.clone());
            }
        }
        Ok(())
    }

    pub fn release(&self, txn: u64) {
        let keys = self.by_txn.lock().unwrap().remove(&txn).unwrap_or_default();
        if !keys.is_empty() {
            let mut held = self.held.lock().unwrap();
            for k in keys {
                if held.get(&k) == Some(&txn) {
                    held.remove(&k);
                }
            }
        }
        self.waits_for.lock().unwrap().remove(&txn);
        self.released.notify_waiters();
    }

    fn holds_any(&self, txn: u64) -> bool {
        self.by_txn.lock().unwrap().get(&txn).map(|v| !v.is_empty()).unwrap_or(false)
    }

    /// Wait until `holder` releases its locks. Detects wait cycles (deadlock).
    pub async fn wait_for(&self, txn: u64, holder: u64, timeout: Duration) -> LockWait {
        self.waits.fetch_add(1, Ordering::Relaxed);
        {
            let mut w = self.waits_for.lock().unwrap();
            let mut cur = holder;
            for _ in 0..64 {
                if cur == txn {
                    self.deadlocks.fetch_add(1, Ordering::Relaxed);
                    return LockWait::Deadlock;
                }
                match w.get(&cur) {
                    Some(n) => cur = *n,
                    None => break,
                }
            }
            w.insert(txn, holder);
        }
        let deadline = Instant::now() + timeout;
        let result = loop {
            let notified = self.released.notified();
            if !self.holds_any(holder) {
                break LockWait::Acquired;
            }
            if Instant::now() >= deadline {
                break LockWait::Timeout;
            }
            let _ = tokio::time::timeout(Duration::from_millis(200), notified).await;
        };
        self.waits_for.lock().unwrap().remove(&txn);
        result
    }
}

/// Row keys written by `ops`, for locking.
pub fn write_keys(ops: &[Op]) -> Vec<(String, Key)> {
    ops.iter()
        .filter_map(|op| match op {
            Op::Put { table, key, .. } | Op::Del { table, key } => Some((table.clone(), key.clone())),
            _ => None,
        })
        .collect()
}

pub struct Engine {
    pub store: Arc<ObjStore>,
    pub proxy_id: String,
    state: RwLock<Arc<DbState>>,
    recent: Mutex<BTreeMap<u64, Arc<WriteSummary>>>,
    refresh_lock: tokio::sync::Mutex<Instant>,
    last_refresh_done: Mutex<Instant>,
    seq_cache: Mutex<HashMap<String, (i64, i64)>>,
    checkpoint_every: u64,
    freshness: Duration,
    /// Number of log versions to probe per refresh (0 = always LIST).
    probe_window: u64,
    commit_tx: tokio::sync::mpsc::UnboundedSender<Pending>,
    pub locks: LockTable,
    next_txn: AtomicU64,
    pub stats: EngineStats,
}

/// A transaction waiting for the proxy's committer task.
struct Pending {
    base: u64,
    ops: Vec<Op>,
    summary: WriteSummary,
    done: tokio::sync::oneshot::Sender<Result<u64, CommitError>>,
}

pub fn log_key(v: u64) -> String {
    format!("log/{v:020}.json")
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[derive(Serialize, Deserialize)]
struct CheckpointTable {
    schema: Schema,
    meta: TableMeta,
    rows: Vec<(Key, Vec<Value>)>,
}

#[derive(Serialize, Deserialize)]
struct CheckpointManifest {
    version: u64,
    tables: Vec<(String, String)>, // (table name, object key)
    seqs: Vec<(String, i64)>,
    written_by: String,
    ts_ms: i64,
}

impl Engine {
    pub async fn open(store: ObjStore, proxy_id: String, checkpoint_every: u64, freshness: Duration) -> Result<Arc<Self>> {
        let long_ago = Instant::now() - Duration::from_secs(3600);
        let (commit_tx, commit_rx) = tokio::sync::mpsc::unbounded_channel();
        let engine = Arc::new(Engine {
            store: Arc::new(store),
            proxy_id,
            state: RwLock::new(Arc::new(DbState::default())),
            recent: Mutex::new(BTreeMap::new()),
            refresh_lock: tokio::sync::Mutex::new(long_ago),
            last_refresh_done: Mutex::new(long_ago),
            seq_cache: Mutex::new(HashMap::new()),
            checkpoint_every,
            freshness,
            probe_window: std::env::var("PGS3_PROBE_WINDOW").ok().and_then(|v| v.parse().ok()).unwrap_or(4),
            commit_tx,
            locks: LockTable::default(),
            next_txn: AtomicU64::new(1),
            stats: EngineStats::default(),
        });
        engine.load_checkpoint().await?;
        engine.refresh().await?;
        tokio::spawn(Self::committer(engine.clone(), commit_rx));
        Ok(engine)
    }

    pub fn new_txn_id(&self) -> u64 {
        self.next_txn.fetch_add(1, Ordering::Relaxed)
    }

    pub fn snapshot(&self) -> Arc<DbState> {
        self.state.read().unwrap().clone()
    }

    async fn load_checkpoint(&self) -> Result<()> {
        let Some(hint) = self.store.get("checkpoints/_latest.json").await? else {
            return Ok(());
        };
        let v: u64 = serde_json::from_slice::<serde_json::Value>(&hint)?["version"]
            .as_u64()
            .ok_or_else(|| anyhow!("bad checkpoint hint"))?;
        let Some(man) = self.store.get(&format!("checkpoints/{v:020}/_manifest.json")).await? else {
            tracing::warn!("checkpoint hint points at incomplete checkpoint {v}; replaying log");
            return Ok(());
        };
        let man: CheckpointManifest = serde_json::from_slice(&man)?;
        let tables: Vec<CheckpointTable> = stream::iter(man.tables.iter().cloned())
            .map(|(_, key)| async move {
                let bytes = self.store.get(&key).await?.ok_or_else(|| anyhow!("missing {key}"))?;
                Ok::<_, anyhow::Error>(serde_json::from_slice::<CheckpointTable>(&bytes)?)
            })
            .buffered(16)
            .try_collect()
            .await?;
        let mut st = DbState { version: man.version, ..Default::default() };
        for t in tables {
            let rows = t.rows.into_iter().map(|(k, r)| (k, Arc::new(r))).collect();
            st.tables.insert(t.schema.table_name.clone(), TableState { schema: t.schema, meta: t.meta, rows });
        }
        for (n, v) in man.seqs {
            st.seqs.insert(n, v);
        }
        tracing::info!(version = man.version, tables = st.tables.len(), "loaded checkpoint");
        *self.state.write().unwrap() = Arc::new(st);
        Ok(())
    }

    /// Apply an entry if it is the next one; ignore it if already applied.
    fn apply_entry(&self, e: &LogEntry) -> Result<()> {
        let mut guard = self.state.write().unwrap();
        if guard.version >= e.v {
            return Ok(());
        }
        if guard.version + 1 != e.v {
            bail!("log gap: have {}, got {}", guard.version, e.v);
        }
        let mut next = (**guard).clone();
        for op in &e.ops {
            next.apply(op);
        }
        next.version = e.v;
        *guard = Arc::new(next);
        drop(guard);
        let mut recent = self.recent.lock().unwrap();
        let mut ws = WriteSummary::of(&e.ops);
        ws.batch = e.batch.clone();
        recent.insert(e.v, Arc::new(ws));
        while recent.len() > RECENT_KEEP {
            let first = *recent.keys().next().unwrap();
            recent.remove(&first);
        }
        self.stats.entries_applied.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Bring local state up to the latest committed version in S3.
    /// Concurrent callers share one LIST if it started after they asked.
    pub async fn refresh(&self) -> Result<()> {
        let requested = Instant::now();
        let mut last_start = self.refresh_lock.lock().await;
        if *last_start >= requested {
            self.stats.refreshes_coalesced.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        *last_start = Instant::now();
        self.stats.refreshes.fetch_add(1, Ordering::Relaxed);
        let cur = self.snapshot().version;
        if self.probe_window > 0 && cur > 0 {
            self.refresh_by_probe(cur).await?;
            *self.last_refresh_done.lock().unwrap() = Instant::now();
            return Ok(());
        }
        let keys = self.store.list_after("log/", Some(&log_key(cur))).await?;
        let mut versions: Vec<u64> = keys
            .iter()
            .filter_map(|k| k.strip_prefix("log/")?.strip_suffix(".json")?.parse().ok())
            .filter(|v| *v > cur)
            .collect();
        versions.sort_unstable();
        let entries: Vec<LogEntry> = stream::iter(versions)
            .map(|v| async move {
                let bytes = self.store.get(&log_key(v)).await?.ok_or_else(|| anyhow!("log {v} vanished"))?;
                serde_json::from_slice::<LogEntry>(&bytes).with_context(|| format!("decode log {v}"))
            })
            .buffered(16)
            .try_collect()
            .await?;
        for e in &entries {
            self.apply_entry(e)?;
        }
        *self.last_refresh_done.lock().unwrap() = Instant::now();
        Ok(())
    }

    /// GET versions cur+1..cur+W in parallel; apply the contiguous prefix that exists.
    /// A 404 on version n proves no commit at n had finished when the GET ran, so the
    /// result is at least as fresh as the moment refresh() was called.
    async fn refresh_by_probe(&self, mut cur: u64) -> Result<()> {
        let mut window = self.probe_window;
        loop {
            let found: Vec<Option<Vec<u8>>> = futures::future::try_join_all(
                (cur + 1..=cur + window).map(|v| async move { self.store.get(&log_key(v)).await }),
            )
            .await?;
            let mut applied = 0;
            for (i, body) in found.into_iter().enumerate() {
                let Some(bytes) = body else { break };
                let e: LogEntry = serde_json::from_slice(&bytes).with_context(|| format!("decode log {}", cur + 1 + i as u64))?;
                self.apply_entry(&e)?;
                applied += 1;
            }
            cur += applied;
            if applied < window {
                return Ok(());
            }
            window = (window * 2).min(64);
        }
    }

    /// Called at transaction start. With freshness = 0, every transaction sees every
    /// commit that finished before it began, on any proxy.
    pub async fn ensure_fresh(&self) -> Result<()> {
        if !self.freshness.is_zero() && self.last_refresh_done.lock().unwrap().elapsed() < self.freshness {
            return Ok(());
        }
        self.refresh().await
    }

    async fn summaries_between(&self, after: u64, upto: u64) -> Result<Vec<Arc<WriteSummary>>> {
        let mut out = Vec::new();
        let mut missing = Vec::new();
        {
            let recent = self.recent.lock().unwrap();
            for v in after + 1..=upto {
                match recent.get(&v) {
                    Some(s) => out.push(s.clone()),
                    None => missing.push(v),
                }
            }
        }
        for v in missing {
            let bytes = self.store.get(&log_key(v)).await?.ok_or_else(|| anyhow!("log {v} vanished"))?;
            let e: LogEntry = serde_json::from_slice(&bytes)?;
            out.push(Arc::new(WriteSummary::of(&e.ops)));
        }
        Ok(out)
    }

    /// Commit a transaction's ops that were produced against snapshot `base`.
    /// Transactions are queued to this proxy's single committer, which folds everything
    /// waiting into one log entry (group commit): one S3 PUT for many transactions.
    pub async fn commit(&self, base: u64, ops: Vec<Op>) -> Result<u64, CommitError> {
        if ops.is_empty() {
            return Ok(base);
        }
        let started = Instant::now();
        let (done, wait) = tokio::sync::oneshot::channel();
        let summary = WriteSummary::of(&ops);
        self.commit_tx
            .send(Pending { base, ops, summary, done })
            .map_err(|_| CommitError::Other(anyhow!("committer stopped")))?;
        let r = wait.await.map_err(|_| CommitError::Other(anyhow!("committer dropped request")))?;
        if r.is_ok() {
            self.stats.commits.fetch_add(1, Ordering::Relaxed);
            let us = started.elapsed().as_micros() as u64;
            self.stats.commit_us_total.fetch_add(us, Ordering::Relaxed);
            self.stats.commit_us_max.fetch_max(us, Ordering::Relaxed);
        }
        r
    }

    async fn committer(self: Arc<Self>, mut rx: tokio::sync::mpsc::UnboundedReceiver<Pending>) {
        const MAX_BATCH: usize = 512;
        while let Some(first) = rx.recv().await {
            let mut batch = vec![first];
            while batch.len() < MAX_BATCH {
                match rx.try_recv() {
                    Ok(p) => batch.push(p),
                    Err(_) => break,
                }
            }
            self.commit_batch(batch).await;
        }
    }

    async fn commit_batch(&self, mut members: Vec<Pending>) {
        let batch_id = uuid::Uuid::new_v4().to_string();
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            let head = self.snapshot();
            // Admit each member that does not conflict with anything committed since its
            // snapshot, nor with members admitted ahead of it, and passes unique checks.
            let mut st = (*head).clone();
            let mut admitted: Vec<Pending> = Vec::new();
            let mut combined = WriteSummary::default();
            for m in members.drain(..) {
                let mut reason = None;
                if m.base < head.version {
                    match self.summaries_between(m.base, head.version).await {
                        Ok(list) => reason = list.iter().find_map(|t| m.summary.conflicts_with(t)),
                        Err(e) => {
                            let _ = m.done.send(Err(CommitError::Other(e)));
                            continue;
                        }
                    }
                }
                if reason.is_none() {
                    reason = m.summary.conflicts_with(&combined);
                }
                if let Some(r) = reason {
                    self.stats.aborts_conflict.fetch_add(1, Ordering::Relaxed);
                    let _ = m.done.send(Err(CommitError::Serialization(r)));
                    continue;
                }
                let mut next = st.clone();
                for op in &m.ops {
                    next.apply(op);
                }
                if let Err(msg) = check_unique_applied(&next, &m.ops) {
                    self.stats.aborts_unique.fetch_add(1, Ordering::Relaxed);
                    let _ = m.done.send(Err(CommitError::Unique(msg)));
                    continue;
                }
                if m.base < head.version {
                    self.stats.rebases.fetch_add(1, Ordering::Relaxed);
                }
                st = next;
                combined.merge(&m.summary);
                admitted.push(Pending { base: head.version, ..m });
            }
            if admitted.is_empty() {
                return;
            }
            let v = head.version + 1;
            let ops: Vec<Op> = admitted.iter().flat_map(|m| m.ops.iter().cloned()).collect();
            let entry = LogEntry {
                v,
                proxy: self.proxy_id.clone(),
                batch: batch_id.clone(),
                txns: admitted.len() as u32,
                ts_ms: now_ms(),
                ops,
            };
            self.stats.commit_attempts.fetch_add(1, Ordering::Relaxed);
            let outcome = match serde_json::to_vec(&entry) {
                Ok(body) => self.store.put_if_absent(&log_key(v), body).await,
                Err(e) => Err(e.into()),
            };
            let won = match outcome {
                Ok(PutOutcome::Created) => true,
                Ok(o) => {
                    if o == PutOutcome::Conflict {
                        tokio::time::sleep(Duration::from_millis(2 + (attempt as u64 % 8))).await;
                    }
                    if let Err(e) = self.refresh().await {
                        for m in admitted {
                            let _ = m.done.send(Err(CommitError::Other(anyhow!("{e:#}"))));
                        }
                        return;
                    }
                    // Did our own earlier attempt land (response lost, SDK retried)?
                    let ours = self.recent.lock().unwrap().get(&v).map(|w| w.batch == batch_id).unwrap_or(false);
                    if ours {
                        self.stats.ambiguous_resolved.fetch_add(1, Ordering::Relaxed);
                    }
                    ours
                }
                Err(e) => {
                    for m in admitted {
                        let _ = m.done.send(Err(CommitError::Other(anyhow!("{e:#}"))));
                    }
                    return;
                }
            };
            if won {
                if let Err(e) = self.apply_entry(&entry) {
                    tracing::error!("apply own entry {v}: {e:#}");
                }
                self.stats.batches.fetch_add(1, Ordering::Relaxed);
                for m in admitted {
                    let _ = m.done.send(Ok(v));
                }
                if self.checkpoint_every > 0 && v % self.checkpoint_every == 0 {
                    let snap = self.snapshot();
                    if snap.version == v {
                        self.spawn_checkpoint(snap);
                    }
                }
                return;
            }
            members = admitted;
        }
    }

    /// For READ COMMITTED: does anything committed in (base, upto] overlap with `ops`?
    pub async fn conflict_since(&self, base: u64, upto: u64, ops: &[Op]) -> Result<Option<String>> {
        if ops.is_empty() || upto <= base {
            return Ok(None);
        }
        let ours = WriteSummary::of(ops);
        for theirs in self.summaries_between(base, upto).await? {
            if let Some(r) = ours.conflicts_with(&theirs) {
                self.stats.aborts_conflict.fetch_add(1, Ordering::Relaxed);
                return Ok(Some(r));
            }
        }
        Ok(None)
    }

    /// Allocate `n` sequence values (non-transactional, like Postgres nextval).
    /// Each proxy reserves blocks of SEQ_BLOCK so most calls are local.
    pub async fn nextval(&self, name: &str, n: i64) -> Result<Vec<i64>> {
        let mut out = Vec::with_capacity(n as usize);
        while (out.len() as i64) < n {
            {
                let mut cache = self.seq_cache.lock().unwrap();
                if let Some((next, end)) = cache.get_mut(name) {
                    while *next <= *end && (out.len() as i64) < n {
                        out.push(*next);
                        *next += 1;
                    }
                }
            }
            if (out.len() as i64) >= n {
                break;
            }
            let want = (n - out.len() as i64).max(SEQ_BLOCK);
            loop {
                self.refresh().await?;
                let snap = self.snapshot();
                let cur = *snap.seqs.get(name).ok_or_else(|| anyhow!("relation \"{name}\" does not exist"))?;
                let ops = vec![Op::SeqSet { name: name.to_owned(), value: cur + want }];
                match self.commit(snap.version, ops).await {
                    Ok(_) => {
                        self.seq_cache.lock().unwrap().insert(name.to_owned(), (cur + 1, cur + want));
                        break;
                    }
                    Err(CommitError::Serialization(_)) => continue,
                    Err(e) => bail!("{e}"),
                }
            }
        }
        Ok(out)
    }

    pub fn forget_seq(&self, name: &str) {
        self.seq_cache.lock().unwrap().remove(name);
    }

    fn spawn_checkpoint(&self, snap: Arc<DbState>) {
        // Safe to run on any proxy at any time: content for a version is deterministic,
        // and the manifest is created with If-None-Match so it is written once.
        let store = self.store.clone();
        let proxy = self.proxy_id.clone();
        self.stats.checkpoints.fetch_add(1, Ordering::Relaxed);
        tokio::spawn(async move {
            if let Err(e) = write_checkpoint(&store, &snap, &proxy).await {
                tracing::warn!("checkpoint {} failed: {e:#}", snap.version);
            }
        });
    }
}

fn object_safe(name: &str) -> String {
    if name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-') {
        name.to_owned()
    } else {
        format!("x{}", hex::encode(name))
    }
}

async fn write_checkpoint(store: &ObjStore, snap: &DbState, proxy: &str) -> Result<()> {
    let v = snap.version;
    let mut tables = Vec::new();
    for (name, t) in snap.tables.iter() {
        let key = format!("checkpoints/{v:020}/{}.json", object_safe(name));
        let ct = CheckpointTable {
            schema: t.schema.clone(),
            meta: t.meta.clone(),
            rows: t.rows.iter().map(|(k, r)| (k.clone(), (**r).clone())).collect(),
        };
        store.put(&key, serde_json::to_vec(&ct)?).await?;
        tables.push((name.clone(), key));
    }
    let man = CheckpointManifest {
        version: v,
        tables,
        seqs: snap.seqs.iter().map(|(k, v)| (k.clone(), *v)).collect(),
        written_by: proxy.to_owned(),
        ts_ms: now_ms(),
    };
    store.put_if_absent(&format!("checkpoints/{v:020}/_manifest.json"), serde_json::to_vec(&man)?).await?;
    store.put("checkpoints/_latest.json", serde_json::to_vec(&serde_json::json!({ "version": v }))?).await?;
    tracing::info!(version = v, "checkpoint written");
    Ok(())
}

// ---------------------------------------------------------------------------
// Unique constraints, enforced at commit time against the newest state so that two
// proxies cannot both insert the same unique value.

fn col_positions(schema: &Schema, cols: &[String]) -> Option<Vec<usize>> {
    let defs = schema.column_defs.as_ref()?;
    cols.iter().map(|c| defs.iter().position(|d| &d.name == c)).collect()
}

fn unique_constraints(t: &TableState) -> Vec<(String, Vec<usize>)> {
    let mut out = Vec::new();
    if let Some(defs) = &t.schema.column_defs {
        for (i, d) in defs.iter().enumerate() {
            if matches!(d.unique, Some(u) if !u.is_primary) {
                out.push((format!("{}_{}_key", t.schema.table_name, d.name), vec![i]));
            }
        }
    }
    for idx in &t.meta.indexes {
        if idx.unique || idx.primary {
            if let Some(pos) = col_positions(&t.schema, &idx.columns) {
                out.push((idx.name.clone(), pos));
            }
        }
    }
    out
}

pub fn check_unique(head: &DbState, ops: &[Op]) -> Result<(), String> {
    let mut st = head.clone();
    for op in ops {
        st.apply(op);
    }
    check_unique_applied(&st, ops)
}

/// Like `check_unique`, for a state that already has `ops` applied.
pub fn check_unique_applied(st: &DbState, ops: &[Op]) -> Result<(), String> {
    let mut puts: HashMap<&str, Vec<&Key>> = HashMap::new();
    for op in ops {
        if let Op::Put { table, key, .. } = op {
            puts.entry(table.as_str()).or_default().push(key);
        }
    }
    for (table, keys) in puts {
        let Some(t) = st.tables.get(table) else { continue };
        for (cname, pos) in unique_constraints(t) {
            let mut ours: HashMap<String, &Key> = HashMap::new();
            for k in &keys {
                let Some(row) = t.rows.get(*k) else { continue };
                let vals: Vec<&Value> = pos.iter().map(|p| &row[*p]).collect();
                if vals.iter().any(|v| matches!(v, Value::Null)) {
                    continue;
                }
                let sig = format!("{vals:?}");
                if let Some(prev) = ours.insert(sig.clone(), *k) {
                    if prev != *k {
                        return Err(format!("duplicate key value violates unique constraint \"{cname}\""));
                    }
                }
            }
            if ours.is_empty() {
                continue;
            }
            for (k, row) in t.rows.iter() {
                let vals: Vec<&Value> = pos.iter().map(|p| &row[*p]).collect();
                let sig = format!("{vals:?}");
                if let Some(our_key) = ours.get(&sig) {
                    if *our_key != k {
                        return Err(format!("duplicate key value violates unique constraint \"{cname}\""));
                    }
                }
            }
        }
    }
    Ok(())
}
