//! Stateless table storage in S3. Nothing here survives between calls: every read goes
//! to S3 and every write is a conditional S3 write.
//!
//! Layout (under the configured prefix):
//!   catalog/tables/<name>.json            table definition: columns, Postgres types, indexes, tgen
//!   catalog/indexes/<name>.json           index name -> table (for DROP INDEX)
//!   catalog/seqs/<name>.json              sequence value
//!   data/<tgen>/r/<key>                    one object per row {"k":key,"v":{colid:value},"lock":..}
//!   data/<tgen>/i/<index>/<v1>/../<key>    secondary index entry (empty object)
//!   data/<tgen>/u/<index>/<v1>/..          unique-index claim {"k":key,"txn":id}
//!   txns/<id>.json                        commit record of a multi-row transaction
//!
//! Concurrency (works the same for proxies in any AZ):
//! - A writer locks a row by rewriting the row object with a lock field, conditional on
//!   the ETag it read (If-Match), or on absence for new rows (If-None-Match). Another
//!   writer that finds the lock waits for it to clear, like a Postgres row lock.
//! - Readers never wait: a locked row still carries its last committed value.
//! - A transaction that wrote one row commits with one conditional PUT of the row.
//! - A transaction that wrote several rows commits by creating txns/<id>.json (If-None-Match);
//!   that single PUT makes all its rows visible at once. Readers that meet a row locked by a
//!   committed transaction take the new value from the record. Afterwards the rows are
//!   rewritten without the lock and the record is deleted.
//! - Locks carry a lease. If a proxy dies, the next writer that meets its expired lock
//!   creates txns/<id>.json as "aborted" (If-None-Match). Commit and abort race on the same
//!   key, so exactly one outcome wins, and the row is rolled forward or back accordingly.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use futures::stream::{self, StreamExt, TryStreamExt};
use gluesql_core::ast::ColumnDef;
use gluesql_core::data::{Key, Schema, Value};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::objstore::{Cond, ObjStore};

// ---------------------------------------------------------------------------
// Table definitions

#[derive(Clone, Debug, Serialize, Deserialize, Default, PartialEq)]
pub struct PgCol {
    /// Postgres type reported to clients: int2, int4, int8, numeric, varchar, bpchar, text,
    /// bool, bytea, float4, float8, date, timestamp, timestamptz, oid, json, jsonb, uuid.
    pub type_name: String,
    pub typmod: i32,
    pub serial_seq: Option<String>,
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
    pub fn composite_pk(&self) -> Option<&IndexDef> {
        self.indexes.iter().find(|i| i.primary && i.columns.len() > 1)
    }
}

pub type ColMap = BTreeMap<u32, Value>;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TableDef {
    pub name: String,
    /// Data lives under data/<tgen>/. TRUNCATE and DROP+CREATE start a new tgen.
    pub tgen: String,
    pub schema: Schema,
    pub meta: TableMeta,
    /// Stable id per column (position i of schema.column_defs has id col_ids[i]); rows
    /// are stored by id so ADD/DROP/RENAME COLUMN never rewrite rows.
    pub col_ids: Vec<u32>,
    pub next_col: u32,
    /// Value for columns added after a row was written.
    #[serde(default)]
    pub defaults: BTreeMap<u32, Value>,
    /// Columns that form the row key when it is a composite primary key (fixed at
    /// CREATE TABLE). Empty: GlueSQL's single-column primary key, or a generated key.
    #[serde(default)]
    pub key_cols: Vec<String>,
}

/// A secondary index as the storage layer sees it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct IndexSpec {
    pub name: String,
    pub col_ids: Vec<u32>,
    pub unique: bool,
}

impl TableDef {
    pub fn columns(&self) -> &[ColumnDef] {
        self.schema.column_defs.as_deref().unwrap_or(&[])
    }

    pub fn col_id(&self, name: &str) -> Option<u32> {
        self.columns().iter().position(|c| c.name == name).map(|i| self.col_ids[i])
    }

    pub fn decode(&self, m: &ColMap) -> Vec<Value> {
        self.columns()
            .iter()
            .zip(&self.col_ids)
            .map(|(def, id)| {
                let v = m.get(id).or_else(|| self.defaults.get(id)).cloned().unwrap_or(Value::Null);
                if matches!(v, Value::Null) {
                    v
                } else {
                    v.cast(&def.data_type).unwrap_or(v)
                }
            })
            .collect()
    }

    pub fn encode(&self, row: &[Value]) -> ColMap {
        self.col_ids.iter().zip(row).map(|(id, v)| (*id, v.clone())).collect()
    }

    /// Columns the row key is derived from (empty for generated keys).
    pub fn row_key_cols(&self) -> Vec<String> {
        match self.pk_index() {
            Some(i) => vec![self.columns()[i].name.clone()],
            None => self.key_cols.clone(),
        }
    }

    /// Indexes that need entries in S3. A primary key that is the row key needs none.
    pub fn index_specs(&self) -> Vec<IndexSpec> {
        let key = self.row_key_cols();
        self.meta
            .indexes
            .iter()
            .filter(|i| !(i.primary && i.columns == key))
            .filter_map(|i| {
                let ids: Option<Vec<u32>> = i.columns.iter().map(|c| self.col_id(c)).collect();
                ids.map(|col_ids| IndexSpec { name: i.name.clone(), col_ids, unique: i.unique })
            })
            .collect()
    }

    pub fn pk_index(&self) -> Option<usize> {
        self.columns().iter().position(|c| matches!(c.unique, Some(u) if u.is_primary))
    }
}

pub fn segs_of(spec: &IndexSpec, m: &ColMap) -> Vec<String> {
    spec.col_ids.iter().map(|c| val_seg(m.get(c).unwrap_or(&Value::Null))).collect()
}

// ---------------------------------------------------------------------------
// Object formats

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Lock {
    pub txn: String,
    pub exp: i64,
    pub proxy: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RowObj {
    pub k: Key,
    #[serde(default)]
    pub v: Option<ColMap>,
    #[serde(default)]
    pub lock: Option<Lock>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RecWrite {
    pub g: String,
    pub k: Key,
    pub v: Option<ColMap>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TxnRecord {
    pub status: String,
    pub ts: i64,
    #[serde(default)]
    pub writes: Vec<RecWrite>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct UClaim {
    k: Key,
    txn: String,
}

#[derive(Clone, Debug)]
pub enum Status {
    Committed(Arc<TxnRecord>),
    Aborted,
    Pending,
}

#[derive(Clone, Debug)]
pub enum Foreign {
    /// Held by a running transaction.
    Live(Lock),
    /// Holder's lease ran out without a commit record.
    Expired(Lock),
    /// Holder committed; the row still has to be rewritten with the new value.
    Committed(Lock, Option<ColMap>),
    Aborted(Lock),
}

/// One row as read from S3, with what a reader should see and what a writer must handle.
#[derive(Clone, Debug, Default)]
pub struct RowRead {
    /// ETag of the row object; None if the object does not exist.
    pub etag: Option<String>,
    pub obj: Option<RowObj>,
    /// Latest committed value (what a READ COMMITTED reader sees).
    pub value: Option<ColMap>,
    /// Lock held by another transaction, if any.
    pub foreign: Option<Foreign>,
}

pub enum LockOutcome {
    Locked(String),
    HeldBy(Lock),
    /// Row changed since it was read, or a stale lock was cleaned up: re-run the statement.
    Changed,
}

pub enum ClaimOutcome {
    Claimed { path: String, created: bool },
    Duplicate,
    HeldBy(String, Key, Lock),
    Retry,
}

#[derive(Debug)]
pub enum CommitErr {
    /// Single-row commit lost a race (the row changed since it was read).
    Conflict,
    /// Another proxy aborted this transaction because its lock lease expired.
    Aborted,
    Other(anyhow::Error),
}

impl From<anyhow::Error> for CommitErr {
    fn from(e: anyhow::Error) -> Self {
        CommitErr::Other(e)
    }
}

/// A transaction's writes. Lives in the client session until COMMIT/ROLLBACK, like a
/// Postgres backend's uncommitted state; locks it holds are recorded in S3.
#[derive(Clone, Debug, Default)]
pub struct TxnBuf {
    pub id: String,
    pub writes: BTreeMap<(String, String), BufWrite>,
    pub claims: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct BufWrite {
    pub table: String,
    pub tgen: String,
    pub key: Key,
    pub new: Option<ColMap>,
    pub old: Option<ColMap>,
    /// Current ETag of the row object we must match on the final write.
    pub etag: Option<String>,
    pub locked: bool,
    /// The row object did not exist before this transaction.
    pub created: bool,
    pub indexes: Vec<IndexSpec>,
}

impl TxnBuf {
    pub fn new() -> Self {
        TxnBuf { id: uuid::Uuid::new_v4().simple().to_string(), ..Default::default() }
    }
}

#[derive(Default, Debug)]
pub struct Stats {
    pub reads: AtomicU64,
    pub scans: AtomicU64,
    pub index_probes: AtomicU64,
    pub locks: AtomicU64,
    pub lock_waits: AtomicU64,
    pub lock_timeouts: AtomicU64,
    pub commits_single: AtomicU64,
    pub commits_multi: AtomicU64,
    pub conflicts: AtomicU64,
    pub rollbacks: AtomicU64,
    pub rollforwards: AtomicU64,
    pub lease_aborts: AtomicU64,
    pub commit_us_total: AtomicU64,
}

// ---------------------------------------------------------------------------
// Key encoding

fn pct(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.' {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn unpct(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            out.push(u8::from_str_radix(s.get(i + 1..i + 3)?, 16).ok()?);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

pub fn key_seg(k: &Key) -> String {
    pct(&serde_json::to_string(k).unwrap_or_default())
}

pub fn seg_key(s: &str) -> Option<Key> {
    serde_json::from_str(&unpct(s)?).ok()
}

/// Index value encoding. Numbers are canonical across int/decimal types so that a column
/// whose type was widened (ALTER COLUMN TYPE) keeps matching its existing entries.
pub fn val_seg(v: &Value) -> String {
    let int = |x: i128| format!("n{x}");
    let canon = match v {
        Value::Null => return "~".into(),
        Value::Bool(b) => format!("b{}", *b as u8),
        Value::Str(s) => format!("s{s}"),
        Value::I8(x) => int(*x as i128),
        Value::I16(x) => int(*x as i128),
        Value::I32(x) => int(*x as i128),
        Value::I64(x) => int(*x as i128),
        Value::I128(x) => int(*x),
        Value::U8(x) => int(*x as i128),
        Value::U16(x) => int(*x as i128),
        Value::U32(x) => int(*x as i128),
        Value::U64(x) => int(*x as i128),
        Value::U128(x) => format!("n{x}"),
        Value::Decimal(d) => format!("n{}", d.normalize()),
        Value::F32(f) => format!("n{f}"),
        Value::F64(f) => format!("n{f}"),
        Value::Timestamp(t) => format!("t{}", t.format("%Y-%m-%dT%H:%M:%S%.f")),
        other => format!("j{}", serde_json::to_string(other).unwrap_or_default()),
    };
    let p = pct(&canon);
    if p.len() > 180 {
        format!("h{}", hex::encode(Sha256::digest(canon.as_bytes())))
    } else {
        p
    }
}

fn table_path(name: &str) -> String {
    format!("catalog/tables/{}.json", pct(name))
}
fn index_reg_path(name: &str) -> String {
    format!("catalog/indexes/{}.json", pct(name))
}
fn seq_path(name: &str) -> String {
    format!("catalog/seqs/{}.json", pct(name))
}
pub fn row_prefix(tgen: &str) -> String {
    format!("data/{tgen}/r/")
}
pub fn row_path(tgen: &str, k: &Key) -> String {
    format!("data/{tgen}/r/{}", key_seg(k))
}
pub fn idx_prefix(tgen: &str, idx: &str, segs: &[String]) -> String {
    let mut p = format!("data/{tgen}/i/{}/", pct(idx));
    for s in segs {
        p.push_str(s);
        p.push('/');
    }
    p
}
fn idx_path(tgen: &str, idx: &str, segs: &[String], k: &Key) -> String {
    format!("{}{}", idx_prefix(tgen, idx, segs), key_seg(k))
}
fn uniq_path(tgen: &str, idx: &str, segs: &[String]) -> String {
    format!("data/{tgen}/u/{}/{}", pct(idx), segs.join("/"))
}
fn txn_path(id: &str) -> String {
    format!("txns/{id}.json")
}

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

const PARALLEL: usize = 64;

pub struct RowStore {
    pub store: Arc<ObjStore>,
    pub proxy_id: String,
    pub lease_ms: i64,
    pub lock_wait: Duration,
    pub stats: Stats,
}

impl RowStore {
    pub fn new(store: ObjStore, proxy_id: String) -> Self {
        let env_ms = |k: &str, d: u64| std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d);
        RowStore {
            store: Arc::new(store),
            proxy_id,
            lease_ms: env_ms("PGS3_LOCK_LEASE_MS", 60_000) as i64,
            lock_wait: Duration::from_millis(env_ms("PGS3_LOCK_WAIT_MS", 20_000)),
            stats: Stats::default(),
        }
    }

    // ---- catalog -----------------------------------------------------------

    pub async fn get_table(&self, name: &str) -> Result<Option<(TableDef, String)>> {
        match self.store.get_versioned(&table_path(name)).await? {
            Some((b, etag)) => Ok(Some((serde_json::from_slice(&b).context("table def")?, etag))),
            None => Ok(None),
        }
    }

    /// Conditional write of a table definition. Returns false if someone else changed it.
    pub async fn put_table(&self, def: &TableDef, cond: Cond) -> Result<bool> {
        Ok(self.store.put_cond(&table_path(&def.name), serde_json::to_vec(def)?, cond).await?.is_some())
    }

    pub async fn delete_table(&self, name: &str) -> Result<()> {
        self.store.delete(&table_path(name)).await
    }

    pub async fn table_names(&self) -> Result<Vec<String>> {
        Ok(self
            .store
            .list_prefix("catalog/tables/")
            .await?
            .iter()
            .filter_map(|k| unpct(k.strip_prefix("catalog/tables/")?.strip_suffix(".json")?))
            .collect())
    }

    pub async fn all_tables(&self) -> Result<Vec<TableDef>> {
        let names = self.table_names().await?;
        let defs: Vec<Option<(TableDef, String)>> =
            stream::iter(names).map(|n| async move { self.get_table(&n).await }).buffered(PARALLEL).try_collect().await?;
        Ok(defs.into_iter().flatten().map(|(d, _)| d).collect())
    }

    pub async fn register_index(&self, index: &str, table: &str) -> Result<()> {
        self.store.put_etag(&index_reg_path(index), serde_json::to_vec(&serde_json::json!({ "table": table }))?).await?;
        Ok(())
    }

    pub async fn index_table(&self, index: &str) -> Result<Option<String>> {
        Ok(match self.store.get_versioned(&index_reg_path(index)).await? {
            Some((b, _)) => serde_json::from_slice::<serde_json::Value>(&b)?["table"].as_str().map(str::to_owned),
            None => None,
        })
    }

    pub async fn unregister_index(&self, index: &str) -> Result<()> {
        self.store.delete(&index_reg_path(index)).await
    }

    // ---- sequences ---------------------------------------------------------

    pub async fn create_seq(&self, name: &str, last: i64) -> Result<bool> {
        let body = serde_json::to_vec(&serde_json::json!({ "value": last }))?;
        Ok(self.store.put_cond(&seq_path(name), body, Cond::Absent).await?.is_some())
    }

    pub async fn drop_seq(&self, name: &str) -> Result<()> {
        self.store.delete(&seq_path(name)).await
    }

    pub async fn seq_names(&self) -> Result<Vec<String>> {
        Ok(self
            .store
            .list_prefix("catalog/seqs/")
            .await?
            .iter()
            .filter_map(|k| unpct(k.strip_prefix("catalog/seqs/")?.strip_suffix(".json")?))
            .collect())
    }

    /// Reserve `n` values with a compare-and-swap on the sequence object.
    pub async fn nextval(&self, name: &str, n: i64) -> Result<Vec<i64>> {
        loop {
            let (b, etag) = self
                .store
                .get_versioned(&seq_path(name))
                .await?
                .ok_or_else(|| anyhow!("relation \"{name}\" does not exist"))?;
            let cur = serde_json::from_slice::<serde_json::Value>(&b)?["value"].as_i64().unwrap_or(0);
            let body = serde_json::to_vec(&serde_json::json!({ "value": cur + n }))?;
            if self.store.put_cond(&seq_path(name), body, Cond::Etag(etag)).await?.is_some() {
                return Ok((cur + 1..=cur + n).collect());
            }
        }
    }

    // ---- reads -------------------------------------------------------------

    async fn txn_status(&self, id: &str, memo: &Mutex<HashMap<String, Status>>) -> Result<Status> {
        if let Some(s) = memo.lock().unwrap().get(id) {
            return Ok(s.clone());
        }
        let st = match self.store.get_versioned(&txn_path(id)).await? {
            Some((b, _)) => {
                let rec: TxnRecord = serde_json::from_slice(&b)?;
                if rec.status == "committed" {
                    Status::Committed(Arc::new(rec))
                } else {
                    Status::Aborted
                }
            }
            None => Status::Pending,
        };
        if !matches!(st, Status::Pending) {
            memo.lock().unwrap().insert(id.to_owned(), st.clone());
        }
        Ok(st)
    }

    pub async fn read_row(&self, tgen: &str, key: &Key, me: &str, memo: &Mutex<HashMap<String, Status>>) -> Result<RowRead> {
        self.stats.reads.fetch_add(1, Ordering::Relaxed);
        let path = row_path(tgen, key);
        for attempt in 0..2 {
            let Some((bytes, etag)) = self.store.get_versioned(&path).await? else {
                return Ok(RowRead::default());
            };
            let obj: RowObj = serde_json::from_slice(&bytes).with_context(|| format!("decode {path}"))?;
            let Some(lock) = obj.lock.clone() else {
                return Ok(RowRead { value: obj.v.clone(), etag: Some(etag), obj: Some(obj), foreign: None });
            };
            if lock.txn == me {
                return Ok(RowRead { value: obj.v.clone(), etag: Some(etag), obj: Some(obj), foreign: None });
            }
            let (value, foreign) = match self.txn_status(&lock.txn, memo).await? {
                Status::Committed(rec) => {
                    let v = rec.writes.iter().find(|w| w.g == tgen && w.k == *key).and_then(|w| w.v.clone());
                    (v.clone(), Foreign::Committed(lock, v))
                }
                Status::Aborted => (obj.v.clone(), Foreign::Aborted(lock)),
                Status::Pending => {
                    if attempt == 0 {
                        // The record may have been deleted after the rows were applied;
                        // re-read once so we don't return a value that was just replaced.
                        continue;
                    }
                    if lock.exp < now_ms() {
                        (obj.v.clone(), Foreign::Expired(lock))
                    } else {
                        (obj.v.clone(), Foreign::Live(lock))
                    }
                }
            };
            return Ok(RowRead { value, etag: Some(etag), obj: Some(obj), foreign: Some(foreign) });
        }
        unreachable!()
    }

    pub async fn read_rows(
        &self,
        tgen: &str,
        keys: Vec<Key>,
        me: &str,
        memo: &Mutex<HashMap<String, Status>>,
    ) -> Result<Vec<(Key, RowRead)>> {
        stream::iter(keys)
            .map(|k| async move {
                let r = self.read_row(tgen, &k, me, memo).await?;
                Ok::<_, anyhow::Error>((k, r))
            })
            .buffer_unordered(PARALLEL)
            .try_collect()
            .await
    }

    pub async fn list_row_keys(&self, tgen: &str) -> Result<Vec<Key>> {
        self.stats.scans.fetch_add(1, Ordering::Relaxed);
        let p = row_prefix(tgen);
        Ok(self.store.list_prefix(&p).await?.iter().filter_map(|k| seg_key(k.strip_prefix(&p)?)).collect())
    }

    pub async fn probe_index(&self, tgen: &str, idx: &str, segs: &[String]) -> Result<Vec<Key>> {
        self.stats.index_probes.fetch_add(1, Ordering::Relaxed);
        let p = idx_prefix(tgen, idx, segs);
        Ok(self
            .store
            .list_prefix(&p)
            .await?
            .iter()
            .filter_map(|k| seg_key(k.strip_prefix(&p)?.rsplit('/').next()?))
            .collect())
    }

    pub async fn has_rows(&self, tgen: &str) -> Result<bool> {
        Ok(!self.list_row_keys(tgen).await?.is_empty())
    }

    // ---- locks -------------------------------------------------------------

    async fn put_row(&self, tgen: &str, obj: &RowObj, cond: Cond) -> Result<Option<String>> {
        self.store.put_cond(&row_path(tgen, &obj.k), serde_json::to_vec(obj)?, cond).await
    }

    /// Clean up after a holder that committed, aborted, or let its lease expire.
    async fn resolve_foreign(&self, tgen: &str, key: &Key, read: &RowRead) -> Result<()> {
        let Some(etag) = read.etag.clone() else { return Ok(()) };
        let old = read.obj.as_ref().and_then(|o| o.v.clone());
        match &read.foreign {
            Some(Foreign::Committed(_, v)) => {
                self.stats.rollforwards.fetch_add(1, Ordering::Relaxed);
                let _ = self.finish_row(tgen, key, v.clone(), etag).await?;
            }
            Some(Foreign::Aborted(_)) => {
                let _ = self.finish_row(tgen, key, old, etag).await?;
            }
            Some(Foreign::Expired(l)) => {
                let rec = TxnRecord { status: "aborted".into(), ts: now_ms(), writes: vec![] };
                if self.store.put_cond(&txn_path(&l.txn), serde_json::to_vec(&rec)?, Cond::Absent).await?.is_some() {
                    self.stats.lease_aborts.fetch_add(1, Ordering::Relaxed);
                    let _ = self.finish_row(tgen, key, old, etag).await?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Write a row's final committed value without a lock (or remove it). Returns false
    /// if the row object changed since `etag`.
    async fn finish_row(&self, tgen: &str, key: &Key, v: Option<ColMap>, etag: String) -> Result<bool> {
        match v {
            Some(v) => Ok(self.put_row(tgen, &RowObj { k: key.clone(), v: Some(v), lock: None }, Cond::Etag(etag)).await?.is_some()),
            None => {
                // Tombstone first (conditional, so we only delete what we expect), then delete.
                if self.put_row(tgen, &RowObj { k: key.clone(), v: None, lock: None }, Cond::Etag(etag)).await?.is_some() {
                    self.store.delete(&row_path(tgen, key)).await?;
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
        }
    }

    pub async fn lock_row(&self, me: &str, tgen: &str, key: &Key, read: &RowRead) -> Result<LockOutcome> {
        match &read.foreign {
            Some(Foreign::Live(l)) => return Ok(LockOutcome::HeldBy(l.clone())),
            Some(_) => {
                self.resolve_foreign(tgen, key, read).await?;
                return Ok(LockOutcome::Changed);
            }
            None => {}
        }
        if let (Some(obj), Some(etag)) = (&read.obj, &read.etag) {
            if obj.lock.as_ref().map(|l| l.txn == me).unwrap_or(false) {
                return Ok(LockOutcome::Locked(etag.clone()));
            }
        }
        self.stats.locks.fetch_add(1, Ordering::Relaxed);
        let obj = RowObj {
            k: key.clone(),
            v: read.obj.as_ref().and_then(|o| o.v.clone()),
            lock: Some(Lock { txn: me.to_owned(), exp: now_ms() + self.lease_ms, proxy: self.proxy_id.clone() }),
        };
        let cond = match &read.etag {
            Some(e) => Cond::Etag(e.clone()),
            None => Cond::Absent,
        };
        Ok(match self.put_row(tgen, &obj, cond).await? {
            Some(etag) => LockOutcome::Locked(etag),
            None => LockOutcome::Changed,
        })
    }

    /// Wait until `lock` is no longer on the row. Returns false on timeout.
    pub async fn wait_unlocked(&self, tgen: &str, key: &Key, lock: &Lock) -> Result<bool> {
        self.stats.lock_waits.fetch_add(1, Ordering::Relaxed);
        let start = Instant::now();
        let mut delay = Duration::from_millis(10);
        loop {
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_millis(200));
            match self.store.get_versioned(&row_path(tgen, key)).await? {
                None => return Ok(true),
                Some((b, _)) => {
                    let obj: RowObj = serde_json::from_slice(&b)?;
                    if obj.lock.as_ref() != Some(lock) || lock.exp < now_ms() {
                        return Ok(true);
                    }
                }
            }
            if start.elapsed() > self.lock_wait {
                self.stats.lock_timeouts.fetch_add(1, Ordering::Relaxed);
                return Ok(false);
            }
        }
    }

    /// Claim a unique-index value for `key`. Detects duplicates across all proxies.
    pub async fn claim_unique(
        &self,
        me: &str,
        tgen: &str,
        spec: &IndexSpec,
        segs: &[String],
        key: &Key,
        memo: &Mutex<HashMap<String, Status>>,
    ) -> Result<ClaimOutcome> {
        let path = uniq_path(tgen, &spec.name, segs);
        let body = serde_json::to_vec(&UClaim { k: key.clone(), txn: me.to_owned() })?;
        if self.store.put_cond(&path, body.clone(), Cond::Absent).await?.is_some() {
            return Ok(ClaimOutcome::Claimed { path, created: true });
        }
        let Some((b, etag)) = self.store.get_versioned(&path).await? else { return Ok(ClaimOutcome::Retry) };
        let c: UClaim = serde_json::from_slice(&b)?;
        if c.k == *key {
            return Ok(ClaimOutcome::Claimed { path, created: false });
        }
        if c.txn == me {
            return Ok(ClaimOutcome::Duplicate);
        }
        let other = self.read_row(tgen, &c.k, me, memo).await?;
        if let Some(Foreign::Live(l)) = &other.foreign {
            return Ok(ClaimOutcome::HeldBy(tgen.to_owned(), c.k, l.clone()));
        }
        if other.value.as_ref().map(|v| segs_of(spec, v) == segs).unwrap_or(false) {
            return Ok(ClaimOutcome::Duplicate);
        }
        // Stale claim (row deleted or value changed): take it over.
        Ok(match self.store.put_cond(&path, body, Cond::Etag(etag)).await? {
            Some(_) => ClaimOutcome::Claimed { path, created: true },
            None => ClaimOutcome::Retry,
        })
    }

    // ---- commit / rollback ---------------------------------------------------

    pub async fn commit(&self, buf: &TxnBuf) -> Result<(), CommitErr> {
        if buf.writes.is_empty() {
            return Ok(());
        }
        let started = Instant::now();
        let writes: Vec<&BufWrite> = buf.writes.values().collect();

        // 1. New index entries go in before the rows change, so an index probe never
        //    misses a committed row. Entries for values that never commit are harmless:
        //    readers re-check the row itself.
        let mut adds = Vec::new();
        for w in &writes {
            if let Some(nv) = &w.new {
                for spec in &w.indexes {
                    let ns = segs_of(spec, nv);
                    if w.old.as_ref().map(|o| segs_of(spec, o)) != Some(ns.clone()) {
                        adds.push(idx_path(&w.tgen, &spec.name, &ns, &w.key));
                    }
                }
            }
        }
        stream::iter(adds)
            .map(|p| async move { self.store.put_etag(&p, vec![]).await })
            .buffer_unordered(PARALLEL)
            .try_collect::<Vec<_>>()
            .await?;

        // 2. Make the writes visible.
        if writes.len() == 1 {
            let w = writes[0];
            match &w.new {
                Some(v) => {
                    let cond = match &w.etag {
                        Some(e) => Cond::Etag(e.clone()),
                        None => Cond::Absent,
                    };
                    let obj = RowObj { k: w.key.clone(), v: Some(v.clone()), lock: None };
                    if self.put_row(&w.tgen, &obj, cond).await?.is_none() {
                        self.stats.conflicts.fetch_add(1, Ordering::Relaxed);
                        return Err(CommitErr::Conflict);
                    }
                }
                None => {
                    let etag = w.etag.clone().ok_or_else(|| anyhow!("delete of a row that does not exist"))?;
                    if !self.finish_row(&w.tgen, &w.key, None, etag).await? {
                        self.stats.conflicts.fetch_add(1, Ordering::Relaxed);
                        return Err(CommitErr::Conflict);
                    }
                }
            }
            self.stats.commits_single.fetch_add(1, Ordering::Relaxed);
        } else {
            let rec = TxnRecord {
                status: "committed".into(),
                ts: now_ms(),
                writes: writes.iter().map(|w| RecWrite { g: w.tgen.clone(), k: w.key.clone(), v: w.new.clone() }).collect(),
            };
            let body = serde_json::to_vec(&rec).map_err(|e| CommitErr::Other(e.into()))?;
            if self.store.put_cond(&txn_path(&buf.id), body, Cond::Absent).await?.is_none() {
                return Err(CommitErr::Aborted);
            }
            // Committed. Anything that fails from here on is cleanup that other proxies
            // finish (readers resolve the lock through the record), so it must not turn a
            // committed transaction into an error for the client.
            if let Err(e) = self.apply_multi(&buf.id, &writes).await {
                tracing::warn!(txn = %buf.id, "post-commit apply incomplete, left for roll-forward: {e:#}");
            }
            self.stats.commits_multi.fetch_add(1, Ordering::Relaxed);
        }
        if let Err(e) = self.cleanup_indexes(&writes).await {
            tracing::warn!(txn = %buf.id, "post-commit index cleanup incomplete (stale entries are harmless): {e:#}");
        }
        self.stats.commit_us_total.fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
        Ok(())
    }

    async fn apply_multi(&self, id: &str, writes: &[&BufWrite]) -> Result<()> {
        // If a write fails here, another proxy already rolled the row forward.
        let jobs: Vec<(String, Key, Option<ColMap>, String)> = writes
            .iter()
            .filter(|w| w.locked)
            .map(|w| (w.tgen.clone(), w.key.clone(), w.new.clone(), w.etag.clone().unwrap_or_default()))
            .collect();
        for chunk in jobs.chunks(PARALLEL) {
            let futs = chunk.iter().map(|(g, k, v, e)| self.finish_row(g, k, v.clone(), e.clone()));
            for r in futures::future::join_all(futs).await {
                r?;
            }
        }
        self.store.delete(&txn_path(id)).await
    }

    /// Remove index entries and unique claims for values the rows no longer have.
    async fn cleanup_indexes(&self, writes: &[&BufWrite]) -> Result<()> {
        let mut dels = Vec::new();
        let mut uniq = Vec::new();
        for w in writes {
            if let Some(ov) = &w.old {
                for spec in &w.indexes {
                    let os = segs_of(spec, ov);
                    if w.new.as_ref().map(|n| segs_of(spec, n)) != Some(os.clone()) {
                        dels.push(idx_path(&w.tgen, &spec.name, &os, &w.key));
                        if spec.unique {
                            uniq.push((uniq_path(&w.tgen, &spec.name, &os), w.key.clone()));
                        }
                    }
                }
            }
        }
        stream::iter(dels)
            .map(|p| async move { self.store.delete(&p).await })
            .buffer_unordered(PARALLEL)
            .try_collect::<Vec<_>>()
            .await?;
        for (p, k) in uniq {
            if let Some((b, _)) = self.store.get_versioned(&p).await? {
                if serde_json::from_slice::<UClaim>(&b).map(|c| c.k == k).unwrap_or(false) {
                    self.store.delete(&p).await?;
                }
            }
        }
        Ok(())
    }

    pub async fn rollback(&self, buf: &TxnBuf) -> Result<()> {
        if buf.writes.is_empty() && buf.claims.is_empty() {
            return Ok(());
        }
        self.stats.rollbacks.fetch_add(1, Ordering::Relaxed);
        let jobs: Vec<(String, Key, Option<ColMap>, String)> = buf
            .writes
            .values()
            .filter(|w| w.locked)
            .map(|w| (w.tgen.clone(), w.key.clone(), if w.created { None } else { w.old.clone() }, w.etag.clone().unwrap_or_default()))
            .collect();
        for chunk in jobs.chunks(PARALLEL) {
            let futs = chunk.iter().map(|(g, k, v, e)| self.finish_row(g, k, v.clone(), e.clone()));
            for r in futures::future::join_all(futs).await {
                r?;
            }
        }
        for p in &buf.claims {
            self.store.delete(p).await?;
        }
        Ok(())
    }

    // ---- maintenance used by DDL ---------------------------------------------

    /// Add entries for a new index over existing rows; returns Err on a unique violation.
    pub async fn backfill_index(&self, def: &TableDef, spec: &IndexSpec) -> Result<std::result::Result<(), String>> {
        let memo = Mutex::new(HashMap::new());
        let keys = self.list_row_keys(&def.tgen).await?;
        let rows = self.read_rows(&def.tgen, keys, "", &memo).await?;
        let mut seen: HashMap<Vec<String>, Key> = HashMap::new();
        for (k, r) in &rows {
            let Some(v) = &r.value else { continue };
            let segs = segs_of(spec, v);
            if spec.unique && !segs.iter().any(|s| s == "~") {
                if let Some(prev) = seen.insert(segs.clone(), k.clone()) {
                    if prev != *k {
                        return Ok(Err(format!("could not create unique index \"{}\": duplicate key", spec.name)));
                    }
                }
            }
        }
        let mut puts: Vec<(String, Vec<u8>)> = Vec::new();
        for (k, r) in &rows {
            let Some(v) = &r.value else { continue };
            let segs = segs_of(spec, v);
            puts.push((idx_path(&def.tgen, &spec.name, &segs, k), vec![]));
            if spec.unique && !segs.iter().any(|s| s == "~") {
                puts.push((uniq_path(&def.tgen, &spec.name, &segs), serde_json::to_vec(&UClaim { k: k.clone(), txn: String::new() })?));
            }
        }
        stream::iter(puts)
            .map(|(p, b)| async move { self.store.put_etag(&p, b).await })
            .buffer_unordered(PARALLEL)
            .try_collect::<Vec<_>>()
            .await?;
        Ok(Ok(()))
    }
}
