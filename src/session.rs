//! One client connection. Every statement reads its tables from S3 and writes back to S3;
//! the only state kept between statements is an open transaction's uncommitted writes,
//! whose row locks are recorded in S3.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use gluesql_core::data::{Key, Value};
use gluesql_core::prelude::{Glue, Payload};
use gluesql_core::translate::translate;
use pgwire::api::Type;
use sqlparser::ast::{
    Assignment, AssignmentTarget, Expr, Ident, ObjectName, Query, SelectItem, SetExpr, Statement, TableFactor, Value as SqlValue,
};

use crate::catalog::{self, pg_type, CatalogView, Rows, Wanted};
use crate::ddl;
use crate::planner::{self, Probe};
use crate::rowstore::{key_seg, segs_of, BufWrite, ClaimOutcome, CommitErr, LockOutcome, RowRead, RowStore, TableDef, TxnBuf};
use crate::sql::{self, object_last, Param};
use crate::storage::{StmtStore, StmtWrite};

#[derive(Debug, Clone)]
pub struct PgErr {
    pub code: &'static str,
    pub msg: String,
}

impl PgErr {
    pub fn new(code: &'static str, msg: impl Into<String>) -> Self {
        Self { code, msg: msg.into() }
    }
}

pub enum Output {
    Rows(Rows),
    /// Rows from INSERT/UPDATE/DELETE ... RETURNING, with the command tag.
    RowsTag(Rows, &'static str),
    Command { tag: String, rows: Option<usize> },
    Begin,
    End(&'static str),
    Empty,
}

fn cmd(tag: &str) -> Output {
    Output::Command { tag: tag.to_owned(), rows: None }
}

pub fn map_glue_err(e: gluesql_core::error::Error) -> PgErr {
    let msg = e.to_string();
    let l = msg.to_lowercase();
    let code = if l.contains("duplicate") {
        "23505"
    } else if l.contains("table not found") || l.contains("does not exist") {
        "42P01"
    } else if l.contains("column") && (l.contains("not found") || l.contains("not exist")) {
        "42703"
    } else if l.contains("already exist") {
        "42P07"
    } else if l.contains("null") && (l.contains("not null") || l.contains("nullable")) {
        "23502"
    } else if l.starts_with("parser") {
        "42601"
    } else if l.contains("unsupported") || l.contains("not supported") {
        "0A000"
    } else if l.contains("s3:") {
        "58030"
    } else {
        "XX000"
    };
    PgErr::new(code, msg)
}

pub fn storage_err(e: anyhow::Error) -> PgErr {
    PgErr::new("58030", format!("S3 storage error: {e:#}"))
}

fn serialization(msg: &str) -> PgErr {
    PgErr::new("40001", format!("could not serialize access due to concurrent update ({msg})"))
}

fn aborted() -> PgErr {
    PgErr::new("25P02", "current transaction is aborted, commands ignored until end of transaction block")
}

fn truncate(s: &str) -> String {
    let s: String = s.split_whitespace().collect::<Vec<_>>().join(" ");
    match s.char_indices().nth(300) {
        Some((i, _)) => format!("{}...", &s[..i]),
        None => s,
    }
}

const MAX_ATTEMPTS: u32 = 100;

pub struct Session {
    pub rs: Arc<RowStore>,
    pub db: String,
    pub user: String,
    tx: Option<TxnBuf>,
    failed: bool,
    savepoints: Vec<(String, TxnBuf)>,
    vars: BTreeMap<String, String>,
}

impl Drop for Session {
    fn drop(&mut self) {
        // Connection closed mid-transaction: release its row locks.
        if let Some(buf) = self.tx.take() {
            let rs = self.rs.clone();
            tokio::spawn(async move {
                let _ = rs.rollback(&buf).await;
            });
        }
    }
}

enum Step {
    Done(Output),
    Retry,
}

impl Session {
    pub fn new(rs: Arc<RowStore>, db: String, user: String) -> Self {
        Self { rs, db, user, tx: None, failed: false, savepoints: vec![], vars: BTreeMap::new() }
    }

    async fn catalog_view(&self, sql: &str) -> Result<CatalogView, PgErr> {
        let mut view = CatalogView::default();
        let names: Vec<String> = match catalog::wanted(sql) {
            Wanted::Exact(t) => vec![t],
            Wanted::Like(p) => self.rs.table_names().await.map_err(storage_err)?.into_iter().filter(|n| catalog::like_match(&p, n)).collect(),
            Wanted::All => self.rs.table_names().await.map_err(storage_err)?,
        };
        let defs = futures::future::try_join_all(names.iter().map(|n| self.rs.get_table(n))).await.map_err(storage_err)?;
        for (d, _) in defs.into_iter().flatten() {
            view.tables.insert(d.name.clone(), d);
        }
        if sql.contains("c.relkind = 'S'") || !sql.contains("c.relkind =") {
            view.seqs = self.rs.seq_names().await.map_err(storage_err)?;
        }
        Ok(view)
    }

    /// Run every statement in `sql`; stops at the first error (like Postgres).
    pub async fn run(&mut self, sql: &str, params: &[Param]) -> Vec<Result<Output, PgErr>> {
        if catalog::try_answer(sql, &CatalogView::default(), &self.db, &self.user).is_some() {
            let view = match self.catalog_view(sql).await {
                Ok(v) => v,
                Err(e) => return vec![Err(e)],
            };
            let ptext: Vec<Option<String>> = params.iter().map(|p| p.text()).collect();
            let res = catalog::try_answer_params(sql, &ptext, &view, &self.db, &self.user).unwrap();
            if let Err(m) = &res {
                tracing::warn!("{m}");
            }
            return vec![res.map(Output::Rows).map_err(|m| PgErr::new("0A000", m))];
        }
        if let Some(tag) = sql::session_noop(sql) {
            return vec![Ok(cmd(tag))];
        }
        let stmts = match sql::parse(sql) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(sql = %truncate(sql), "parse error: {e}");
                return vec![Err(PgErr::new("42601", format!("syntax error: {e}")))];
            }
        };
        if stmts.is_empty() {
            return vec![Ok(Output::Empty)];
        }
        let mut out = Vec::new();
        for mut st in stmts {
            if let Err(e) = sql::bind_params(&mut st, params) {
                out.push(Err(PgErr::new("08P01", e)));
                break;
            }
            let r = self.exec(st).await;
            if let Err(e) = &r {
                if !matches!(e.code, "40001" | "23505" | "25P02" | "40P01" | "55P03") {
                    tracing::warn!(code = e.code, sql = %truncate(sql), "{}", e.msg);
                }
            }
            let stop = r.is_err();
            out.push(r);
            if stop {
                break;
            }
        }
        out
    }

    async fn exec(&mut self, stmt: Statement) -> Result<Output, PgErr> {
        use Statement as S;
        match &stmt {
            S::StartTransaction { .. } => {
                if self.tx.is_none() {
                    self.tx = Some(TxnBuf::new());
                    self.failed = false;
                    self.savepoints.clear();
                }
                Ok(Output::Begin)
            }
            S::Commit { .. } => self.commit().await,
            S::Rollback { savepoint: None, .. } => {
                if let Some(buf) = self.tx.take() {
                    self.rs.rollback(&buf).await.map_err(storage_err)?;
                }
                self.failed = false;
                self.savepoints.clear();
                Ok(Output::End("ROLLBACK"))
            }
            S::Rollback { savepoint: Some(name), .. } => {
                let name = name.value.clone();
                let Some(p) = self.savepoints.iter().rposition(|(n, _)| *n == name) else {
                    return Err(PgErr::new("3B001", format!("savepoint \"{name}\" does not exist")));
                };
                self.savepoints.truncate(p + 1);
                let saved = self.savepoints[p].1.clone();
                let cur = self.tx.take().unwrap_or_default();
                self.tx = Some(restore_savepoint(saved, cur));
                self.failed = false;
                Ok(cmd("ROLLBACK"))
            }
            S::Savepoint { name } => match &self.tx {
                Some(tx) if !self.failed => {
                    self.savepoints.push((name.value.clone(), tx.clone()));
                    Ok(cmd("SAVEPOINT"))
                }
                Some(_) => Err(aborted()),
                None => Err(PgErr::new("25P01", "SAVEPOINT can only be used in transaction blocks")),
            },
            S::ReleaseSavepoint { name } => {
                if let Some(p) = self.savepoints.iter().rposition(|(n, _)| *n == name.value) {
                    self.savepoints.truncate(p);
                }
                Ok(cmd("RELEASE"))
            }
            S::SetVariable { variables, value, .. } => {
                let name = variables.to_string().to_lowercase();
                let v = value.iter().map(|e| e.to_string().trim_matches('\'').to_owned()).collect::<Vec<_>>().join(",");
                self.vars.insert(name, v);
                Ok(cmd("SET"))
            }
            S::SetTimeZone { .. } | S::SetTransaction { .. } | S::SetNames { .. } | S::SetNamesDefault {} => Ok(cmd("SET")),
            S::Discard { .. } => Ok(cmd("DISCARD ALL")),
            S::ShowVariable { variable } => {
                let name = variable.iter().map(|i| i.value.clone()).collect::<Vec<_>>().join(" ");
                if name == "pgs3_stats" {
                    return Ok(Output::Rows(crate::stats_rows(&self.rs)));
                }
                match self.vars.get(&name) {
                    Some(v) => Ok(Output::Rows(Rows { cols: vec![(name.clone(), Type::TEXT)], rows: vec![vec![Value::Str(v.clone())]] })),
                    None => Ok(Output::Rows(catalog::show(&name))),
                }
            }
            S::Comment { .. } => Ok(cmd("COMMENT")),
            S::Analyze { .. } => Ok(cmd("ANALYZE")),
            _ if self.failed => Err(aborted()),
            S::CreateIndex(ci) => ddl::create_index(&self.rs, ci).await,
            S::Drop { .. } => ddl::drop(&self.rs, &stmt).await,
            S::CreateSequence { name, sequence_options, if_not_exists, .. } => {
                ddl::create_sequence(&self.rs, name, sequence_options, *if_not_exists).await
            }
            S::AlterTable { name, operations, if_exists, .. } => {
                let t = object_last(name);
                for op in operations {
                    ddl::alter_table(&self.rs, &t, op, *if_exists).await?;
                }
                Ok(cmd("ALTER TABLE"))
            }
            S::Truncate { table_names, .. } => {
                let names: Vec<String> = table_names.iter().map(|t| object_last(&t.name)).collect();
                ddl::truncate(&self.rs, &names).await
            }
            S::CreateTable(_) => self.create_table(&stmt).await,
            _ => {
                if let Some(seq) = nextval_call(&stmt) {
                    let v = self.rs.nextval(&seq, 1).await.map_err(|e| PgErr::new("42P01", e.to_string()))?;
                    return Ok(Output::Rows(Rows { cols: vec![("nextval".into(), Type::INT8)], rows: vec![vec![Value::I64(v[0])]] }));
                }
                self.dml(stmt).await
            }
        }
    }

    async fn commit(&mut self) -> Result<Output, PgErr> {
        let Some(buf) = self.tx.take() else { return Ok(Output::End("COMMIT")) };
        self.savepoints.clear();
        if self.failed {
            self.failed = false;
            self.rs.rollback(&buf).await.map_err(storage_err)?;
            return Ok(Output::End("ROLLBACK"));
        }
        match self.rs.commit(&buf).await {
            Ok(()) => Ok(Output::End("COMMIT")),
            Err(e) => {
                let _ = self.rs.rollback(&buf).await;
                Err(match e {
                    CommitErr::Conflict => serialization("row changed during commit"),
                    CommitErr::Aborted => serialization("transaction lock lease expired"),
                    CommitErr::Other(e) => storage_err(e),
                })
            }
        }
    }

    async fn create_table(&mut self, stmt: &Statement) -> Result<Output, PgErr> {
        let Statement::CreateTable(ct) = stmt else { unreachable!() };
        let mut ct = ct.clone();
        let name = object_last(&ct.name);
        if self.rs.get_table(&name).await.map_err(storage_err)?.is_some() {
            if ct.if_not_exists {
                return Ok(cmd("CREATE TABLE"));
            }
            return Err(PgErr::new("42P07", format!("relation \"{name}\" already exists")));
        }
        let (meta, seqs) = sql::rewrite_create_table(&mut ct).map_err(|e| PgErr::new("0A000", e))?;
        let mut st = StmtStore::new(self.rs.clone(), TxnBuf::new(), HashMap::new(), HashMap::new());
        st.pending_meta = Some(meta);
        let (st, r) = run_glue(st, Statement::CreateTable(ct)).await;
        r?;
        for def in &st.created {
            ddl::after_create_table(&self.rs, def, &seqs).await?;
        }
        Ok(cmd("CREATE TABLE"))
    }

    /// SELECT/INSERT/UPDATE/DELETE, in the open transaction or as its own transaction.
    async fn dml(&mut self, stmt: Statement) -> Result<Output, PgErr> {
        let explicit = self.tx.is_some();
        let mut buf = self.tx.take().unwrap_or_else(TxnBuf::new);
        let r = self.dml_in(&mut buf, &stmt, explicit).await;
        if explicit {
            self.tx = Some(buf);
            if r.is_err() {
                self.failed = true;
            }
            return r;
        }
        match r {
            Ok(out) => Ok(out),
            Err(e) => {
                let _ = self.rs.rollback(&buf).await;
                Err(e)
            }
        }
    }

    async fn dml_in(&self, buf: &mut TxnBuf, stmt: &Statement, explicit: bool) -> Result<Output, PgErr> {
        // SELECT ... FOR UPDATE: lock the rows first (only meaningful inside a transaction).
        if let Statement::Query(q) = stmt {
            if !q.locks.is_empty() {
                let mut q2: Query = (**q).clone();
                q2.locks.clear();
                let plain = Statement::Query(Box::new(q2.clone()));
                if explicit {
                    if let Some(upd) = self.lock_statement(&q2).await? {
                        Box::pin(self.dml_in(buf, &upd, true)).await?;
                    }
                }
                return Box::pin(self.dml_in(buf, &plain, explicit)).await;
            }
        }
        let mut delay = 5u64;
        for _ in 0..MAX_ATTEMPTS {
            match self.attempt(buf, stmt, explicit).await? {
                Step::Retry => {
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                    delay = (delay * 2).min(100);
                    continue;
                }
                Step::Done(out) => {
                    if explicit || buf.writes.is_empty() {
                        return Ok(out);
                    }
                    match self.rs.commit(buf).await {
                        Ok(()) => {
                            *buf = TxnBuf::new();
                            return Ok(out);
                        }
                        // Single-row commit raced with another writer: re-run the statement
                        // on the current data (Postgres READ COMMITTED does the same).
                        Err(CommitErr::Conflict) => {
                            buf.writes.clear();
                            continue;
                        }
                        Err(CommitErr::Aborted) => return Err(serialization("transaction lock lease expired")),
                        Err(CommitErr::Other(e)) => return Err(storage_err(e)),
                    }
                }
            }
        }
        Err(serialization("too many retries"))
    }

    /// Run the statement once against S3 and lock what it wrote.
    async fn attempt(&self, buf: &mut TxnBuf, stmt: &Statement, explicit: bool) -> Result<Step, PgErr> {
        let tables = sql::referenced_tables(stmt);
        let defs = self.fetch_defs(&tables).await?;
        if let Some(t) = tables.iter().find(|t| !defs.contains_key(*t) && !sql::is_cte_name(stmt, t)) {
            return Err(PgErr::new("42P01", format!("relation \"{t}\" does not exist")));
        }
        let mut stmt = stmt.clone();
        prepare_statement(&mut stmt, &defs);
        if let Statement::Insert(ins) = &mut stmt {
            self.fill_serials(buf, &defs, ins).await?;
        }
        let returning = take_returning(&mut stmt);
        let count_over = match &stmt {
            Statement::Query(q) => count_over_position(q),
            _ => None,
        };
        let restrict = self.resolve_probes(&planner::plan(&stmt, &defs), &defs).await?;

        let (payload, mut st) = if let Some(pos) = count_over {
            let (out, st) = self.run_count_over(buf, &stmt, pos, defs.clone(), restrict).await?;
            (out, st)
        } else {
            let st = StmtStore::new(self.rs.clone(), std::mem::take(buf), defs.clone(), restrict);
            let (st, r) = run_glue(st, stmt.clone()).await;
            match r {
                Ok(p) => (Ok(p), st),
                Err(e) => {
                    *buf = st.buf;
                    return Err(e);
                }
            }
        };
        let out = match payload {
            Ok(p) => payload_to_output(p, &tables, &defs, Some(&stmt)),
            Err(o) => o,
        };
        let out = match &returning {
            Some((table, items, tag)) => {
                let def = defs.get(table).ok_or_else(|| PgErr::new("42P01", format!("relation \"{table}\" does not exist")))?;
                let rows: Vec<Vec<Value>> = st
                    .writes
                    .iter()
                    .filter(|w| &w.table == table)
                    .filter_map(|w| if *tag == "DELETE" { w.old.clone() } else { w.new.clone() })
                    .collect();
                Output::RowsTag(returning_rows(def, items, rows)?, tag)
            }
            None => out,
        };
        if st.writes.is_empty() {
            *buf = st.buf;
            return Ok(Step::Done(out));
        }
        let accepted = self.lock_phase(&mut st, explicit).await;
        *buf = std::mem::take(&mut st.buf);
        match accepted? {
            true => Ok(Step::Done(out)),
            false => Ok(Step::Retry),
        }
    }

    async fn run_count_over(
        &self,
        buf: &mut TxnBuf,
        stmt: &Statement,
        pos: usize,
        defs: HashMap<String, TableDef>,
        restrict: HashMap<String, Vec<Key>>,
    ) -> Result<(Result<Payload, Output>, StmtStore), PgErr> {
        // `count(*) over ()` (querydsl paging): total rows before LIMIT/OFFSET on every row.
        let Statement::Query(q) = stmt else { unreachable!() };
        let mut q2: Query = (**q).clone();
        let SetExpr::Select(sel) = &mut *q2.body else { unreachable!() };
        let label = match sel.projection.remove(pos) {
            SelectItem::ExprWithAlias { alias, .. } => alias.value,
            _ => "count".to_owned(),
        };
        let mut all = q2.clone();
        all.limit = None;
        all.offset = None;
        all.order_by = None;
        let st = StmtStore::new(self.rs.clone(), std::mem::take(buf), defs.clone(), restrict.clone());
        let (st, r) = run_glue(st, Statement::Query(Box::new(all))).await;
        let total = match r {
            Ok(Payload::Select { rows, .. }) => rows.len() as i64,
            Ok(_) => 0,
            Err(e) => {
                *buf = st.buf;
                return Err(e);
            }
        };
        let st = StmtStore::new(self.rs.clone(), st.buf, defs.clone(), restrict);
        let stq = Statement::Query(Box::new(q2));
        let (st, r) = run_glue(st, stq.clone()).await;
        let p = match r {
            Ok(p) => p,
            Err(e) => {
                *buf = st.buf;
                return Err(e);
            }
        };
        let tables = sql::referenced_tables(&stq);
        let out = match payload_to_output(p, &tables, &defs, Some(&stq)) {
            Output::Rows(mut r) => {
                r.cols.insert(pos, (label, Type::INT8));
                for row in r.rows.iter_mut() {
                    row.insert(pos, Value::I64(total));
                }
                Output::Rows(r)
            }
            o => o,
        };
        Ok((Err(out), st))
    }

    async fn fetch_defs(&self, tables: &[String]) -> Result<HashMap<String, TableDef>, PgErr> {
        let defs = futures::future::try_join_all(tables.iter().map(|t| self.rs.get_table(t))).await.map_err(storage_err)?;
        Ok(defs.into_iter().flatten().map(|(d, _)| (d.name.clone(), d)).collect())
    }

    async fn resolve_probes(
        &self,
        probes: &HashMap<String, Probe>,
        defs: &HashMap<String, TableDef>,
    ) -> Result<HashMap<String, Vec<Key>>, PgErr> {
        let mut out = HashMap::new();
        for (t, p) in probes {
            let Some(def) = defs.get(t) else { continue };
            let keys = match p {
                Probe::Keys(k) => k.clone(),
                Probe::Index { name, prefixes } => {
                    let lists = futures::future::try_join_all(prefixes.iter().map(|segs| self.rs.probe_index(&def.tgen, name, segs)))
                        .await
                        .map_err(storage_err)?;
                    let mut ks: Vec<Key> = lists.into_iter().flatten().collect();
                    ks.sort();
                    ks.dedup();
                    ks
                }
            };
            out.insert(t.clone(), keys);
        }
        Ok(out)
    }

    /// Lock every row the statement wrote (Postgres row locks). Returns false if the
    /// statement must run again because a row changed after it was read.
    async fn lock_phase(&self, st: &mut StmtStore, explicit: bool) -> Result<bool, PgErr> {
        // Last write per row wins; the first carries the pre-statement value.
        let mut order: Vec<(String, String)> = Vec::new();
        let mut last: HashMap<(String, String), StmtWrite> = HashMap::new();
        for w in st.writes.drain(..) {
            let tgen = st.defs[&w.table].tgen.clone();
            let k = (tgen, key_seg(&w.key));
            match last.get_mut(&k) {
                Some(prev) => prev.new = w.new,
                None => {
                    order.push(k.clone());
                    last.insert(k, w);
                }
            }
        }
        let fast = !explicit && st.buf.writes.is_empty() && order.len() == 1;
        let me = st.buf.id.clone();
        for k in &order {
            let w = &last[k];
            let def = st.defs[&w.table].clone();
            if st.buf.writes.get(k).map(|b| b.locked).unwrap_or(false) {
                continue;
            }
            let read = if w.fresh {
                RowRead::default()
            } else {
                let cached = st.reads.lock().unwrap().get(k).cloned();
                match cached {
                    Some(r) => r,
                    None => {
                        let memo = std::sync::Mutex::new(HashMap::new());
                        self.rs.read_row(&def.tgen, &w.key, &me, &memo).await.map_err(storage_err)?
                    }
                }
            };
            let committed = read.obj.as_ref().and_then(|o| o.v.clone());
            let created = committed.is_none();
            if fast && read.foreign.is_none() {
                // One row, no transaction around it: the final write itself is the
                // compare-and-swap; no lock needed.
                st.buf.writes.insert(
                    k.clone(),
                    BufWrite {
                        table: def.name.clone(),
                        tgen: def.tgen.clone(),
                        key: w.key.clone(),
                        new: None,
                        old: committed,
                        etag: read.etag.clone(),
                        locked: false,
                        created,
                        indexes: def.index_specs(),
                    },
                );
                continue;
            }
            match self.rs.lock_row(&me, &def.tgen, &w.key, &read).await.map_err(storage_err)? {
                LockOutcome::Locked(etag) => {
                    st.buf.writes.insert(
                        k.clone(),
                        BufWrite {
                            table: def.name.clone(),
                            tgen: def.tgen.clone(),
                            key: w.key.clone(),
                            new: committed.clone(),
                            old: committed,
                            etag: Some(etag),
                            locked: true,
                            created,
                            indexes: def.index_specs(),
                        },
                    );
                }
                LockOutcome::HeldBy(lock) => {
                    if !self.rs.wait_unlocked(&def.tgen, &w.key, &lock).await.map_err(storage_err)? {
                        return Err(PgErr::new("40P01", format!("deadlock or lock timeout on a row of \"{}\"", def.name)));
                    }
                    return Ok(false);
                }
                LockOutcome::Changed => return Ok(false),
            }
        }
        // Unique indexes: claim each new value in S3 so two proxies can't both insert it.
        for k in &order {
            let w = &last[k];
            let Some(new) = &w.new else { continue };
            let def = st.defs[&w.table].clone();
            let nm = def.encode(new);
            let om = w.old.as_ref().map(|o| def.encode(o));
            for spec in def.index_specs().iter().filter(|s| s.unique) {
                let segs = segs_of(spec, &nm);
                if segs.iter().any(|s| s == "~") || om.as_ref().map(|o| segs_of(spec, o) == segs).unwrap_or(false) {
                    continue;
                }
                let memo = std::sync::Mutex::new(HashMap::new());
                match self.rs.claim_unique(&me, &def.tgen, spec, &segs, &w.key, &memo).await.map_err(storage_err)? {
                    ClaimOutcome::Claimed { path, created } => {
                        if created {
                            st.buf.claims.push(path);
                        }
                    }
                    ClaimOutcome::Duplicate => {
                        return Err(PgErr::new("23505", format!("duplicate key value violates unique constraint \"{}\"", spec.name)))
                    }
                    ClaimOutcome::HeldBy(tgen, key, lock) => {
                        if !self.rs.wait_unlocked(&tgen, &key, &lock).await.map_err(storage_err)? {
                            return Err(PgErr::new("40P01", "deadlock or lock timeout on a unique index entry"));
                        }
                        return Ok(false);
                    }
                    ClaimOutcome::Retry => return Ok(false),
                }
            }
        }
        for k in &order {
            let w = &last[k];
            let def = &st.defs[&w.table];
            if let Some(b) = st.buf.writes.get_mut(k) {
                b.new = w.new.as_ref().map(|r| def.encode(r));
            }
        }
        Ok(true)
    }

    /// `SELECT ... FOR UPDATE` → an UPDATE that rewrites matching rows unchanged, so they
    /// are locked until the transaction ends.
    async fn lock_statement(&self, q: &Query) -> Result<Option<Statement>, PgErr> {
        let SetExpr::Select(sel) = &*q.body else { return Ok(None) };
        if sel.from.len() != 1 || !sel.from[0].joins.is_empty() {
            return Ok(None);
        }
        let TableFactor::Table { name, .. } = &sel.from[0].relation else { return Ok(None) };
        let t = object_last(name);
        let Some((def, _)) = self.rs.get_table(&t).await.map_err(storage_err)? else { return Ok(None) };
        let Some(col) = def.columns().iter().find(|d| !matches!(d.unique, Some(u) if u.is_primary)) else { return Ok(None) };
        let ident = Ident::with_quote('"', col.name.clone());
        let mut table = sel.from[0].clone();
        if let TableFactor::Table { alias, .. } = &mut table.relation {
            *alias = None;
        }
        let mut selection = sel.selection.clone();
        if let Some(e) = selection.as_mut() {
            let _ = sqlparser::ast::visit_expressions_mut(e, |e| {
                if let Expr::CompoundIdentifier(parts) = e {
                    if let Some(last) = parts.last().cloned() {
                        *e = Expr::Identifier(last);
                    }
                }
                std::ops::ControlFlow::<()>::Continue(())
            });
        }
        Ok(Some(Statement::Update {
            table,
            assignments: vec![Assignment {
                target: AssignmentTarget::ColumnName(ObjectName(vec![ident.clone()])),
                value: Expr::Identifier(ident),
            }],
            from: None,
            selection,
            returning: None,
        }))
    }

    async fn fill_serials(&self, buf: &mut TxnBuf, defs: &HashMap<String, TableDef>, ins: &mut sqlparser::ast::Insert) -> Result<(), PgErr> {
        let t = object_last(&ins.table_name);
        let Some(def) = defs.get(&t) else { return Ok(()) };
        let given: Vec<String> = ins.columns.iter().map(|c| c.value.clone()).collect();
        let missing: Vec<(String, String)> = def
            .columns()
            .iter()
            .filter(|d| !given.contains(&d.name))
            .filter_map(|d| def.meta.pg_cols.get(&d.name).and_then(|p| p.serial_seq.clone()).map(|s| (d.name.clone(), s)))
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        let Some(src) = ins.source.as_mut() else { return Ok(()) };
        if !matches!(&*src.body, SetExpr::Values(_)) {
            // INSERT ... SELECT: evaluate the SELECT, then insert its rows as VALUES.
            let q = Statement::Query(src.clone());
            let tables = sql::referenced_tables(&q);
            let qdefs = self.fetch_defs(&tables).await?;
            let st = StmtStore::new(self.rs.clone(), std::mem::take(buf), qdefs, HashMap::new());
            let (st, r) = run_glue(st, q).await;
            *buf = st.buf;
            let Payload::Select { rows, .. } = r? else { return Err(PgErr::new("0A000", "unsupported INSERT source")) };
            let rows = rows.iter().map(|r| r.iter().map(value_literal).collect()).collect();
            src.body = Box::new(SetExpr::Values(sqlparser::ast::Values { explicit_row: false, rows }));
            src.order_by = None;
            src.limit = None;
            src.offset = None;
        }
        let SetExpr::Values(values) = &mut *src.body else { unreachable!() };
        for (col, seq) in missing {
            let ids = self.rs.nextval(&seq, values.rows.len() as i64).await.map_err(|e| PgErr::new("42P01", e.to_string()))?;
            ins.columns.push(Ident::with_quote('"', col));
            for (row, id) in values.rows.iter_mut().zip(ids) {
                row.push(Expr::Value(SqlValue::Number(bigdecimal::BigDecimal::from(id), false)));
            }
        }
        Ok(())
    }

    /// Result columns for a statement without running it for real (used by Describe).
    pub async fn describe(&mut self, sql: &str, nparams: usize) -> Result<Option<Vec<(String, Type)>>, PgErr> {
        if catalog::try_answer(sql, &CatalogView::default(), &self.db, &self.user).is_some() {
            let view = self.catalog_view(sql).await?;
            return match catalog::try_answer(sql, &view, &self.db, &self.user).unwrap() {
                Ok(r) => Ok(Some(r.cols)),
                Err(m) => Err(PgErr::new("0A000", m)),
            };
        }
        let mut stmts = sql::parse(sql).map_err(|e| PgErr::new("42601", e))?;
        if stmts.len() != 1 {
            return Ok(None);
        }
        let mut st = stmts.remove(0);
        if nextval_call(&st).is_some() {
            return Ok(Some(vec![("nextval".into(), Type::INT8)]));
        }
        let returning = match &st {
            Statement::Insert(i) => i.returning.as_ref().map(|r| (object_last(&i.table_name), r.clone())),
            Statement::Update { returning: Some(r), table, .. } => match &table.relation {
                TableFactor::Table { name, .. } => Some((object_last(name), r.clone())),
                _ => None,
            },
            Statement::Delete(d) => d.returning.as_ref().map(|r| (sql::referenced_tables(&st).first().cloned().unwrap_or_default(), r.clone())),
            _ => None,
        };
        if let Some((table, items)) = returning {
            let defs = self.fetch_defs(&[table.clone()]).await?;
            let def = defs.get(&table).ok_or_else(|| PgErr::new("42P01", format!("relation \"{table}\" does not exist")))?;
            return Ok(Some(returning_columns(def, &items)?.into_iter().map(|(n, t, _)| (n, t)).collect()));
        }
        match &st {
            Statement::Query(_) => {}
            Statement::ShowVariable { variable } => {
                let name = variable.iter().map(|i| i.value.clone()).collect::<Vec<_>>().join(" ");
                if name == "pgs3_stats" {
                    return Ok(Some(vec![("name".into(), Type::TEXT), ("value".into(), Type::TEXT)]));
                }
                return Ok(Some(vec![(name, Type::TEXT)]));
            }
            _ => return Ok(None),
        }
        if let Statement::Query(q) = &mut st {
            q.locks.clear();
        }
        sql::bind_params(&mut st, &vec![Param::Null; nparams]).map_err(|e| PgErr::new("08P01", e))?;
        let mut scratch = self.tx.clone().unwrap_or_else(TxnBuf::new);
        match self.attempt(&mut scratch, &st, true).await? {
            Step::Done(Output::Rows(r)) | Step::Done(Output::RowsTag(r, _)) => Ok(Some(r.cols)),
            _ => Ok(None),
        }
    }
}

/// Rolling back to a savepoint keeps row locks taken since then (they are released at the
/// end of the transaction) but forgets the values written.
fn restore_savepoint(saved: TxnBuf, cur: TxnBuf) -> TxnBuf {
    let mut out = saved;
    for (k, w) in cur.writes {
        match out.writes.get_mut(&k) {
            Some(s) => {
                s.etag = w.etag;
                s.locked = w.locked;
            }
            None if w.locked => {
                out.writes.insert(k, BufWrite { new: w.old.clone(), ..w });
            }
            None => {}
        }
    }
    out.claims = cur.claims;
    out
}

/// Execute one statement with GlueSQL on a blocking thread (its storage API is synchronous).
async fn run_glue(st: StmtStore, stmt: Statement) -> (StmtStore, Result<Payload, PgErr>) {
    let res = tokio::task::spawn_blocking(move || {
        let r = translate(&stmt).map_err(map_glue_err);
        let mut glue = Glue::new(st);
        let r = r.and_then(|g| glue.execute_stmt(g.into()).map_err(map_glue_err));
        (glue.storage, r)
    })
    .await;
    match res {
        Ok(x) => x,
        Err(e) => panic!("statement thread failed: {e}"),
    }
}

/// `SELECT nextval('seq')` → Some("seq")
fn nextval_call(stmt: &Statement) -> Option<String> {
    let Statement::Query(q) = stmt else { return None };
    let SetExpr::Select(sel) = &*q.body else { return None };
    if sel.projection.len() != 1 || !sel.from.is_empty() {
        return None;
    }
    let item = sel.projection[0].to_string();
    let re = regex::Regex::new(r#"(?i)^nextval\('(?:"?public"?\.)?"?([^"']+)"?'(?:::regclass)?\)$"#).ok()?;
    re.captures(item.trim()).map(|c| c[1].to_owned())
}

/// Rewrites that need table definitions: explicit column lists for INSERT, timestamp
/// literals with offsets converted to UTC, casts to supported types.
fn prepare_statement(stmt: &mut Statement, defs: &HashMap<String, TableDef>) {
    if let Statement::Insert(ins) = stmt {
        if ins.columns.is_empty() {
            if let Some(def) = defs.get(&object_last(&ins.table_name)) {
                ins.columns = def.columns().iter().map(|d| Ident::with_quote('"', d.name.clone())).collect();
            }
        }
    }
    let tables: Vec<String> = defs.keys().cloned().collect();
    let is_ts = |c: &str| {
        tables.iter().any(|t| {
            defs.get(t)
                .and_then(|d| d.meta.pg_cols.get(c))
                .map(|p| p.type_name == "timestamptz" || p.type_name == "timestamp")
                .unwrap_or(false)
        })
    };
    sql::coerce_ts_literals(stmt, &is_ts);
    sql::rewrite_expr_types(stmt);
}

fn take_returning(stmt: &mut Statement) -> Option<(String, Vec<SelectItem>, &'static str)> {
    match stmt {
        Statement::Insert(ins) => ins.returning.take().map(|r| (object_last(&ins.table_name), r, "INSERT 0")),
        Statement::Update { returning, table, .. } => {
            let t = match &table.relation {
                TableFactor::Table { name, .. } => object_last(name),
                _ => return None,
            };
            returning.take().map(|r| (t, r, "UPDATE"))
        }
        Statement::Delete(d) => {
            let t = sql::referenced_tables(&Statement::Delete(d.clone())).first().cloned().unwrap_or_default();
            d.returning.take().map(|r| (t, r, "DELETE"))
        }
        _ => None,
    }
}

fn returning_rows(def: &TableDef, items: &[SelectItem], rows: Vec<Vec<Value>>) -> Result<Rows, PgErr> {
    let cols = returning_columns(def, items)?;
    let rows = rows.into_iter().map(|r| cols.iter().map(|(_, _, i)| r.get(*i).cloned().unwrap_or(Value::Null)).collect()).collect();
    Ok(Rows { cols: cols.into_iter().map(|(n, t, _)| (n, t)).collect(), rows })
}

fn returning_columns(def: &TableDef, items: &[SelectItem]) -> Result<Vec<(String, Type, usize)>, PgErr> {
    let cols = def.columns();
    let ty = |c: &str| def.meta.pg_cols.get(c).map(|p| pg_type(&p.type_name)).unwrap_or(Type::TEXT);
    let find = |c: &str| cols.iter().position(|d| d.name == c).ok_or_else(|| PgErr::new("42703", format!("column \"{c}\" does not exist")));
    let col_of = |e: &Expr| -> Result<String, PgErr> {
        match e {
            Expr::Identifier(i) => Ok(i.value.clone()),
            Expr::CompoundIdentifier(p) => Ok(p.last().map(|i| i.value.clone()).unwrap_or_default()),
            other => Err(PgErr::new("0A000", format!("RETURNING {other} is not supported by pgs3 (columns only)"))),
        }
    };
    let mut out = Vec::new();
    for item in items {
        match item {
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => {
                for (i, d) in cols.iter().enumerate() {
                    out.push((d.name.clone(), ty(&d.name), i));
                }
            }
            SelectItem::UnnamedExpr(e) => {
                let c = col_of(e)?;
                out.push((c.clone(), ty(&c), find(&c)?));
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let c = col_of(expr)?;
                out.push((alias.value.clone(), ty(&c), find(&c)?));
            }
        }
    }
    Ok(out)
}

/// Index of a `count(*) over ()` item in a simple SELECT's projection.
fn count_over_position(q: &Query) -> Option<usize> {
    use sqlparser::ast::WindowType;
    let SetExpr::Select(sel) = &*q.body else { return None };
    sel.projection.iter().position(|item| {
        let e = match item {
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => e,
            _ => return false,
        };
        let Expr::Function(f) = e else { return false };
        let empty_window = match &f.over {
            Some(WindowType::WindowSpec(w)) => w.partition_by.is_empty() && w.order_by.is_empty() && w.window_frame.is_none(),
            _ => false,
        };
        empty_window && f.name.to_string().eq_ignore_ascii_case("count")
    })
}

/// A GlueSQL value as a SQL literal expression (for INSERT ... SELECT rewriting).
fn value_literal(v: &Value) -> Expr {
    use sqlparser::ast::{DataType, TimezoneInfo};
    let num = |s: String| match s.parse::<bigdecimal::BigDecimal>() {
        Ok(d) => Expr::Value(SqlValue::Number(d, false)),
        Err(_) => Expr::Value(SqlValue::SingleQuotedString(s)),
    };
    match v {
        Value::Null => Expr::Value(SqlValue::Null),
        Value::Bool(b) => Expr::Value(SqlValue::Boolean(*b)),
        Value::Str(s) => Expr::Value(SqlValue::SingleQuotedString(s.clone())),
        Value::Timestamp(t) => Expr::TypedString {
            data_type: DataType::Timestamp(None, TimezoneInfo::None),
            value: t.format("%Y-%m-%d %H:%M:%S%.6f").to_string(),
        },
        Value::Date(d) => Expr::TypedString { data_type: DataType::Date, value: d.to_string() },
        Value::Bytea(b) => Expr::Value(SqlValue::HexStringLiteral(hex::encode(b))),
        Value::Decimal(d) => num(d.to_string()),
        Value::F32(f) => num(f.to_string()),
        Value::F64(f) => num(f.to_string()),
        other => num(crate::server::as_text(other)),
    }
}

// ---------------------------------------------------------------------------
// Result typing

/// Declared Postgres type of each output column, resolved through table aliases.
fn projection_types(stmt: &Statement, defs: &HashMap<String, TableDef>) -> Option<Vec<Option<String>>> {
    use sqlparser::ast::TableWithJoins;
    let Statement::Query(q) = stmt else { return None };
    let SetExpr::Select(sel) = &*q.body else { return None };
    let mut sources: Vec<(String, String)> = Vec::new();
    let mut add = |f: &TableFactor| {
        if let TableFactor::Table { name, alias, .. } = f {
            let t = object_last(name);
            let a = alias.as_ref().map(|a| a.name.value.clone()).unwrap_or_else(|| t.clone());
            sources.push((a, t));
        }
    };
    for TableWithJoins { relation, joins } in &sel.from {
        add(relation);
        for j in joins {
            add(&j.relation);
        }
    }
    let col_type = |table: &str, col: &str| -> Option<String> { defs.get(table)?.meta.pg_cols.get(col).map(|p| p.type_name.clone()) };
    let expr_type = |e: &Expr| -> Option<String> {
        match e {
            Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
                let q = &parts[parts.len() - 2].value;
                let c = &parts[parts.len() - 1].value;
                sources.iter().find(|(a, _)| a == q).and_then(|(_, t)| col_type(t, c))
            }
            Expr::Identifier(i) => sources.iter().find_map(|(_, t)| col_type(t, &i.value)),
            _ => None,
        }
    };
    let mut out = Vec::new();
    for item in &sel.projection {
        match item {
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => out.push(expr_type(e)),
            SelectItem::Wildcard(_) => {
                for (_, t) in &sources {
                    for d in defs.get(t)?.columns() {
                        out.push(col_type(t, &d.name));
                    }
                }
            }
            SelectItem::QualifiedWildcard(q, _) => {
                let qn = object_last(q);
                let (_, t) = sources.iter().find(|(a, _)| *a == qn)?;
                for d in defs.get(t)?.columns() {
                    out.push(col_type(t, &d.name));
                }
            }
        }
    }
    Some(out)
}

/// Output column names as Postgres derives them (GlueSQL keeps quotes on quoted names).
fn pg_labels(stmt: &Statement, defs: &HashMap<String, TableDef>) -> Option<Vec<String>> {
    let Statement::Query(q) = stmt else { return None };
    let SetExpr::Select(sel) = &*q.body else { return None };
    fn expr_label(e: &Expr) -> String {
        match e {
            Expr::Identifier(i) => i.value.clone(),
            Expr::CompoundIdentifier(p) => p.last().map(|i| i.value.clone()).unwrap_or_default(),
            Expr::Function(f) => f.name.0.last().map(|i| i.value.to_lowercase()).unwrap_or_default(),
            Expr::Cast { expr, .. } | Expr::Nested(expr) => expr_label(expr),
            Expr::Value(SqlValue::Boolean(_)) => "bool".into(),
            _ => "?column?".into(),
        }
    }
    let mut out = Vec::new();
    for item in &sel.projection {
        match item {
            SelectItem::UnnamedExpr(e) => out.push(expr_label(e)),
            SelectItem::ExprWithAlias { alias, .. } => out.push(alias.value.clone()),
            SelectItem::Wildcard(_) => {
                for twj in &sel.from {
                    let mut rels = vec![&twj.relation];
                    rels.extend(twj.joins.iter().map(|j| &j.relation));
                    for r in rels {
                        let TableFactor::Table { name, .. } = r else { return None };
                        out.extend(defs.get(&object_last(name))?.columns().iter().map(|d| d.name.clone()));
                    }
                }
            }
            SelectItem::QualifiedWildcard(..) => return None,
        }
    }
    Some(out)
}

fn payload_to_output(p: Payload, tables: &[String], defs: &HashMap<String, TableDef>, stmt: Option<&Statement>) -> Output {
    match p {
        Payload::Select { labels, rows } => {
            let labels = match stmt.and_then(|s| pg_labels(s, defs)) {
                Some(l) if l.len() == labels.len() => l,
                _ => labels,
            };
            let proj = stmt.and_then(|s| projection_types(s, defs)).filter(|v| v.len() == labels.len());
            let cols = labels
                .iter()
                .enumerate()
                .map(|(i, l)| {
                    let declared: Option<String> = match &proj {
                        Some(p) => p[i].clone(),
                        None => tables.iter().find_map(|t| defs.get(t).and_then(|d| d.meta.pg_cols.get(l)).map(|p| p.type_name.clone())),
                    };
                    let ty = match declared {
                        Some(n) => pg_type(&n),
                        None => rows.iter().map(|r| &r[i]).find(|v| !matches!(v, Value::Null)).map(value_type).unwrap_or(Type::TEXT),
                    };
                    (l.clone(), ty)
                })
                .collect();
            Output::Rows(Rows { cols, rows })
        }
        Payload::Insert(n) => Output::Command { tag: "INSERT".into(), rows: Some(n) },
        Payload::Update(n) => Output::Command { tag: "UPDATE".into(), rows: Some(n) },
        Payload::Delete(n) => Output::Command { tag: "DELETE".into(), rows: Some(n) },
        Payload::Create => cmd("CREATE TABLE"),
        Payload::DropTable(_) => cmd("DROP TABLE"),
        Payload::AlterTable => cmd("ALTER TABLE"),
        _ => cmd("OK"),
    }
}

pub fn value_type(v: &Value) -> Type {
    match v {
        Value::Bool(_) => Type::BOOL,
        Value::I8(_) | Value::I16(_) | Value::U8(_) => Type::INT2,
        Value::I32(_) | Value::U16(_) => Type::INT4,
        Value::I64(_) | Value::U32(_) => Type::INT8,
        Value::I128(_) | Value::U64(_) | Value::U128(_) | Value::Decimal(_) => Type::NUMERIC,
        Value::F32(_) => Type::FLOAT4,
        Value::F64(_) => Type::FLOAT8,
        Value::Bytea(_) => Type::BYTEA,
        Value::Date(_) => Type::DATE,
        Value::Time(_) => Type::TIME,
        Value::Timestamp(_) => Type::TIMESTAMP,
        _ => Type::TEXT,
    }
}
