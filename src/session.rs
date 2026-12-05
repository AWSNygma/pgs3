//! One client connection's SQL execution: transactions, DDL bookkeeping, GlueSQL calls.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use gluesql_core::data::{Key, Value};
use gluesql_core::prelude::{Glue, Payload};
use gluesql_core::translate::{translate, translate_data_type, translate_expr};
use pgwire::api::Type;
use sqlparser::ast::{
    AlterColumnOperation, AlterTableOperation, Assignment, AssignmentTarget, ColumnOption, CreateIndex, Expr,
    Ident, ObjectName, ObjectType, Query, SequenceOptions, SetExpr, Statement, TableConstraint, TableFactor,
    Value as SqlValue,
};

use crate::catalog::{self, pg_type, Rows};
use crate::engine::{check_unique, check_unique_applied, write_keys, CommitError, DbState, Engine, IndexDef, LockWait, Op};
use crate::sql::{self, object_last, Param};
use crate::storage::TxStore;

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
    /// Rows from a DML statement with RETURNING; the tag is "INSERT 0", "UPDATE", "DELETE".
    RowsTag(Rows, &'static str),
    Command { tag: String, rows: Option<usize> },
    Begin,
    End(&'static str),
    Empty,
}

fn cmd(tag: &str) -> Output {
    Output::Command { tag: tag.to_owned(), rows: None }
}

fn map_glue_err(e: gluesql_core::error::Error) -> PgErr {
    let msg = e.to_string();
    let l = msg.to_lowercase();
    let code = if l.contains("duplicate") {
        "23505"
    } else if l.contains("table not found") || l.contains("does not exist") || l.contains("table does not exist") {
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
    } else {
        "XX000"
    };
    PgErr::new(code, msg)
}

fn storage_err(e: anyhow::Error) -> PgErr {
    PgErr::new("58030", format!("S3 storage error: {e:#}"))
}

fn commit_err(e: CommitError) -> PgErr {
    match e {
        CommitError::Serialization(m) => PgErr::new("40001", format!("could not serialize access due to concurrent update ({m})")),
        CommitError::Unique(m) => PgErr::new("23505", m),
        CommitError::Other(e) => storage_err(e),
    }
}

pub struct Session {
    pub engine: Arc<Engine>,
    pub db: String,
    pub user: String,
    tx: Option<TxStore>,
    failed: bool,
    savepoints: Vec<(String, TxStore)>,
    vars: BTreeMap<String, String>,
    pub stats_retries: u64,
    /// READ COMMITTED (Postgres default): each statement in a transaction sees the latest
    /// commits, rebased under our uncommitted writes. Otherwise snapshot at BEGIN.
    read_committed: bool,
    /// Lock-table id of the open transaction (or of the current autocommit statement).
    txn_id: u64,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.engine.locks.release(self.txn_id);
    }
}

const LOCK_TIMEOUT: Duration = Duration::from_secs(60);

const AUTOCOMMIT_RETRIES: u32 = 50;

impl Session {
    pub fn new(engine: Arc<Engine>, db: String, user: String) -> Self {
        let read_committed = std::env::var("PGS3_ISOLATION").map(|v| v != "repeatable_read").unwrap_or(true);
        Self { engine, db, user, tx: None, failed: false, savepoints: vec![], vars: BTreeMap::new(), stats_retries: 0, read_committed, txn_id: 0 }
    }

    /// The state a read in this session should see.
    async fn view(&self) -> Result<Arc<DbState>, PgErr> {
        if let Some(tx) = &self.tx {
            return Ok(Arc::new(tx.work.clone()));
        }
        self.engine.ensure_fresh().await.map_err(storage_err)?;
        Ok(self.engine.snapshot())
    }

    /// Run every statement in `sql`; stops at the first error (like Postgres).
    pub async fn run(&mut self, sql: &str, params: &[Param]) -> Vec<Result<Output, PgErr>> {
        if catalog::try_answer(sql, &DbState::default(), &self.db, &self.user).is_some() {
            let view = match self.view().await {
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
            let l = sql.to_ascii_lowercase();
            if l.contains("isolation level") {
                self.read_committed = l.contains("read committed") || l.contains("read uncommitted");
            }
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
            tracing::debug!(sql = %truncate(sql), "exec");
            let r = self.exec(st).await;
            if let Err(e) = &r {
                if e.code != "40001" && e.code != "23505" && e.code != "25P02" {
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
            S::StartTransaction { .. } => self.begin().await,
            S::Commit { .. } => self.commit().await,
            S::Rollback { savepoint: None, .. } => {
                self.engine.locks.release(self.txn_id);
                self.tx = None;
                self.failed = false;
                self.savepoints.clear();
                Ok(Output::End("ROLLBACK"))
            }
            S::Rollback { savepoint: Some(name), .. } => {
                let name = name.value.clone();
                let pos = self.savepoints.iter().rposition(|(n, _)| *n == name);
                match pos {
                    Some(p) => {
                        self.savepoints.truncate(p + 1);
                        self.tx = Some(self.savepoints[p].1.clone());
                        self.failed = false;
                        Ok(cmd("ROLLBACK"))
                    }
                    None => Err(PgErr::new("3B001", format!("savepoint \"{name}\" does not exist"))),
                }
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
                    return Ok(Output::Rows(crate::stats_rows(&self.engine)));
                }
                match self.vars.get(&name) {
                    Some(v) => Ok(Output::Rows(Rows { cols: vec![(name.clone(), Type::TEXT)], rows: vec![vec![Value::Str(v.clone())]] })),
                    None => Ok(Output::Rows(catalog::show(&name))),
                }
            }
            S::Comment { .. } => Ok(cmd("COMMENT")),
            S::Analyze { .. } => Ok(cmd("ANALYZE")),
            _ => {
                if let Some(seq) = nextval_call(&stmt) {
                    if self.failed {
                        return Err(aborted());
                    }
                    let v = self.engine.nextval(&seq, 1).await.map_err(|e| PgErr::new("42P01", e.to_string()))?;
                    return Ok(Output::Rows(Rows { cols: vec![("nextval".into(), Type::INT8)], rows: vec![vec![Value::I64(v[0])]] }));
                }
                self.in_tx(stmt).await
            }
        }
    }

    /// Move the open transaction onto the newest committed state, keeping its own writes.
    /// If someone else committed a write to a row we already wrote, Postgres would have
    /// blocked us earlier; we can't block across proxies, so report 40001 now.
    async fn rebase_to_head(&mut self) -> Result<(), PgErr> {
        self.engine.ensure_fresh().await.map_err(storage_err)?;
        let head = self.engine.snapshot();
        let tx = self.tx.as_mut().unwrap();
        if head.version <= tx.base_version {
            return Ok(());
        }
        if let Some(reason) = self.engine.conflict_since(tx.base_version, head.version, &tx.ops).await.map_err(storage_err)? {
            self.failed = true;
            return Err(commit_err(CommitError::Serialization(reason)));
        }
        let mut work = (*head).clone();
        for op in &tx.ops {
            work.apply(op);
        }
        tx.work = work;
        tx.base_version = head.version;
        Ok(())
    }

    async fn begin(&mut self) -> Result<Output, PgErr> {
        if self.tx.is_some() {
            return Ok(Output::Begin); // Postgres warns and continues.
        }
        if !self.read_committed {
            self.engine.ensure_fresh().await.map_err(storage_err)?;
        }
        self.tx = Some(TxStore::new(self.engine.snapshot()));
        self.txn_id = self.engine.new_txn_id();
        self.failed = false;
        self.savepoints.clear();
        Ok(Output::Begin)
    }

    async fn commit(&mut self) -> Result<Output, PgErr> {
        let Some(tx) = self.tx.take() else { return Ok(Output::End("COMMIT")) };
        self.savepoints.clear();
        if self.failed {
            self.failed = false;
            self.engine.locks.release(self.txn_id);
            return Ok(Output::End("ROLLBACK"));
        }
        let r = self.engine.commit(tx.base_version, tx.ops).await;
        self.engine.locks.release(self.txn_id);
        r.map_err(commit_err)?;
        Ok(Output::End("COMMIT"))
    }

    async fn in_tx(&mut self, stmt: Statement) -> Result<Output, PgErr> {
        if self.tx.is_some() && self.failed {
            return Err(aborted());
        }
        if self.tx.is_some() {
            loop {
                if self.read_committed {
                    self.rebase_to_head().await?;
                }
                let tx = self.tx.as_mut().unwrap();
                let saved = tx.clone();
                let before = tx.ops.len();
                let r = exec_data(&self.engine, tx, &stmt, true).await;
                if r.is_err() {
                    *tx = saved;
                    self.failed = true;
                    return r;
                }
                let keys = write_keys(&tx.ops[before..]);
                match self.engine.locks.try_acquire(self.txn_id, &keys) {
                    Ok(()) => return r,
                    Err(holder) => {
                        // Another transaction on this proxy holds a row we touched: undo,
                        // wait for it to finish, then re-run on the newer data.
                        *tx = saved;
                        match self.engine.locks.wait_for(self.txn_id, holder, LOCK_TIMEOUT).await {
                            LockWait::Acquired => continue,
                            LockWait::Deadlock => {
                                self.failed = true;
                                return Err(PgErr::new("40P01", "deadlock detected"));
                            }
                            LockWait::Timeout => {
                                self.failed = true;
                                return Err(PgErr::new("55P03", "lock timeout waiting for row lock"));
                            }
                        }
                    }
                }
            }
        }
        // Autocommit: each statement is its own transaction. On a write-write conflict
        // we re-run the statement on fresh data, which is what Postgres READ COMMITTED
        // does for a single UPDATE that waited on a row lock.
        let mut attempt = 0;
        loop {
            attempt += 1;
            self.engine.ensure_fresh().await.map_err(storage_err)?;
            let mut tx = TxStore::new(self.engine.snapshot());
            let out = exec_data(&self.engine, &mut tx, &stmt, false).await?;
            if tx.ops.is_empty() {
                return Ok(out);
            }
            let id = self.engine.new_txn_id();
            if let Err(holder) = self.engine.locks.try_acquire(id, &write_keys(&tx.ops)) {
                self.engine.locks.release(id);
                match self.engine.locks.wait_for(id, holder, LOCK_TIMEOUT).await {
                    LockWait::Acquired => continue,
                    _ => return Err(PgErr::new("55P03", "lock timeout waiting for row lock")),
                }
            }
            let r = self.engine.commit(tx.base_version, tx.ops).await;
            self.engine.locks.release(id);
            match r {
                Ok(_) => return Ok(out),
                Err(CommitError::Serialization(_)) if attempt < AUTOCOMMIT_RETRIES => {
                    self.stats_retries += 1;
                    tokio::time::sleep(Duration::from_millis((attempt as u64).min(20))).await;
                }
                Err(e) => return Err(commit_err(e)),
            }
        }
    }

    /// Result columns for a statement without running it for real (used by Describe).
    pub async fn describe(&mut self, sql: &str, nparams: usize) -> Result<Option<Vec<(String, Type)>>, PgErr> {
        if catalog::try_answer(sql, &DbState::default(), &self.db, &self.user).is_some() {
            let view = self.view().await?;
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
            let view = self.view().await?;
            let tx = TxStore::new(view);
            let cols = returning_columns(&tx, &table, &items)?;
            return Ok(Some(cols.into_iter().map(|(n, t, _)| (n, t)).collect()));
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
        sql::bind_params(&mut st, &vec![Param::Null; nparams]).map_err(|e| PgErr::new("08P01", e))?;
        let view = self.view().await?;
        let mut tx = TxStore::new(view);
        match exec_data(&self.engine, &mut tx, &st, false).await {
            Ok(Output::Rows(r)) | Ok(Output::RowsTag(r, _)) => Ok(Some(r.cols)),
            Ok(_) => Ok(None),
            Err(e) => Err(e),
        }
    }
}

fn aborted() -> PgErr {
    PgErr::new("25P02", "current transaction is aborted, commands ignored until end of transaction block")
}

fn truncate(s: &str) -> String {
    let s: String = s.split_whitespace().collect::<Vec<_>>().join(" ");
    if s.len() > 300 {
        format!("{}...", &s[..s.char_indices().nth(300).map(|(i, _)| i).unwrap_or(s.len())])
    } else {
        s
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

// ---------------------------------------------------------------------------

fn glue(tx: &mut TxStore, stmt: &Statement) -> Result<Payload, PgErr> {
    let g = translate(stmt).map_err(map_glue_err)?;
    let mut glue = Glue::new(std::mem::replace(tx, TxStore::empty()));
    let r = glue.execute_stmt(g.into());
    *tx = glue.storage;
    r.map_err(map_glue_err)
}

/// Declared Postgres type of each output column, resolved through table aliases.
fn projection_types(stmt: &Statement, tx: &TxStore) -> Option<Vec<Option<String>>> {
    use sqlparser::ast::{SelectItem, TableWithJoins};
    let Statement::Query(q) = stmt else { return None };
    let SetExpr::Select(sel) = &*q.body else { return None };
    let mut sources: Vec<(String, String)> = Vec::new(); // (alias or name, table)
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
    let col_type = |table: &str, col: &str| -> Option<String> {
        tx.table(table).and_then(|t| t.meta.pg_cols.get(col)).map(|p| p.type_name.clone())
    };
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
                    let ts = tx.table(t)?;
                    for d in ts.schema.column_defs.as_ref()? {
                        out.push(col_type(t, &d.name));
                    }
                }
            }
            SelectItem::QualifiedWildcard(q, _) => {
                let qn = object_last(q);
                let (_, t) = sources.iter().find(|(a, _)| *a == qn)?;
                let ts = tx.table(t)?;
                for d in ts.schema.column_defs.as_ref()? {
                    out.push(col_type(t, &d.name));
                }
            }
        }
    }
    Some(out)
}

/// Output column names as Postgres derives them: alias, else the column name, else the
/// function name (count, max, ...), else "?column?". GlueSQL's own labels keep quotes
/// for quoted identifiers ("ID" instead of ID), which breaks lookups by name in JDBC.
fn pg_labels(stmt: &Statement, tx: &TxStore) -> Option<Vec<String>> {
    use sqlparser::ast::SelectItem;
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
                        out.extend(tx.table(&object_last(name))?.schema.column_defs.as_ref()?.iter().map(|d| d.name.clone()));
                    }
                }
            }
            SelectItem::QualifiedWildcard(..) => return None,
        }
    }
    Some(out)
}

fn payload_to_output(p: Payload, tables: &[String], tx: &TxStore, stmt: Option<&Statement>) -> Output {
    match p {
        Payload::Select { labels, rows } => {
            let labels = match stmt.and_then(|s| pg_labels(s, tx)) {
                Some(l) if l.len() == labels.len() => l,
                _ => labels,
            };
            let proj = stmt.and_then(|s| projection_types(s, tx)).filter(|v| v.len() == labels.len());
            let cols = labels
                .iter()
                .enumerate()
                .map(|(i, l)| {
                    let declared = match &proj {
                        Some(p) => p[i].as_ref().map(|n| crate::engine::PgCol { type_name: n.clone(), ..Default::default() }),
                        None => tables.iter().find_map(|t| tx.table(t).and_then(|t| t.meta.pg_cols.get(l))).cloned(),
                    };
                    let declared = declared.as_ref();
                    let ty = match declared {
                        Some(pc) => pg_type(&pc.type_name),
                        None => rows
                            .iter()
                            .map(|r| &r[i])
                            .find(|v| !matches!(v, Value::Null))
                            .map(value_type)
                            .unwrap_or(Type::TEXT),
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
        Payload::CreateIndex => cmd("CREATE INDEX"),
        Payload::DropIndex => cmd("DROP INDEX"),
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

/// Execute a statement that reads or writes data inside `tx`.
async fn exec_data(engine: &Engine, tx: &mut TxStore, stmt: &Statement, explicit: bool) -> Result<Output, PgErr> {
    use Statement as S;
    let tables = sql::referenced_tables(stmt);
    if matches!(stmt, S::Query(_) | S::Insert(_) | S::Update { .. } | S::Delete(_)) {
        if let Some(t) = tables.iter().find(|t| tx.table(t).is_none() && !sql::is_cte_name(stmt, t)) {
            return Err(PgErr::new("42P01", format!("relation \"{t}\" does not exist")));
        }
    }
    let mut owned;
    let stmt = if matches!(stmt, S::Query(_) | S::Insert(_) | S::Update { .. } | S::Delete(_)) {
        owned = stmt.clone();
        if let S::Insert(ins) = &mut owned {
            if ins.columns.is_empty() {
                let t = object_last(&ins.table_name);
                if let Some(defs) = tx.table(&t).and_then(|t| t.schema.column_defs.clone()) {
                    ins.columns = defs.iter().map(|d| Ident::with_quote('"', d.name.clone())).collect();
                }
            }
        }
        let is_ts = |c: &str| {
            tables.iter().any(|t| {
                tx.table(t)
                    .and_then(|t| t.meta.pg_cols.get(c))
                    .map(|p| p.type_name == "timestamptz" || p.type_name == "timestamp")
                    .unwrap_or(false)
            })
        };
        sql::coerce_ts_literals(&mut owned, &is_ts);
        &owned
    } else {
        stmt
    };
    match stmt {
        S::CreateTable(ct) => {
            let mut ct = ct.clone();
            let name = object_last(&ct.name);
            if tx.table(&name).is_some() {
                if ct.if_not_exists {
                    return Ok(cmd("CREATE TABLE"));
                }
                return Err(PgErr::new("42P07", format!("relation \"{name}\" already exists")));
            }
            let (meta, seqs) = sql::rewrite_create_table(&mut ct).map_err(|e| PgErr::new("0A000", e))?;
            for s in seqs {
                if !tx.work.seqs.contains_key(&s) {
                    tx.record(Op::SeqSet { name: s, value: 0 });
                }
            }
            tx.pending_meta = Some(meta);
            let r = glue(tx, &S::CreateTable(ct));
            tx.pending_meta = None;
            r.map(|_| cmd("CREATE TABLE"))
        }
        S::CreateIndex(ci) => create_index(tx, ci),
        S::Drop { object_type: ObjectType::Index, names, if_exists, .. } => {
            for n in names {
                let iname = object_last(n);
                let owner = tx.work.tables.iter().find(|(_, t)| t.meta.indexes.iter().any(|i| i.name == iname)).map(|(k, _)| k.clone());
                match owner {
                    Some(t) => {
                        let mut meta = tx.table(&t).unwrap().meta.clone();
                        meta.indexes.retain(|i| i.name != iname);
                        tx.put_meta(&t, meta).map_err(map_glue_err)?;
                    }
                    None if *if_exists => {}
                    None => return Err(PgErr::new("42704", format!("index \"{iname}\" does not exist"))),
                }
            }
            Ok(cmd("DROP INDEX"))
        }
        S::Drop { object_type: ObjectType::Sequence, names, if_exists, .. } => {
            for n in names {
                let s = object_last(n);
                if tx.work.seqs.contains_key(&s) {
                    tx.record(Op::SeqDrop { name: s.clone() });
                    engine.forget_seq(&s);
                } else if !*if_exists {
                    return Err(PgErr::new("42P01", format!("sequence \"{s}\" does not exist")));
                }
            }
            Ok(cmd("DROP SEQUENCE"))
        }
        S::Drop { object_type: ObjectType::Table, names, if_exists, .. } => {
            for n in names {
                let t = object_last(n);
                if tx.table(&t).is_none() {
                    if *if_exists {
                        continue;
                    }
                    return Err(PgErr::new("42P01", format!("table \"{t}\" does not exist")));
                }
                let seqs: Vec<String> = tx.table(&t).unwrap().meta.pg_cols.values().filter_map(|c| c.serial_seq.clone()).collect();
                tx.record(Op::DropTable { name: t });
                for s in seqs {
                    tx.record(Op::SeqDrop { name: s });
                }
            }
            Ok(cmd("DROP TABLE"))
        }
        S::CreateSequence { name, sequence_options, if_not_exists, .. } => {
            let s = object_last(name);
            if tx.work.seqs.contains_key(&s) {
                if *if_not_exists {
                    return Ok(cmd("CREATE SEQUENCE"));
                }
                return Err(PgErr::new("42P07", format!("relation \"{s}\" already exists")));
            }
            let start = sequence_options
                .iter()
                .find_map(|o| match o {
                    SequenceOptions::StartWith(Expr::Value(SqlValue::Number(n, _)), _) => n.to_string().parse::<i64>().ok(),
                    _ => None,
                })
                .unwrap_or(1);
            tx.record(Op::SeqSet { name: s, value: start - 1 });
            Ok(cmd("CREATE SEQUENCE"))
        }
        S::AlterTable { name, operations, if_exists, .. } => {
            let t = object_last(name);
            if tx.table(&t).is_none() {
                if *if_exists {
                    return Ok(cmd("ALTER TABLE"));
                }
                return Err(PgErr::new("42P01", format!("relation \"{t}\" does not exist")));
            }
            for op in operations {
                alter_table(tx, &t, op)?;
            }
            Ok(cmd("ALTER TABLE"))
        }
        S::Truncate { table_names, .. } => {
            for tn in table_names {
                let t = object_last(&tn.name);
                let keys: Vec<Key> = tx.table(&t).ok_or_else(|| PgErr::new("42P01", format!("relation \"{t}\" does not exist")))?.rows.keys().cloned().collect();
                for k in keys {
                    tx.record(Op::Del { table: t.clone(), key: k });
                }
            }
            Ok(cmd("TRUNCATE TABLE"))
        }
        S::Insert(ins) => {
            let mut ins = ins.clone();
            let returning = ins.returning.take();
            fill_serials(engine, tx, &mut ins).await?;
            let table = object_last(&ins.table_name);
            let before = tx.ops.len();
            let p = glue(tx, &S::Insert(ins))?;
            check_unique_applied(&tx.work, &tx.ops[before..]).map_err(|m| PgErr::new("23505", m))?;
            match returning {
                Some(items) => {
                    let rows = written_rows(tx, before, &table);
                    Ok(Output::RowsTag(returning_rows(tx, &table, &items, rows)?, "INSERT 0"))
                }
                None => Ok(payload_to_output(p, &tables, tx, None)),
            }
        }
        S::Update { returning: Some(items), .. } | S::Delete(sqlparser::ast::Delete { returning: Some(items), .. }) => {
            let items = items.clone();
            let mut st = stmt.clone();
            let (table, tag) = match &mut st {
                S::Update { returning, table, .. } => {
                    *returning = None;
                    let TableFactor::Table { name, .. } = &table.relation else {
                        return Err(PgErr::new("0A000", "UPDATE ... RETURNING needs a plain table"));
                    };
                    (object_last(name), "UPDATE")
                }
                S::Delete(d) => {
                    d.returning = None;
                    (tables.first().cloned().unwrap_or_default(), "DELETE")
                }
                _ => unreachable!(),
            };
            let old = tx.table(&table).map(|t| t.rows.clone());
            let before = tx.ops.len();
            glue(tx, &st)?;
            if tag == "UPDATE" {
                check_unique_applied(&tx.work, &tx.ops[before..]).map_err(|m| PgErr::new("23505", m))?;
            }
            let rows = if tag == "DELETE" {
                let old = old.unwrap_or_default();
                tx.ops[before..]
                    .iter()
                    .filter_map(|op| match op {
                        Op::Del { table: t, key } if *t == table => old.get(key).map(|r| (**r).clone()),
                        _ => None,
                    })
                    .collect()
            } else {
                written_rows(tx, before, &table)
            };
            Ok(Output::RowsTag(returning_rows(tx, &table, &items, rows)?, tag))
        }
        S::Query(q) if count_over_position(q).is_some() => {
            // `count(*) over ()`: total row count before LIMIT/OFFSET, repeated on every
            // row (querydsl paging). GlueSQL has no window functions, so compute it.
            let pos = count_over_position(q).unwrap();
            let mut q2: Query = (**q).clone();
            let SetExpr::Select(sel) = &mut *q2.body else { unreachable!() };
            let label = match sel.projection.remove(pos) {
                sqlparser::ast::SelectItem::ExprWithAlias { alias, .. } => alias.value,
                _ => "count".to_owned(),
            };
            let mut all = q2.clone();
            all.limit = None;
            all.offset = None;
            all.order_by = None;
            let total = match glue(tx, &S::Query(Box::new(all)))? {
                Payload::Select { rows, .. } => rows.len() as i64,
                _ => 0,
            };
            let st = S::Query(Box::new(q2));
            let p = glue(tx, &st)?;
            let out = payload_to_output(p, &tables, tx, Some(&st));
            Ok(match out {
                Output::Rows(mut r) => {
                    r.cols.insert(pos, (label, Type::INT8));
                    for row in r.rows.iter_mut() {
                        row.insert(pos, Value::I64(total));
                    }
                    Output::Rows(r)
                }
                o => o,
            })
        }
        S::Query(q) if !q.locks.is_empty() => {
            let mut q2: Query = (**q).clone();
            q2.locks.clear();
            if explicit {
                lock_rows(tx, &q2)?;
            }
            let st = S::Query(Box::new(q2));
            let p = glue(tx, &st)?;
            Ok(payload_to_output(p, &tables, tx, Some(&st)))
        }
        _ => {
            let mut st = stmt.clone();
            sql::rewrite_expr_types(&mut st);
            let before = tx.ops.len();
            let p = glue(tx, &st)?;
            if tx.ops.len() > before {
                check_unique_applied(&tx.work, &tx.ops[before..]).map_err(|m| PgErr::new("23505", m))?;
            }
            Ok(payload_to_output(p, &tables, tx, Some(&st)))
        }
    }
}

/// SELECT ... FOR UPDATE: add the matching rows to this transaction's write set by
/// rewriting them unchanged. A concurrent writer of the same rows then loses at commit,
/// which is the guarantee FOR UPDATE gives (we abort instead of blocking).
fn lock_rows(tx: &mut TxStore, q: &Query) -> Result<(), PgErr> {
    let SetExpr::Select(sel) = &*q.body else { return Ok(()) };
    if sel.from.len() != 1 || !sel.from[0].joins.is_empty() {
        return Ok(());
    }
    let TableFactor::Table { name, .. } = &sel.from[0].relation else { return Ok(()) };
    let t = object_last(name);
    let Some(ts) = tx.table(&t) else { return Ok(()) };
    let Some(defs) = &ts.schema.column_defs else { return Ok(()) };
    let Some(col) = defs.iter().find(|d| !matches!(d.unique, Some(u) if u.is_primary)) else { return Ok(()) };
    let ident = Ident::with_quote('"', col.name.clone());
    // Single-table query: drop the alias and unqualify column references, because
    // GlueSQL's UPDATE does not accept a table alias.
    let mut table = sel.from[0].clone();
    if let TableFactor::Table { alias, .. } = &mut table.relation {
        *alias = None;
    }
    let mut selection = sel.selection.clone();
    if let Some(sel_expr) = selection.as_mut() {
        let _ = sqlparser::ast::visit_expressions_mut(sel_expr, |e| {
            if let Expr::CompoundIdentifier(parts) = e {
                if let Some(last) = parts.last().cloned() {
                    *e = Expr::Identifier(last);
                }
            }
            std::ops::ControlFlow::<()>::Continue(())
        });
    }
    let upd = Statement::Update {
        table,
        assignments: vec![Assignment {
            target: AssignmentTarget::ColumnName(ObjectName(vec![ident.clone()])),
            value: Expr::Identifier(ident),
        }],
        from: None,
        selection,
        returning: None,
    };
    glue(tx, &upd)?;
    Ok(())
}

async fn fill_serials(engine: &Engine, tx: &mut TxStore, ins: &mut sqlparser::ast::Insert) -> Result<(), PgErr> {
    let t = object_last(&ins.table_name);
    let Some(ts) = tx.table(&t) else { return Ok(()) };
    let Some(defs) = ts.schema.column_defs.clone() else { return Ok(()) };
    let given: Vec<String> = ins.columns.iter().map(|c| c.value.clone()).collect();
    if given.is_empty() {
        return Ok(());
    }
    let missing: Vec<(String, String)> = defs
        .iter()
        .filter(|d| !given.contains(&d.name))
        .filter_map(|d| ts.meta.pg_cols.get(&d.name).and_then(|p| p.serial_seq.clone()).map(|s| (d.name.clone(), s)))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    let Some(src) = ins.source.as_mut() else { return Ok(()) };
    if !matches!(&*src.body, SetExpr::Values(_)) {
        // INSERT ... SELECT: run the SELECT now and turn its rows into a VALUES list.
        let p = glue(tx, &Statement::Query(src.clone()))?;
        let Payload::Select { rows, .. } = p else {
            return Err(PgErr::new("0A000", "unsupported INSERT source"));
        };
        let rows = rows.iter().map(|r| r.iter().map(value_literal).collect()).collect();
        src.body = Box::new(SetExpr::Values(sqlparser::ast::Values { explicit_row: false, rows }));
        src.order_by = None;
        src.limit = None;
        src.offset = None;
    }
    let SetExpr::Values(values) = &mut *src.body else { unreachable!() };
    for (col, seq) in missing {
        let ids = engine.nextval(&seq, values.rows.len() as i64).await.map_err(|e| PgErr::new("42P01", e.to_string()))?;
        ins.columns.push(Ident::with_quote('"', col));
        for (row, id) in values.rows.iter_mut().zip(ids) {
            row.push(Expr::Value(SqlValue::Number(bigdecimal::BigDecimal::from(id), false)));
        }
    }
    Ok(())
}

/// Full rows this statement put into `table` (ops recorded since `before`).
fn written_rows(tx: &TxStore, before: usize, table: &str) -> Vec<Vec<Value>> {
    tx.ops[before..]
        .iter()
        .filter_map(|op| match op {
            Op::Put { table: t, row, .. } if t == table => Some(row.clone()),
            _ => None,
        })
        .collect()
}

/// Project RETURNING items (columns, aliases, *) out of full table rows.
fn returning_rows(tx: &TxStore, table: &str, items: &[sqlparser::ast::SelectItem], rows: Vec<Vec<Value>>) -> Result<Rows, PgErr> {
    let cols = returning_columns(tx, table, items)?;
    let rows = rows.into_iter().map(|r| cols.iter().map(|(_, _, i)| r.get(*i).cloned().unwrap_or(Value::Null)).collect()).collect();
    Ok(Rows { cols: cols.into_iter().map(|(n, t, _)| (n, t)).collect(), rows })
}

/// (label, type, column index) for each RETURNING item.
pub fn returning_columns(tx: &TxStore, table: &str, items: &[sqlparser::ast::SelectItem]) -> Result<Vec<(String, Type, usize)>, PgErr> {
    use sqlparser::ast::SelectItem;
    let t = tx.table(table).ok_or_else(|| PgErr::new("42P01", format!("relation \"{table}\" does not exist")))?;
    let defs = t.schema.column_defs.clone().unwrap_or_default();
    let ty = |c: &str| t.meta.pg_cols.get(c).map(|p| pg_type(&p.type_name)).unwrap_or(Type::TEXT);
    let find = |c: &str| defs.iter().position(|d| d.name == c).ok_or_else(|| PgErr::new("42703", format!("column \"{c}\" does not exist")));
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
                for (i, d) in defs.iter().enumerate() {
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
    use sqlparser::ast::{SelectItem, WindowType};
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

fn create_index(tx: &mut TxStore, ci: &CreateIndex) -> Result<Output, PgErr> {
    let t = object_last(&ci.table_name);
    let ts = tx.table(&t).ok_or_else(|| PgErr::new("42P01", format!("relation \"{t}\" does not exist")))?;
    let name = ci.name.as_ref().map(object_last).unwrap_or_else(|| format!("{t}_idx_{}", ts.meta.indexes.len()));
    if tx.work.tables.values().any(|t| t.meta.indexes.iter().any(|i| i.name == name)) {
        if ci.if_not_exists {
            return Ok(cmd("CREATE INDEX"));
        }
        return Err(PgErr::new("42P07", format!("relation \"{name}\" already exists")));
    }
    let columns: Vec<String> = ci
        .columns
        .iter()
        .map(|c| match &c.expr {
            Expr::Identifier(i) => i.value.clone(),
            other => other.to_string(),
        })
        .collect();
    let mut meta = ts.meta.clone();
    meta.indexes.push(IndexDef { name, columns, unique: ci.unique, primary: false });
    tx.put_meta(&t, meta).map_err(map_glue_err)?;
    if ci.unique {
        validate_unique(tx, &t)?;
    }
    Ok(cmd("CREATE INDEX"))
}

/// Check existing rows against a newly added unique constraint.
fn validate_unique(tx: &TxStore, table: &str) -> Result<(), PgErr> {
    let ts = tx.table(table).unwrap();
    let ops: Vec<Op> = ts.rows.iter().map(|(k, r)| Op::Put { table: table.to_owned(), key: k.clone(), row: (**r).clone() }).collect();
    check_unique(&tx.work, &ops).map_err(|m| PgErr::new("23505", m))
}

fn alter_table(tx: &mut TxStore, t: &str, op: &AlterTableOperation) -> Result<(), PgErr> {
    use AlterTableOperation as A;
    let table_ident = ObjectName(vec![Ident::with_quote('"', t.to_owned())]);
    let run_glue = |tx: &mut TxStore, op: AlterTableOperation| -> Result<(), PgErr> {
        let st = Statement::AlterTable {
            name: table_ident.clone(),
            if_exists: false,
            only: false,
            operations: vec![op],
            location: None,
            on_cluster: None,
        };
        glue(tx, &st).map(|_| ())
    };
    match op {
        A::AddColumn { column_def, if_not_exists, .. } => {
            let cname = column_def.name.value.clone();
            let exists = tx.table(t).unwrap().schema.column_defs.as_ref().map(|d| d.iter().any(|c| c.name == cname)).unwrap_or(false);
            if exists {
                if *if_not_exists {
                    return Ok(());
                }
                return Err(PgErr::new("42701", format!("column \"{cname}\" of relation \"{t}\" already exists")));
            }
            let mut cd = column_def.clone();
            let (g, mut pc) = sql::map_type(&cd.data_type).map_err(|e| PgErr::new("0A000", e))?;
            cd.data_type = g;
            let mut unique = false;
            cd.options.retain(|o| match &o.option {
                ColumnOption::Default(e) => {
                    pc.default_sql = Some(e.to_string());
                    true
                }
                ColumnOption::Null | ColumnOption::NotNull => true,
                ColumnOption::Unique { .. } => {
                    unique = true;
                    false
                }
                _ => false,
            });
            let mut meta = tx.table(t).unwrap().meta.clone();
            meta.pg_cols.insert(cname.clone(), pc);
            if unique {
                meta.indexes.push(IndexDef { name: format!("{t}_{cname}_key"), columns: vec![cname.clone()], unique: true, primary: false });
            }
            tx.pending_meta = Some(meta);
            let r = run_glue(tx, A::AddColumn { column_keyword: true, if_not_exists: false, column_def: cd, column_position: None });
            tx.pending_meta = None;
            r
        }
        A::DropColumn { column_name, if_exists, .. } => {
            let mut meta = tx.table(t).unwrap().meta.clone();
            meta.pg_cols.remove(&column_name.value);
            meta.indexes.retain(|i| !i.columns.contains(&column_name.value));
            tx.pending_meta = Some(meta);
            let r = run_glue(tx, A::DropColumn { column_name: column_name.clone(), if_exists: *if_exists, cascade: false });
            tx.pending_meta = None;
            r
        }
        A::RenameColumn { old_column_name, new_column_name } => {
            let mut meta = tx.table(t).unwrap().meta.clone();
            if let Some(pc) = meta.pg_cols.remove(&old_column_name.value) {
                meta.pg_cols.insert(new_column_name.value.clone(), pc);
            }
            for i in meta.indexes.iter_mut() {
                for c in i.columns.iter_mut() {
                    if *c == old_column_name.value {
                        *c = new_column_name.value.clone();
                    }
                }
            }
            tx.pending_meta = Some(meta);
            let r = run_glue(tx, op.clone());
            tx.pending_meta = None;
            r
        }
        A::RenameTable { .. } => {
            tx.pending_meta = Some(tx.table(t).unwrap().meta.clone());
            let r = run_glue(tx, op.clone());
            tx.pending_meta = None;
            r
        }
        A::AlterColumn { column_name, op } => alter_column(tx, t, &column_name.value, op),
        A::AddConstraint(tc) => {
            let mut meta = tx.table(t).unwrap().meta.clone();
            match tc {
                TableConstraint::PrimaryKey { name, columns, .. } | TableConstraint::Unique { name, columns, .. } => {
                    let primary = matches!(tc, TableConstraint::PrimaryKey { .. });
                    let cols: Vec<String> = columns.iter().map(|c| c.value.clone()).collect();
                    let iname = name.as_ref().map(|n| n.value.clone()).unwrap_or_else(|| format!("{t}_{}_key", cols.join("_")));
                    meta.indexes.push(IndexDef { name: iname, columns: cols, unique: true, primary });
                    tx.put_meta(t, meta).map_err(map_glue_err)?;
                    validate_unique(tx, t)
                }
                _ => Ok(()), // FOREIGN KEY / CHECK: accepted, not enforced.
            }
        }
        A::DropConstraint { name, .. } => {
            let mut meta = tx.table(t).unwrap().meta.clone();
            let before = meta.indexes.len();
            meta.indexes.retain(|i| i.name != name.value);
            if meta.indexes.len() != before {
                tx.put_meta(t, meta).map_err(map_glue_err)?;
            }
            Ok(())
        }
        other => Err(PgErr::new("0A000", format!("ALTER TABLE {other} is not supported by pgs3"))),
    }
}

fn alter_column(tx: &mut TxStore, t: &str, col: &str, op: &AlterColumnOperation) -> Result<(), PgErr> {
    let ts = tx.table(t).unwrap().clone();
    let mut schema = ts.schema.clone();
    let mut meta = ts.meta.clone();
    let defs = schema.column_defs.as_mut().ok_or_else(|| PgErr::new("0A000", "schemaless table"))?;
    let idx = defs.iter().position(|d| d.name == col).ok_or_else(|| PgErr::new("42703", format!("column \"{col}\" does not exist")))?;
    let mut rewrite_rows = false;
    match op {
        AlterColumnOperation::SetDataType { data_type, .. } => {
            let (g, pc) = sql::map_type(data_type).map_err(|e| PgErr::new("0A000", e))?;
            defs[idx].data_type = translate_data_type(&g).map_err(map_glue_err)?;
            let old = meta.pg_cols.remove(col).unwrap_or_default();
            meta.pg_cols.insert(col.to_owned(), sql_keep(pc, old));
            rewrite_rows = true;
        }
        AlterColumnOperation::SetDefault { value } => {
            defs[idx].default = Some(translate_expr(value, &[]).map_err(map_glue_err)?);
            meta.pg_cols.entry(col.to_owned()).or_default().default_sql = Some(value.to_string());
        }
        AlterColumnOperation::DropDefault => {
            defs[idx].default = None;
            meta.pg_cols.entry(col.to_owned()).or_default().default_sql = None;
        }
        AlterColumnOperation::SetNotNull => {
            if ts.rows.values().any(|r| matches!(r[idx], Value::Null)) {
                return Err(PgErr::new("23502", format!("column \"{col}\" of relation \"{t}\" contains null values")));
            }
            defs[idx].nullable = false;
        }
        AlterColumnOperation::DropNotNull => defs[idx].nullable = true,
        other => return Err(PgErr::new("0A000", format!("ALTER COLUMN {other} is not supported by pgs3"))),
    }
    let new_type = defs[idx].data_type.clone();
    tx.record(Op::PutTable { schema, meta });
    if rewrite_rows {
        for (k, r) in ts.rows.iter() {
            let mut row = (**r).clone();
            if !matches!(row[idx], Value::Null) {
                row[idx] = row[idx].cast(&new_type).map_err(map_glue_err)?;
            }
            tx.record(Op::Put { table: t.to_owned(), key: k.clone(), row });
        }
    }
    Ok(())
}

fn sql_keep(mut new: crate::engine::PgCol, old: crate::engine::PgCol) -> crate::engine::PgCol {
    new.serial_seq = old.serial_seq;
    new.default_sql = old.default_sql;
    new
}
