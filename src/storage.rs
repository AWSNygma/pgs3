//! GlueSQL storage for one transaction: reads come from an immutable snapshot plus this
//! transaction's own writes; every write is also recorded as a log `Op` for commit.

use gluesql_core::data::{CustomFunction as StructCustomFunction, Key, Schema, Value};
use gluesql_core::error::{Error, Result};
use gluesql_core::store::{
    AlterTable, CustomFunction, CustomFunctionMut, Index, IndexMut, Metadata, NativeQuery, Planner,
    RowIter, ScanColumns, Store, StoreMut, Transaction,
};
use std::sync::Arc;

use crate::engine::{DbState, Op, TableMeta, TableState};

#[derive(Clone)]
pub struct TxStore {
    pub base_version: u64,
    pub work: DbState,
    pub ops: Vec<Op>,
    /// Metadata to attach to the next table created through GlueSQL.
    pub pending_meta: Option<TableMeta>,
}

impl TxStore {
    pub fn new(snapshot: Arc<DbState>) -> Self {
        Self { base_version: snapshot.version, work: (*snapshot).clone(), ops: Vec::new(), pending_meta: None }
    }

    pub fn empty() -> Self {
        Self { base_version: 0, work: DbState::default(), ops: Vec::new(), pending_meta: None }
    }

    pub fn record(&mut self, op: Op) {
        self.work.apply(&op);
        self.ops.push(op);
    }

    pub fn table(&self, name: &str) -> Option<&TableState> {
        self.work.tables.get(name)
    }

    /// Update only our metadata for a table (indexes, Postgres types).
    pub fn put_meta(&mut self, table: &str, meta: TableMeta) -> Result<()> {
        let t = self.table(table).ok_or_else(|| Error::StorageMsg(format!("relation \"{table}\" does not exist")))?;
        let schema = t.schema.clone();
        self.record(Op::PutTable { schema, meta });
        Ok(())
    }

    fn derive_key(t: &TableState, row: &[Value]) -> Key {
        if let (Some(pk), Some(defs)) = (t.meta.composite_pk(), t.schema.column_defs.as_ref()) {
            let parts: Option<Vec<&Value>> = pk
                .columns
                .iter()
                .map(|c| defs.iter().position(|d| &d.name == c).map(|i| &row[i]))
                .collect();
            if let Some(parts) = parts {
                // Deterministic key: two proxies inserting the same composite key collide
                // on the same row and the second commit fails, like a real PK violation.
                return Key::Str(serde_json::to_string(&parts).unwrap_or_default());
            }
        }
        Key::Uuid(uuid::Uuid::new_v4().as_u128())
    }
}

fn missing(table: &str) -> Error {
    Error::StorageMsg(format!("relation \"{table}\" does not exist"))
}

impl Store for TxStore {
    fn fetch_schema(&self, table_name: &str) -> Result<Option<Schema>> {
        Ok(self.work.tables.get(table_name).map(|t| t.schema.clone()))
    }

    fn fetch_all_schemas(&self) -> Result<Vec<Schema>> {
        Ok(self.work.tables.values().map(|t| t.schema.clone()).collect())
    }

    fn fetch_data(&self, table_name: &str, key: &Key) -> Result<Option<Vec<Value>>> {
        Ok(self.work.tables.get(table_name).and_then(|t| t.rows.get(key)).map(|r| (**r).clone()))
    }

    fn scan_data<'a>(&'a self, table_name: &str, columns: ScanColumns<'_>) -> Result<RowIter<'a>> {
        let t = self.work.tables.get(table_name).ok_or_else(|| missing(table_name))?;
        match columns {
            ScanColumns::All => Ok(Box::new(t.rows.iter().map(|(k, r)| Ok((k.clone(), (**r).clone()))))),
            ScanColumns::Selected(cols) => {
                let idx: Vec<usize> = cols.iter().map(|(_, i)| *i).collect();
                Ok(Box::new(t.rows.iter().map(move |(k, r)| {
                    Ok((k.clone(), idx.iter().map(|i| r.get(*i).cloned().unwrap_or(Value::Null)).collect()))
                })))
            }
        }
    }
}

impl StoreMut for TxStore {
    fn insert_schema(&mut self, schema: &Schema) -> Result<()> {
        let meta = match (self.pending_meta.take(), self.work.tables.get(&schema.table_name)) {
            (Some(m), _) => m,
            (None, Some(t)) => t.meta.clone(),
            (None, None) => TableMeta::default(),
        };
        let mut meta = meta;
        if meta.oid == 0 {
            meta.oid = self.work.next_oid();
        }
        self.record(Op::PutTable { schema: schema.clone(), meta });
        Ok(())
    }

    fn delete_schema(&mut self, table_name: &str) -> Result<()> {
        if self.work.tables.contains_key(table_name) {
            self.record(Op::DropTable { name: table_name.to_owned() });
        }
        Ok(())
    }

    fn append_data(&mut self, table_name: &str, rows: Vec<Vec<Value>>) -> Result<()> {
        let t = self.work.tables.get(table_name).ok_or_else(|| missing(table_name))?.clone();
        for row in rows {
            let key = Self::derive_key(&t, &row);
            if t.meta.composite_pk().is_some() && t.rows.contains_key(&key) {
                let pk = t.meta.composite_pk().unwrap();
                return Err(Error::StorageMsg(format!(
                    "duplicate key value violates unique constraint \"{}\"",
                    pk.name
                )));
            }
            self.record(Op::Put { table: table_name.to_owned(), key, row });
        }
        Ok(())
    }

    fn insert_data(&mut self, table_name: &str, rows: Vec<(Key, Vec<Value>)>) -> Result<()> {
        if !self.work.tables.contains_key(table_name) {
            return Err(missing(table_name));
        }
        for (key, row) in rows {
            self.record(Op::Put { table: table_name.to_owned(), key, row });
        }
        Ok(())
    }

    fn delete_data(&mut self, table_name: &str, keys: Vec<Key>) -> Result<()> {
        for key in keys {
            self.record(Op::Del { table: table_name.to_owned(), key });
        }
        Ok(())
    }
}

impl Transaction for TxStore {
    // BEGIN/COMMIT/ROLLBACK are handled by the session, never by GlueSQL.
    fn begin(&mut self, _autocommit: bool) -> Result<bool> {
        Ok(false)
    }
}

impl CustomFunction for TxStore {
    fn fetch_function<'a>(&'a self, _func_name: &str) -> Result<Option<&'a StructCustomFunction>> {
        Ok(None)
    }
    fn fetch_all_functions(&self) -> Result<Vec<&StructCustomFunction>> {
        Ok(vec![])
    }
}

impl CustomFunctionMut for TxStore {}
impl AlterTable for TxStore {}
impl Index for TxStore {}
impl IndexMut for TxStore {}
impl Metadata for TxStore {}
impl NativeQuery for TxStore {}
impl Planner for TxStore {}
