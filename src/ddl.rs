//! Schema changes, applied directly to the table definitions in S3 with compare-and-swap.
//! DDL takes effect immediately (it is not part of the surrounding transaction).

use std::sync::Arc;

use gluesql_core::data::Value;
use gluesql_core::translate::{translate_column_def, translate_data_type, translate_expr};
use sqlparser::ast::{
    AlterColumnOperation, AlterTableOperation, ColumnOption, CreateIndex, Expr, ObjectName, SequenceOptions, Statement,
    TableConstraint, Value as SqlValue,
};

use crate::objstore::Cond;
use crate::rowstore::{IndexDef, IndexSpec, PgCol, RowStore, TableDef};
use crate::session::{map_glue_err, storage_err, Output, PgErr};
use crate::sql::{self, object_last};

fn cmd(tag: &str) -> Output {
    Output::Command { tag: tag.to_owned(), rows: None }
}

fn no_table(t: &str) -> PgErr {
    PgErr::new("42P01", format!("relation \"{t}\" does not exist"))
}

/// Read-modify-write a table definition until the conditional PUT succeeds.
async fn update_def<F>(rs: &RowStore, table: &str, mut f: F) -> Result<TableDef, PgErr>
where
    F: FnMut(&mut TableDef) -> Result<(), PgErr>,
{
    loop {
        let (mut def, etag) = rs.get_table(table).await.map_err(storage_err)?.ok_or_else(|| no_table(table))?;
        f(&mut def)?;
        if rs.put_table(&def, Cond::Etag(etag)).await.map_err(storage_err)? {
            return Ok(def);
        }
    }
}

fn literal_value(e: &Expr) -> Option<Value> {
    match e {
        Expr::Value(SqlValue::Null) => Some(Value::Null),
        Expr::Value(SqlValue::Number(n, _)) => {
            let s = n.to_string();
            s.parse::<i64>().map(Value::I64).ok().or_else(|| s.parse::<rust_decimal::Decimal>().ok().map(Value::Decimal))
        }
        Expr::Value(SqlValue::SingleQuotedString(s)) => Some(Value::Str(s.clone())),
        Expr::Value(SqlValue::Boolean(b)) => Some(Value::Bool(*b)),
        Expr::UnaryOp { op: sqlparser::ast::UnaryOperator::Minus, expr } => match literal_value(expr)? {
            Value::I64(i) => Some(Value::I64(-i)),
            Value::Decimal(d) => Some(Value::Decimal(-d)),
            _ => None,
        },
        Expr::Nested(e) => literal_value(e),
        _ => None,
    }
}

pub async fn create_sequence(rs: &RowStore, name: &ObjectName, opts: &[SequenceOptions], if_not_exists: bool) -> Result<Output, PgErr> {
    let s = object_last(name);
    let start = opts
        .iter()
        .find_map(|o| match o {
            SequenceOptions::StartWith(Expr::Value(SqlValue::Number(n, _)), _) => n.to_string().parse::<i64>().ok(),
            _ => None,
        })
        .unwrap_or(1);
    if !rs.create_seq(&s, start - 1).await.map_err(storage_err)? && !if_not_exists {
        return Err(PgErr::new("42P07", format!("relation \"{s}\" already exists")));
    }
    Ok(cmd("CREATE SEQUENCE"))
}

pub async fn after_create_table(rs: &RowStore, def: &TableDef, seqs: &[String]) -> Result<(), PgErr> {
    for s in seqs {
        rs.create_seq(s, 0).await.map_err(storage_err)?;
    }
    for i in &def.meta.indexes {
        rs.register_index(&i.name, &def.name).await.map_err(storage_err)?;
    }
    Ok(())
}

pub async fn drop(rs: &RowStore, stmt: &Statement) -> Result<Output, PgErr> {
    let Statement::Drop { object_type, names, if_exists, .. } = stmt else { unreachable!() };
    use sqlparser::ast::ObjectType as O;
    match object_type {
        O::Table => {
            for n in names {
                let t = object_last(n);
                match rs.get_table(&t).await.map_err(storage_err)? {
                    Some((def, _)) => {
                        rs.delete_table(&t).await.map_err(storage_err)?;
                        for c in def.meta.pg_cols.values().filter_map(|c| c.serial_seq.clone()) {
                            rs.drop_seq(&c).await.map_err(storage_err)?;
                        }
                        for i in &def.meta.indexes {
                            rs.unregister_index(&i.name).await.map_err(storage_err)?;
                        }
                    }
                    None if *if_exists => {}
                    None => return Err(no_table(&t)),
                }
            }
            Ok(cmd("DROP TABLE"))
        }
        O::Index => {
            for n in names {
                let iname = object_last(n);
                match rs.index_table(&iname).await.map_err(storage_err)? {
                    Some(t) => {
                        update_def(rs, &t, |d| {
                            d.meta.indexes.retain(|i| i.name != iname);
                            Ok(())
                        })
                        .await?;
                        rs.unregister_index(&iname).await.map_err(storage_err)?;
                    }
                    None if *if_exists => {}
                    None => return Err(PgErr::new("42704", format!("index \"{iname}\" does not exist"))),
                }
            }
            Ok(cmd("DROP INDEX"))
        }
        O::Sequence => {
            for n in names {
                rs.drop_seq(&object_last(n)).await.map_err(storage_err)?;
            }
            Ok(cmd("DROP SEQUENCE"))
        }
        other => Err(PgErr::new("0A000", format!("DROP {other} is not supported by pgs3"))),
    }
}

async fn add_index(rs: &RowStore, table: &str, idx: IndexDef) -> Result<(), PgErr> {
    if rs.index_table(&idx.name).await.map_err(storage_err)?.is_some() {
        return Err(PgErr::new("42P07", format!("relation \"{}\" already exists", idx.name)));
    }
    let name = idx.name.clone();
    let def = update_def(rs, table, |d| {
        d.meta.indexes.retain(|i| i.name != name);
        d.meta.indexes.push(idx.clone());
        Ok(())
    })
    .await?;
    rs.register_index(&name, table).await.map_err(storage_err)?;
    if let Some(spec) = def.index_specs().into_iter().find(|s| s.name == name) {
        if let Err(msg) = backfill(rs, &def, &spec).await? {
            update_def(rs, table, |d| {
                d.meta.indexes.retain(|i| i.name != name);
                Ok(())
            })
            .await?;
            rs.unregister_index(&name).await.map_err(storage_err)?;
            return Err(PgErr::new("23505", msg));
        }
    }
    Ok(())
}

async fn backfill(rs: &RowStore, def: &TableDef, spec: &IndexSpec) -> Result<Result<(), String>, PgErr> {
    rs.backfill_index(def, spec).await.map_err(storage_err)
}

pub async fn create_index(rs: &RowStore, ci: &CreateIndex) -> Result<Output, PgErr> {
    let t = object_last(&ci.table_name);
    let (def, _) = rs.get_table(&t).await.map_err(storage_err)?.ok_or_else(|| no_table(&t))?;
    let name = ci.name.as_ref().map(object_last).unwrap_or_else(|| format!("{t}_idx_{}", def.meta.indexes.len()));
    if ci.if_not_exists && rs.index_table(&name).await.map_err(storage_err)?.is_some() {
        return Ok(cmd("CREATE INDEX"));
    }
    let columns: Vec<String> = ci
        .columns
        .iter()
        .map(|c| match &c.expr {
            Expr::Identifier(i) => i.value.clone(),
            other => other.to_string(),
        })
        .collect();
    add_index(rs, &t, IndexDef { name, columns, unique: ci.unique, primary: false }).await?;
    Ok(cmd("CREATE INDEX"))
}

pub async fn truncate(rs: &RowStore, names: &[String]) -> Result<Output, PgErr> {
    for t in names {
        // A new generation: old row and index objects are no longer referenced.
        update_def(rs, t, |d| {
            d.tgen = uuid::Uuid::new_v4().simple().to_string();
            Ok(())
        })
        .await?;
    }
    Ok(cmd("TRUNCATE TABLE"))
}

pub async fn alter_table(rs: &Arc<RowStore>, table: &str, op: &AlterTableOperation, if_exists: bool) -> Result<(), PgErr> {
    use AlterTableOperation as A;
    if rs.get_table(table).await.map_err(storage_err)?.is_none() {
        return if if_exists { Ok(()) } else { Err(no_table(table)) };
    }
    match op {
        A::AddColumn { column_def, if_not_exists, .. } => {
            let cname = column_def.name.value.clone();
            let mut cd = column_def.clone();
            let (g, mut pc) = sql::map_type(&cd.data_type).map_err(|e| PgErr::new("0A000", e))?;
            cd.data_type = g;
            let mut unique = false;
            let mut default = None;
            let mut not_null = false;
            cd.options.retain(|o| match &o.option {
                ColumnOption::Default(e) => {
                    pc.default_sql = Some(e.to_string());
                    default = literal_value(e);
                    true
                }
                ColumnOption::NotNull => {
                    not_null = true;
                    true
                }
                ColumnOption::Null => true,
                ColumnOption::Unique { .. } => {
                    unique = true;
                    false
                }
                _ => false,
            });
            let gdef = translate_column_def(&cd, &[]).map_err(map_glue_err)?;
            if not_null && default.is_none() {
                let (d, _) = rs.get_table(table).await.map_err(storage_err)?.ok_or_else(|| no_table(table))?;
                if rs.has_rows(&d.tgen).await.map_err(storage_err)? {
                    return Err(PgErr::new("23502", format!("column \"{cname}\" of relation \"{table}\" contains null values")));
                }
            }
            let mut exists = false;
            update_def(rs, table, |d| {
                if d.columns().iter().any(|c| c.name == cname) {
                    exists = true;
                    return Ok(());
                }
                let id = d.next_col;
                d.next_col += 1;
                d.col_ids.push(id);
                if let Some(v) = &default {
                    let v = if matches!(v, Value::Null) { Value::Null } else { v.cast(&gdef.data_type).unwrap_or(v.clone()) };
                    d.defaults.insert(id, v);
                }
                d.schema.column_defs.get_or_insert_with(Vec::new).push(gdef.clone());
                d.meta.pg_cols.insert(cname.clone(), pc.clone());
                Ok(())
            })
            .await?;
            if exists && !*if_not_exists {
                return Err(PgErr::new("42701", format!("column \"{cname}\" of relation \"{table}\" already exists")));
            }
            if unique && !exists {
                add_index(rs, table, IndexDef { name: format!("{table}_{cname}_key"), columns: vec![cname], unique: true, primary: false }).await?;
            }
            Ok(())
        }
        A::DropColumn { column_name, if_exists, .. } => {
            let c = column_name.value.clone();
            let mut found = false;
            update_def(rs, table, |d| {
                if let Some(i) = d.columns().iter().position(|x| x.name == c) {
                    found = true;
                    d.schema.column_defs.as_mut().unwrap().remove(i);
                    d.col_ids.remove(i);
                    d.meta.pg_cols.remove(&c);
                    d.meta.indexes.retain(|ix| !ix.columns.contains(&c));
                }
                Ok(())
            })
            .await?;
            if !found && !*if_exists {
                return Err(PgErr::new("42703", format!("column \"{c}\" does not exist")));
            }
            Ok(())
        }
        A::RenameColumn { old_column_name, new_column_name } => {
            let (o, n) = (old_column_name.value.clone(), new_column_name.value.clone());
            update_def(rs, table, |d| {
                let col = d
                    .schema
                    .column_defs
                    .as_mut()
                    .and_then(|c| c.iter_mut().find(|x| x.name == o))
                    .ok_or_else(|| PgErr::new("42703", format!("column \"{o}\" does not exist")))?;
                col.name = n.clone();
                if let Some(pc) = d.meta.pg_cols.remove(&o) {
                    d.meta.pg_cols.insert(n.clone(), pc);
                }
                for ix in d.meta.indexes.iter_mut() {
                    for c in ix.columns.iter_mut() {
                        if *c == o {
                            *c = n.clone();
                        }
                    }
                }
                for c in d.key_cols.iter_mut() {
                    if *c == o {
                        *c = n.clone();
                    }
                }
                Ok(())
            })
            .await?;
            Ok(())
        }
        A::RenameTable { table_name } => {
            let new = object_last(table_name);
            let (mut def, _) = rs.get_table(table).await.map_err(storage_err)?.ok_or_else(|| no_table(table))?;
            def.name = new.clone();
            def.schema.table_name = new.clone();
            if !rs.put_table(&def, Cond::Absent).await.map_err(storage_err)? {
                return Err(PgErr::new("42P07", format!("relation \"{new}\" already exists")));
            }
            rs.delete_table(table).await.map_err(storage_err)?;
            for i in &def.meta.indexes {
                rs.register_index(&i.name, &new).await.map_err(storage_err)?;
            }
            Ok(())
        }
        A::AlterColumn { column_name, op } => alter_column(rs, table, &column_name.value, op).await,
        A::AddConstraint(tc) => match tc {
            TableConstraint::PrimaryKey { name, columns, .. } | TableConstraint::Unique { name, columns, .. } => {
                let primary = matches!(tc, TableConstraint::PrimaryKey { .. });
                let cols: Vec<String> = columns.iter().map(|c| c.value.clone()).collect();
                let iname = name.as_ref().map(|n| n.value.clone()).unwrap_or_else(|| format!("{table}_{}_key", cols.join("_")));
                add_index(rs, table, IndexDef { name: iname, columns: cols, unique: true, primary }).await
            }
            _ => Ok(()), // FOREIGN KEY / CHECK: accepted, not enforced.
        },
        A::DropConstraint { name, .. } => {
            let n = name.value.clone();
            update_def(rs, table, |d| {
                d.meta.indexes.retain(|i| i.name != n);
                Ok(())
            })
            .await?;
            let _ = rs.unregister_index(&n).await;
            Ok(())
        }
        other => Err(PgErr::new("0A000", format!("ALTER TABLE {other} is not supported by pgs3"))),
    }
}

async fn alter_column(rs: &Arc<RowStore>, table: &str, col: &str, op: &AlterColumnOperation) -> Result<(), PgErr> {
    let missing = || PgErr::new("42703", format!("column \"{col}\" does not exist"));
    match op {
        AlterColumnOperation::SetDataType { data_type, .. } => {
            let (g, pc) = sql::map_type(data_type).map_err(|e| PgErr::new("0A000", e))?;
            let gt = translate_data_type(&g).map_err(map_glue_err)?;
            update_def(rs, table, |d| {
                let c = d.schema.column_defs.as_mut().and_then(|c| c.iter_mut().find(|x| x.name == col)).ok_or_else(missing)?;
                c.data_type = gt.clone();
                let old = d.meta.pg_cols.remove(col).unwrap_or_default();
                d.meta.pg_cols.insert(col.to_owned(), PgCol { serial_seq: old.serial_seq, default_sql: old.default_sql, ..pc.clone() });
                Ok(())
            })
            .await?;
        }
        AlterColumnOperation::SetDefault { value } => {
            let e = translate_expr(value, &[]).map_err(map_glue_err)?;
            update_def(rs, table, |d| {
                let c = d.schema.column_defs.as_mut().and_then(|c| c.iter_mut().find(|x| x.name == col)).ok_or_else(missing)?;
                c.default = Some(e.clone());
                d.meta.pg_cols.entry(col.to_owned()).or_default().default_sql = Some(value.to_string());
                Ok(())
            })
            .await?;
        }
        AlterColumnOperation::DropDefault => {
            update_def(rs, table, |d| {
                let c = d.schema.column_defs.as_mut().and_then(|c| c.iter_mut().find(|x| x.name == col)).ok_or_else(missing)?;
                c.default = None;
                d.meta.pg_cols.entry(col.to_owned()).or_default().default_sql = None;
                Ok(())
            })
            .await?;
        }
        AlterColumnOperation::SetNotNull | AlterColumnOperation::DropNotNull => {
            let nullable = matches!(op, AlterColumnOperation::DropNotNull);
            update_def(rs, table, |d| {
                let c = d.schema.column_defs.as_mut().and_then(|c| c.iter_mut().find(|x| x.name == col)).ok_or_else(missing)?;
                c.nullable = nullable;
                Ok(())
            })
            .await?;
        }
        other => return Err(PgErr::new("0A000", format!("ALTER COLUMN {other} is not supported by pgs3"))),
    }
    Ok(())
}
