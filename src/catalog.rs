//! Answers the catalog queries that pgjdbc's DatabaseMetaData issues (Jira's entity
//! engine calls getTables/getColumns/getPrimaryKeys/getIndexInfo/getImportedKeys on
//! every table at startup). These queries use pg_catalog features GlueSQL can't run,
//! so we recognise them by shape and build the result from our own metadata.

use std::sync::OnceLock;

use gluesql_core::data::Value;
use pgwire::api::Type;
use regex::Regex;

use std::collections::BTreeMap;

use crate::rowstore::{PgCol, TableDef};

/// Table definitions (read from S3 for this one query) that a catalog query reports on.
#[derive(Default)]
pub struct CatalogView {
    pub tables: BTreeMap<String, TableDef>,
    pub seqs: Vec<String>,
}

/// Which table definitions a catalog query needs, so the session fetches only those.
pub enum Wanted {
    Exact(String),
    Like(String),
    All,
}

pub fn wanted(sql: &str) -> Wanted {
    for alias in ["ct", "fkc", "pkc"] {
        if let Some(t) = capture(sql, &format!(r"{alias}\.relname = '((?:[^']|'')*)'")) {
            return Wanted::Exact(t);
        }
    }
    if let Some(t) = capture(sql, r"(?is)^\s*select\s+reltuples\b.*\brelname\s*=\s*'((?:[^']|'')*)'") {
        return Wanted::Exact(t);
    }
    if let Some(p) = capture(sql, r"c\.relname LIKE '((?:[^']|'')*)'") {
        return Wanted::Like(p);
    }
    Wanted::All
}

pub fn like_match(pattern: &str, name: &str) -> bool {
    like(pattern, name)
}

pub struct Rows {
    pub cols: Vec<(String, Type)>,
    pub rows: Vec<Vec<Value>>,
}

fn s(v: &str) -> Value {
    Value::Str(v.to_owned())
}

pub fn type_oid(name: &str) -> u32 {
    match name {
        "bool" => 16,
        "bytea" => 17,
        "name" => 19,
        "int8" => 20,
        "int2" => 21,
        "int4" => 23,
        "text" => 25,
        "oid" => 26,
        "json" => 114,
        "float4" => 700,
        "float8" => 701,
        "bpchar" => 1042,
        "varchar" => 1043,
        "date" => 1082,
        "time" => 1083,
        "timestamp" => 1114,
        "timestamptz" => 1184,
        "interval" => 1186,
        "numeric" => 1700,
        "uuid" => 2950,
        "jsonb" => 3802,
        _ => 25,
    }
}

pub fn pg_type(name: &str) -> Type {
    Type::from_oid(type_oid(name)).unwrap_or(Type::TEXT)
}

fn type_len(name: &str) -> i16 {
    match name {
        "bool" => 1,
        "int2" => 2,
        "int4" | "float4" | "oid" | "date" => 4,
        "int8" | "float8" | "time" | "timestamp" | "timestamptz" => 8,
        "uuid" => 16,
        _ => -1,
    }
}

/// SQL LIKE with % and _ and backslash escapes.
fn like(pattern: &str, text: &str) -> bool {
    let mut re = String::from("^");
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                if let Some(n) = chars.next() {
                    re.push_str(&regex::escape(&n.to_string()));
                }
            }
            '%' => re.push_str(".*"),
            '_' => re.push('.'),
            c => re.push_str(&regex::escape(&c.to_string())),
        }
    }
    re.push('$');
    Regex::new(&re).map(|r| r.is_match(text)).unwrap_or(false)
}

fn capture(sql: &str, re: &str) -> Option<String> {
    Regex::new(re).ok()?.captures(sql).map(|c| c[1].replace("''", "'"))
}

fn schema_ok(sql: &str, re: &str) -> bool {
    match capture(sql, re) {
        Some(p) => like(&p, "public"),
        None => true,
    }
}

fn col_info(t: &TableDef) -> Vec<(String, PgCol, bool)> {
    let defs = t.columns().to_vec();
    defs.iter()
        .map(|d| {
            let pc = t.meta.pg_cols.get(&d.name).cloned().unwrap_or_else(|| PgCol {
                type_name: "text".into(),
                typmod: -1,
                ..Default::default()
            });
            let in_pk = t.meta.indexes.iter().any(|i| i.primary && i.columns.contains(&d.name));
            let notnull = !d.nullable || pc.serial_seq.is_some() || in_pk;
            (d.name.clone(), pc, notnull)
        })
        .collect()
}

fn cols(spec: &[(&str, Type)]) -> Vec<(String, Type)> {
    spec.iter().map(|(n, t)| (n.to_string(), t.clone())).collect()
}

fn get_tables(sql: &str, st: &CatalogView) -> Rows {
    let name_pat = capture(sql, r"c\.relname LIKE '((?:[^']|'')*)'");
    // pgjdbc only adds relkind filters when the caller passes table types.
    let unfiltered = !sql.contains("c.relkind =");
    let want_tables = unfiltered || sql.contains("c.relkind = 'r'");
    let want_seqs = unfiltered || sql.contains("c.relkind = 'S'");
    let want_indexes = unfiltered || sql.contains("c.relkind = 'i'");
    let mut rows = Vec::new();
    if schema_ok(sql, r"n\.nspname LIKE '((?:[^']|'')*)'") {
        let mut push = |name: &str, kind: &str| {
            if name_pat.as_deref().map(|p| like(p, name)).unwrap_or(true) {
                rows.push(vec![Value::Null, s("public"), s(name), s(kind), Value::Null, s(""), s(""), s(""), s(""), s("")]);
            }
        };
        if want_seqs {
            for name in st.seqs.iter() {
                push(name, "SEQUENCE");
            }
        }
        if want_tables {
            for name in st.tables.keys() {
                push(name, "TABLE");
            }
        }
        if want_indexes {
            for t in st.tables.values() {
                for i in &t.meta.indexes {
                    push(&i.name, "INDEX");
                }
            }
        }
    }
    rows.sort_by(|a, b| format!("{:?}{:?}", a[3], a[2]).cmp(&format!("{:?}{:?}", b[3], b[2])));
    Rows {
        cols: cols(&[
            ("table_cat", Type::TEXT),
            ("table_schem", Type::NAME),
            ("table_name", Type::NAME),
            ("table_type", Type::TEXT),
            ("remarks", Type::TEXT),
            ("type_cat", Type::TEXT),
            ("type_schem", Type::TEXT),
            ("type_name", Type::TEXT),
            ("self_referencing_col_name", Type::TEXT),
            ("ref_generation", Type::TEXT),
        ]),
        rows,
    }
}

fn get_columns(sql: &str, st: &CatalogView) -> Rows {
    let table_pat = capture(sql, r"c\.relname LIKE '((?:[^']|'')*)'");
    let col_pat = capture(sql, r"attname LIKE '((?:[^']|'')*)'");
    let mut rows = Vec::new();
    if schema_ok(sql, r"n\.nspname LIKE '((?:[^']|'')*)'") {
        for (tname, t) in st.tables.iter() {
            if !table_pat.as_deref().map(|p| like(p, tname)).unwrap_or(true) {
                continue;
            }
            for (i, (cname, pc, notnull)) in col_info(t).into_iter().enumerate() {
                if !col_pat.as_deref().map(|p| like(p, &cname)).unwrap_or(true) {
                    continue;
                }
                rows.push(vec![
                    s("public"),
                    s(tname),
                    s(&cname),
                    Value::U32(type_oid(&pc.type_name)),
                    Value::Bool(notnull),
                    Value::I32(pc.typmod),
                    Value::I16(type_len(&pc.type_name)),
                    Value::I32(-1),
                    Value::I64(i as i64 + 1),
                    Value::Null,
                    Value::Null,
                    pc.default_sql.as_deref().map(s).unwrap_or(Value::Null),
                    Value::Null,
                    Value::U32(0),
                    s("b"),
                ]);
            }
        }
    }
    Rows {
        cols: cols(&[
            ("nspname", Type::NAME),
            ("relname", Type::NAME),
            ("attname", Type::NAME),
            ("atttypid", Type::OID),
            ("attnotnull", Type::BOOL),
            ("atttypmod", Type::INT4),
            ("attlen", Type::INT2),
            ("typtypmod", Type::INT4),
            ("attnum", Type::INT8),
            ("attidentity", Type::TEXT),
            ("attgenerated", Type::TEXT),
            ("adsrc", Type::TEXT),
            ("description", Type::TEXT),
            ("typbasetype", Type::OID),
            ("typtype", Type::TEXT),
        ]),
        rows,
    }
}

fn exact_table(sql: &str, alias: &str) -> Option<String> {
    capture(sql, &format!(r"{}\.relname = '((?:[^']|'')*)'", regex::escape(alias)))
}

fn get_primary_keys(sql: &str, st: &CatalogView) -> Rows {
    let table = exact_table(sql, "ct");
    let mut rows = Vec::new();
    for (tname, t) in st.tables.iter() {
        if table.as_deref().map(|x| x != tname).unwrap_or(false) {
            continue;
        }
        for idx in t.meta.indexes.iter().filter(|i| i.primary) {
            for (i, c) in idx.columns.iter().enumerate() {
                rows.push(vec![Value::Null, s("public"), s(tname), s(c), Value::I32(i as i32 + 1), s(&idx.name)]);
            }
        }
    }
    Rows {
        cols: cols(&[
            ("table_cat", Type::TEXT),
            ("table_schem", Type::NAME),
            ("table_name", Type::NAME),
            ("column_name", Type::NAME),
            ("key_seq", Type::INT4),
            ("pk_name", Type::NAME),
        ]),
        rows,
    }
}

fn get_index_info(sql: &str, st: &CatalogView) -> Rows {
    let table = exact_table(sql, "ct");
    let unique_only = sql.contains("AND i.indisunique");
    let mut rows = Vec::new();
    for (tname, t) in st.tables.iter() {
        if table.as_deref().map(|x| x != tname).unwrap_or(false) {
            continue;
        }
        let mut idxs: Vec<_> = t.meta.indexes.iter().filter(|i| !unique_only || i.unique).collect();
        idxs.sort_by(|a, b| (!a.unique, &a.name).cmp(&(!b.unique, &b.name)));
        for idx in idxs {
            for (i, c) in idx.columns.iter().enumerate() {
                rows.push(vec![
                    Value::Null,
                    s("public"),
                    s(tname),
                    Value::Bool(!idx.unique),
                    Value::Null,
                    s(&idx.name),
                    Value::I32(3),
                    Value::I32(i as i32 + 1),
                    s(c),
                    s("A"),
                    Value::F32(0.0),
                    Value::I32(0),
                    Value::Null,
                ]);
            }
        }
    }
    Rows {
        cols: cols(&[
            ("table_cat", Type::TEXT),
            ("table_schem", Type::NAME),
            ("table_name", Type::NAME),
            ("non_unique", Type::BOOL),
            ("index_qualifier", Type::TEXT),
            ("index_name", Type::NAME),
            ("type", Type::INT4),
            ("ordinal_position", Type::INT4),
            ("column_name", Type::TEXT),
            ("asc_or_desc", Type::TEXT),
            ("cardinality", Type::FLOAT4),
            ("pages", Type::INT4),
            ("filter_condition", Type::TEXT),
        ]),
        rows,
    }
}

fn foreign_keys() -> Rows {
    Rows {
        cols: cols(&[
            ("pktable_cat", Type::TEXT),
            ("pktable_schem", Type::NAME),
            ("pktable_name", Type::NAME),
            ("pkcolumn_name", Type::NAME),
            ("fktable_cat", Type::TEXT),
            ("fktable_schem", Type::NAME),
            ("fktable_name", Type::NAME),
            ("fkcolumn_name", Type::NAME),
            ("key_seq", Type::INT4),
            ("update_rule", Type::INT4),
            ("delete_rule", Type::INT4),
            ("fk_name", Type::NAME),
            ("pk_name", Type::NAME),
            ("deferrability", Type::INT4),
        ]),
        rows: vec![],
    }
}

fn setting(name: &str) -> Option<&'static str> {
    Some(match name {
        "max_index_keys" => "32",
        "max_identifier_length" => "63",
        "server_version" => "16.6",
        "server_version_num" => "160006",
        "standard_conforming_strings" => "on",
        "default_transaction_isolation" => "read committed",
        "transaction_isolation" => "read committed",
        "client_encoding" | "server_encoding" => "UTF8",
        "integer_datetimes" => "on",
        "timezone" | "TimeZone" => "UTC",
        "datestyle" | "DateStyle" => "ISO, MDY",
        "search_path" => "\"$user\", public",
        "max_connections" => "1000",
        _ => return None,
    })
}

pub fn show(name: &str) -> Rows {
    Rows { cols: vec![(name.to_owned(), Type::TEXT)], rows: vec![vec![s(setting(name).unwrap_or(""))]] }
}

fn one(col: &str, ty: Type, v: Value) -> Rows {
    Rows { cols: vec![(col.to_owned(), ty)], rows: vec![vec![v]] }
}

static SIMPLE: OnceLock<Vec<(Regex, &'static str)>> = OnceLock::new();

/// Recognise catalog/introspection queries. Returns None for ordinary SQL.
pub fn try_answer(sql: &str, st: &CatalogView, db: &str, user: &str) -> Option<Result<Rows, String>> {
    try_answer_params(sql, &[], st, db, user)
}

fn type_row(oid: u32, name: &str) -> Vec<Value> {
    vec![Value::Bool(false), s("b"), s(name), Value::U32(oid)]
}

const KNOWN_TYPES: &[&str] = &[
    "bool", "bytea", "name", "int8", "int2", "int4", "text", "oid", "json", "float4", "float8", "bpchar", "varchar",
    "date", "time", "timestamp", "timestamptz", "interval", "numeric", "uuid", "jsonb",
];

/// pgjdbc TypeInfoCache lookups (by oid or by name).
fn pg_type_lookup(sql: &str, params: &[Option<String>]) -> Rows {
    let cols = cols(&[("is_array", Type::BOOL), ("typtype", Type::TEXT), ("typname", Type::NAME), ("oid", Type::OID)]);
    let p0 = params.first().cloned().flatten();
    let mut rows = Vec::new();
    if sql.contains("pg_type.oid = $1") || sql.contains("t.oid = $1") {
        if let Some(oid) = p0.and_then(|p| p.parse::<u32>().ok()) {
            if let Some(n) = KNOWN_TYPES.iter().find(|n| type_oid(n) == oid) {
                rows.push(type_row(oid, n));
            } else if oid == 705 {
                rows.push(type_row(705, "unknown"));
            }
        }
    } else if let Some(name) = p0 {
        let n = name.trim_matches('"').to_lowercase();
        if KNOWN_TYPES.contains(&n.as_str()) {
            rows.push(type_row(type_oid(&n), &n));
        }
    } else {
        rows = KNOWN_TYPES.iter().map(|n| type_row(type_oid(n), n)).collect();
    }
    if sql.contains("SELECT pg_type.oid, typname") || sql.starts_with("SELECT t.oid") {
        // Shorter variants return only (oid, typname) in some order; keep 4 columns otherwise.
    }
    Rows { cols, rows }
}

pub fn try_answer_params(sql: &str, params: &[Option<String>], st: &CatalogView, db: &str, user: &str) -> Option<Result<Rows, String>> {
    let simple = SIMPLE.get_or_init(|| {
        [
            (r"(?is)^\s*select\s+(pg_catalog\.)?version\s*\(\s*\)\s*;?\s*$", "version"),
            (r"(?is)^\s*select\s+(pg_catalog\.)?current_schema\s*(\(\s*\))?\s*;?\s*$", "current_schema"),
            (r"(?is)^\s*select\s+(pg_catalog\.)?current_database\s*\(\s*\)\s*;?\s*$", "current_database"),
            (r"(?is)^\s*select\s+(current_user|session_user|user)\s*;?\s*$", "current_user"),
            (r"(?is)^\s*select\s+(pg_catalog\.)?pg_backend_pid\s*\(\s*\)\s*;?\s*$", "pg_backend_pid"),
        ]
        .into_iter()
        .map(|(r, n)| (Regex::new(r).unwrap(), n))
        .collect()
    });
    for (re, name) in simple {
        if re.is_match(sql) {
            return Some(Ok(match *name {
                "version" => one("version", Type::TEXT, s("PostgreSQL 16.6 (pgs3 S3-backed proxy)")),
                "current_schema" => one("current_schema", Type::NAME, s("public")),
                "current_database" => one("current_database", Type::NAME, s(db)),
                "current_user" => one("current_user", Type::NAME, s(user)),
                _ => one("pg_backend_pid", Type::INT4, Value::I32(std::process::id() as i32)),
            }));
        }
    }
    let lower = sql.to_ascii_lowercase();
    if Regex::new(r"(?is)^\s*select\s+datcollate\b.*\bfrom\s+(pg_catalog\.)?pg_database").unwrap().is_match(sql) {
        let wants_ctype = lower.contains("datctype");
        let mut cols = vec![("datcollate".to_owned(), Type::NAME)];
        let mut row = vec![s("en_US.utf8")];
        if wants_ctype {
            cols.push(("datctype".to_owned(), Type::NAME));
            row.push(s("en_US.utf8"));
        }
        return Some(Ok(Rows { cols, rows: vec![row] }));
    }
    if !lower.contains("pg_catalog") && !lower.contains("information_schema") && !lower.contains("pg_type") && !lower.contains("pg_database") {
        return None;
    }
    if let Some(rel) = capture(sql, r"(?i)select\s+reltuples\s+from\s+pg_catalog\.pg_class\s+where\s+relname\s*=\s*'([^']*)'") {
        let _ = rel;
        return Some(Ok(one("reltuples", Type::FLOAT4, Value::F32(0.0))));
    }
    if lower.contains("collation_name") && lower.contains("information_schema.columns") {
        return Some(Ok(one("collation_name", Type::TEXT, s("DEFAULT"))));
    }
    if lower.contains("from pg_catalog.pg_type") && lower.contains("typname") {
        return Some(Ok(pg_type_lookup(sql, params)));
    }
    if sql.contains("AS TABLE_CAT") && sql.contains("TABLE_TYPE") && sql.contains("pg_catalog.pg_class c") {
        return Some(Ok(get_tables(sql, st)));
    }
    if sql.contains("row_number() OVER (PARTITION BY a.attrelid ORDER BY a.attnum) AS attnum") {
        return Some(Ok(get_columns(sql, st)));
    }
    if sql.contains("result.KEY_SEQ") && sql.contains("i.indisprimary") {
        return Some(Ok(get_primary_keys(sql, st)));
    }
    if sql.contains("tmp.NON_UNIQUE") {
        return Some(Ok(get_index_info(sql, st)));
    }
    if sql.contains("AS PKTABLE_CAT") {
        return Some(Ok(foreign_keys()));
    }
    if let Some(name) = capture(sql, r"(?i)pg_catalog\.pg_settings\s+WHERE\s+name\s*=\s*'([^']*)'") {
        return Some(Ok(one("setting", Type::TEXT, setting(&name).map(s).unwrap_or(Value::Null))));
    }
    if lower.contains("pg_get_keywords") {
        return Some(Ok(one("string_agg", Type::TEXT, s(""))));
    }
    if sql.starts_with("SELECT c.oid, a.attnum, a.attname, c.relname, n.nspname") {
        // pgjdbc ResultSetMetaData lookup; we report no source columns.
        return Some(Ok(Rows {
            cols: cols(&[
                ("oid", Type::OID),
                ("attnum", Type::INT2),
                ("attname", Type::NAME),
                ("relname", Type::NAME),
                ("nspname", Type::NAME),
                ("nullable", Type::BOOL),
                ("autoinc", Type::BOOL),
            ]),
            rows: vec![],
        }));
    }
    Some(Err(format!("catalog query not supported by pgs3: {}", &sql[..sql.len().min(160)])))
}
