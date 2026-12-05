//! Postgres-dialect SQL preprocessing before GlueSQL sees it.

use std::ops::ControlFlow;
use std::str::FromStr;

use bigdecimal::BigDecimal;
use chrono::{NaiveDate, NaiveDateTime};
use sqlparser::ast::{
    CharacterLength, ColumnOption, ColumnOptionDef, CreateTable, DataType, ExactNumberInfo, Expr, Ident,
    ObjectName, Statement, TableConstraint, TimezoneInfo, Value as SqlValue,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, TokenWithLocation, Tokenizer};

use crate::engine::{IndexDef, PgCol, TableMeta};

const DIALECT: PostgreSqlDialect = PostgreSqlDialect {};

/// Tokenize, fold unquoted identifiers to lower case (Postgres semantics), and drop
/// `public.` schema qualifiers (everything lives in one schema).
fn normalize_tokens(sql: &str) -> Result<Vec<TokenWithLocation>, String> {
    let toks = Tokenizer::new(&DIALECT, sql).tokenize_with_location().map_err(|e| e.to_string())?;
    let mut out: Vec<TokenWithLocation> = Vec::with_capacity(toks.len());
    let mut i = 0;
    while i < toks.len() {
        let mut t = toks[i].clone();
        if let Token::Word(w) = &mut t.token {
            let is_public = w.value.eq_ignore_ascii_case("public") && (w.quote_style.is_none() || w.value == "public");
            if is_public && matches!(toks.get(i + 1).map(|t| &t.token), Some(Token::Period)) {
                i += 2;
                continue;
            }
            if w.quote_style.is_none() {
                w.value = w.value.to_lowercase();
            }
        }
        out.push(t);
        i += 1;
    }
    Ok(out)
}

pub fn parse(sql: &str) -> Result<Vec<Statement>, String> {
    let toks = normalize_tokens(sql)?;
    let mut stmts = Parser::new(&DIALECT).with_tokens_with_locations(toks).parse_statements().map_err(|e| e.to_string())?;
    for s in stmts.iter_mut() {
        rewrite_comma_joins(s);
        rewrite_intervals(s);
        strip_nulls_ordering(s);
    }
    Ok(stmts)
}

/// Postgres accepts `interval '-315 seconds'` (unit inside the string). GlueSQL wants the
/// unit as a keyword: rewrite to `INTERVAL '-315' SECOND`.
fn rewrite_intervals(stmt: &mut Statement) {
    use sqlparser::ast::{DateTimeField as F, Interval};
    let _ = sqlparser::ast::visit_expressions_mut(stmt, |e| {
        if let Expr::Interval(Interval { value, leading_field: None, last_field: None, .. }) = e {
            if let Expr::Value(SqlValue::SingleQuotedString(text)) = value.as_ref() {
                let parts: Vec<&str> = text.split_whitespace().collect();
                if parts.len() == 2 {
                    let unit = match parts[1].to_ascii_lowercase().trim_end_matches('s') {
                        "second" | "sec" => Some(F::Second),
                        "minute" | "min" => Some(F::Minute),
                        "hour" => Some(F::Hour),
                        "day" => Some(F::Day),
                        "month" | "mon" => Some(F::Month),
                        "year" => Some(F::Year),
                        _ => None,
                    };
                    if let Some(unit) = unit {
                        *e = Expr::Interval(Interval {
                            value: Box::new(Expr::Value(SqlValue::SingleQuotedString(parts[0].to_owned()))),
                            leading_field: Some(unit),
                            leading_precision: None,
                            last_field: None,
                            fractional_seconds_precision: None,
                        });
                    }
                }
            }
        }
        ControlFlow::<()>::Continue(())
    });
}

/// GlueSQL rejects NULLS FIRST/LAST. Drop it; Postgres's defaults (NULLS LAST for ASC,
/// NULLS FIRST for DESC) are what querydsl/Active Objects ask for in practice.
fn strip_nulls_ordering(stmt: &mut Statement) {
    struct V;
    impl sqlparser::ast::VisitorMut for V {
        type Break = ();
        fn pre_visit_query(&mut self, q: &mut sqlparser::ast::Query) -> ControlFlow<()> {
            if let Some(ob) = q.order_by.as_mut() {
                for e in ob.exprs.iter_mut() {
                    e.nulls_first = None;
                }
            }
            ControlFlow::Continue(())
        }
    }
    let _ = sqlparser::ast::VisitMut::visit(stmt, &mut V);
}

/// `FROM a, b WHERE ...` → `FROM a JOIN b ON TRUE WHERE ...` (GlueSQL lacks implicit joins).
fn rewrite_comma_joins(stmt: &mut Statement) {
    use sqlparser::ast::{Join, JoinConstraint, JoinOperator, SetExpr};
    fn fix_query(q: &mut sqlparser::ast::Query) {
        fix_set(&mut q.body);
    }
    fn fix_set(body: &mut SetExpr) {
        match body {
            SetExpr::Select(sel) => {
                if sel.from.len() > 1 {
                    let mut it = std::mem::take(&mut sel.from).into_iter();
                    let mut first = it.next().unwrap();
                    for t in it {
                        first.joins.push(Join {
                            relation: t.relation,
                            global: false,
                            join_operator: JoinOperator::Inner(JoinConstraint::On(Expr::Value(SqlValue::Boolean(true)))),
                        });
                        first.joins.extend(t.joins);
                    }
                    sel.from = vec![first];
                }
            }
            SetExpr::Query(q) => fix_query(q),
            SetExpr::SetOperation { left, right, .. } => {
                fix_set(left);
                fix_set(right);
            }
            _ => {}
        }
    }
    if let Statement::Query(q) = stmt {
        fix_query(q);
    }
}

/// Session statements sqlparser can't parse but that need no action from us.
pub fn session_noop(sql: &str) -> Option<&'static str> {
    let l = sql.trim_start().to_ascii_lowercase();
    if l.starts_with("set session characteristics") || l.starts_with("set local ") && l.contains("transaction") {
        return Some("SET");
    }
    if l.starts_with("reset ") {
        return Some("RESET");
    }
    None
}

pub fn is_cte_name(stmt: &Statement, name: &str) -> bool {
    match stmt {
        Statement::Query(q) => q.with.as_ref().map(|w| w.cte_tables.iter().any(|c| c.alias.name.value == name)).unwrap_or(false),
        _ => false,
    }
}

pub fn count_placeholders(sql: &str) -> usize {
    let Ok(toks) = Tokenizer::new(&DIALECT, sql).tokenize() else { return 0 };
    toks.iter()
        .filter_map(|t| match t {
            Token::Placeholder(p) => p.strip_prefix('$')?.parse::<usize>().ok(),
            _ => None,
        })
        .max()
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// Types

fn char_len(l: &Option<CharacterLength>) -> i32 {
    match l {
        Some(CharacterLength::IntegerLength { length, .. }) => *length as i32 + 4,
        _ => -1,
    }
}

fn pg(type_name: &str, typmod: i32) -> PgCol {
    PgCol { type_name: type_name.to_owned(), typmod, ..Default::default() }
}

/// Map a Postgres column type to (type GlueSQL understands, what we report to clients).
pub fn map_type(dt: &DataType) -> Result<(DataType, PgCol), String> {
    use DataType as D;
    Ok(match dt {
        D::Varchar(l) | D::CharacterVarying(l) | D::CharVarying(l) | D::Nvarchar(l) => (D::Text, pg("varchar", char_len(l))),
        D::Char(l) | D::Character(l) => (D::Text, pg("bpchar", char_len(l).max(5))),
        D::Text | D::String(_) | D::Clob(_) => (D::Text, pg("text", -1)),
        D::JSON => (D::Text, pg("json", -1)),
        D::JSONB => (D::Text, pg("jsonb", -1)),
        D::Numeric(info) | D::Decimal(info) | D::Dec(info) => match info {
            ExactNumberInfo::PrecisionAndScale(p, 0) | ExactNumberInfo::Precision(p) if *p <= 18 => {
                (D::Int64, pg("numeric", ((*p as i32) << 16) + 4))
            }
            ExactNumberInfo::PrecisionAndScale(p, s) => {
                (D::Decimal(ExactNumberInfo::None), pg("numeric", (((*p as i32) << 16) | *s as i32) + 4))
            }
            ExactNumberInfo::Precision(p) => (D::Decimal(ExactNumberInfo::None), pg("numeric", ((*p as i32) << 16) + 4)),
            ExactNumberInfo::None => (D::Decimal(ExactNumberInfo::None), pg("numeric", -1)),
        },
        D::SmallInt(_) | D::Int2(_) | D::Int16 => (D::Int16, pg("int2", -1)),
        D::Int(_) | D::Integer(_) | D::Int4(_) | D::Int32 | D::MediumInt(_) => (D::Int32, pg("int4", -1)),
        D::BigInt(_) | D::Int8(_) | D::Int64 => (D::Int64, pg("int8", -1)),
        D::Real | D::Float4 | D::Float32 => (D::Float32, pg("float4", -1)),
        D::Float8 | D::Float64 | D::Double | D::DoublePrecision | D::Float(_) => (D::Float64, pg("float8", -1)),
        D::Bool | D::Boolean => (D::Boolean, pg("bool", -1)),
        D::Bytea | D::Blob(_) | D::Binary(_) | D::Varbinary(_) => (D::Bytea, pg("bytea", -1)),
        D::Date => (D::Date, pg("date", -1)),
        D::Time(_, _) => (D::Time(None, TimezoneInfo::None), pg("time", -1)),
        D::Timestamp(_, tz) => {
            let name = if matches!(tz, TimezoneInfo::WithTimeZone | TimezoneInfo::Tz) { "timestamptz" } else { "timestamp" };
            (D::Timestamp(None, TimezoneInfo::None), pg(name, -1))
        }
        D::Uuid => (D::Uuid, pg("uuid", -1)),
        D::Interval => (D::Interval, pg("interval", -1)),
        D::Custom(name, _) => {
            let n = name.0.last().map(|i| i.value.to_lowercase()).unwrap_or_default();
            match n.as_str() {
                "serial" | "serial4" => (D::Int32, PgCol { serial_seq: Some(String::new()), ..pg("int4", -1) }),
                "bigserial" | "serial8" => (D::Int64, PgCol { serial_seq: Some(String::new()), ..pg("int8", -1) }),
                "smallserial" | "serial2" => (D::Int16, PgCol { serial_seq: Some(String::new()), ..pg("int2", -1) }),
                "oid" => (D::Int64, pg("oid", -1)),
                "timestamptz" => (D::Timestamp(None, TimezoneInfo::None), pg("timestamptz", -1)),
                "int2" => (D::Int16, pg("int2", -1)),
                "float4" => (D::Float32, pg("float4", -1)),
                "citext" | "name" => (D::Text, pg("text", -1)),
                other => return Err(format!("type \"{other}\" is not supported")),
            }
        }
        other => return Err(format!("type \"{other}\" is not supported")),
    })
}

pub fn ident_str(i: &Ident) -> String {
    i.value.clone()
}

pub fn object_last(n: &ObjectName) -> String {
    n.0.last().map(ident_str).unwrap_or_default()
}

/// Rewrite CREATE TABLE in place so GlueSQL accepts it, and return our metadata plus
/// any sequences that SERIAL columns need.
pub fn rewrite_create_table(ct: &mut CreateTable) -> Result<(TableMeta, Vec<String>), String> {
    let table = object_last(&ct.name);
    let mut meta = TableMeta::default();
    let mut seqs = Vec::new();

    // Table-level constraints first, so we know which column is the primary key.
    let mut single_pk: Option<String> = None;
    for c in &ct.constraints {
        match c {
            TableConstraint::PrimaryKey { name, columns, .. } => {
                let cols: Vec<String> = columns.iter().map(ident_str).collect();
                let iname = name.as_ref().map(ident_str).unwrap_or_else(|| format!("{table}_pkey"));
                if cols.len() == 1 {
                    single_pk = Some(cols[0].clone());
                }
                meta.indexes.push(IndexDef { name: iname, columns: cols, unique: true, primary: true });
            }
            TableConstraint::Unique { name, columns, .. } => {
                let cols: Vec<String> = columns.iter().map(ident_str).collect();
                let iname = name.as_ref().map(ident_str).unwrap_or_else(|| format!("{table}_{}_key", cols.join("_")));
                meta.indexes.push(IndexDef { name: iname, columns: cols, unique: true, primary: false });
            }
            _ => {} // FOREIGN KEY / CHECK: accepted, not enforced.
        }
    }
    ct.constraints.clear();

    for col in ct.columns.iter_mut() {
        let cname = ident_str(&col.name);
        let (gtype, mut pgcol) = map_type(&col.data_type)?;
        col.data_type = gtype;
        if pgcol.serial_seq.is_some() {
            let seq = format!("{table}_{cname}_seq");
            pgcol.default_sql = Some(format!("nextval('\"{seq}\"'::regclass)"));
            pgcol.serial_seq = Some(seq.clone());
            seqs.push(seq);
        }
        let mut kept: Vec<ColumnOptionDef> = Vec::new();
        for opt in col.options.drain(..) {
            match &opt.option {
                ColumnOption::Unique { is_primary: true, .. } => {
                    single_pk = Some(cname.clone());
                    meta.indexes.push(IndexDef {
                        name: opt.name.as_ref().map(ident_str).unwrap_or_else(|| format!("{table}_pkey")),
                        columns: vec![cname.clone()],
                        unique: true,
                        primary: true,
                    });
                }
                ColumnOption::Unique { is_primary: false, .. } => {
                    meta.indexes.push(IndexDef {
                        name: opt.name.as_ref().map(ident_str).unwrap_or_else(|| format!("{table}_{cname}_key")),
                        columns: vec![cname.clone()],
                        unique: true,
                        primary: false,
                    });
                }
                ColumnOption::Default(e) => {
                    pgcol.default_sql = Some(e.to_string());
                    kept.push(opt);
                }
                ColumnOption::Null | ColumnOption::NotNull => kept.push(opt),
                _ => {} // REFERENCES, CHECK, COLLATE, ...: accepted, not enforced.
            }
        }
        // SERIAL columns get their value from the proxy before GlueSQL runs.
        if pgcol.serial_seq.is_some() {
            kept.retain(|o| !matches!(o.option, ColumnOption::NotNull));
        }
        col.options = kept;
        meta.pg_cols.insert(cname, pgcol);
    }

    // Single-column PK becomes GlueSQL's native primary key (fast point lookups).
    // Unique constraints are enforced by the engine at commit time, across proxies.
    if let Some(pk) = &single_pk {
        if let Some(col) = ct.columns.iter_mut().find(|c| &ident_str(&c.name) == pk) {
            let serial = meta.pg_cols.get(pk).map(|p| p.serial_seq.is_some()).unwrap_or(false);
            if !serial {
                col.options.retain(|o| !matches!(o.option, ColumnOption::NotNull | ColumnOption::Null));
                col.options.push(ColumnOptionDef {
                    name: None,
                    option: ColumnOption::Unique { is_primary: true, characteristics: None },
                });
            }
        }
    }
    Ok((meta, seqs))
}

/// Rewrite data types used inside expressions (CAST(x AS VARCHAR(10)), x::numeric).
pub fn rewrite_expr_types(stmt: &mut Statement) {
    let _ = sqlparser::ast::visit_expressions_mut(stmt, |e| {
        if let Expr::Cast { data_type, .. } = e {
            if let Ok((g, _)) = map_type(data_type) {
                *data_type = g;
            }
        }
        ControlFlow::<()>::Continue(())
    });
}

// ---------------------------------------------------------------------------
// Parameters

#[derive(Clone, Debug)]
pub enum Param {
    Null,
    Bool(bool),
    Int(i64),
    Num(String),
    Float(f64),
    Text(String),
    Bytes(Vec<u8>),
    Ts(NaiveDateTime),
    Date(NaiveDate),
}

impl Param {
    pub fn to_expr(&self) -> Expr {
        match self {
            Param::Null => Expr::Value(SqlValue::Null),
            Param::Bool(b) => Expr::Value(SqlValue::Boolean(*b)),
            Param::Int(i) => Expr::Value(SqlValue::Number(BigDecimal::from(*i), false)),
            Param::Num(s) => match BigDecimal::from_str(s) {
                Ok(d) => Expr::Value(SqlValue::Number(d, false)),
                Err(_) => Expr::Value(SqlValue::SingleQuotedString(s.clone())),
            },
            Param::Float(f) => match BigDecimal::from_str(&format!("{f}")) {
                Ok(d) => Expr::Value(SqlValue::Number(d, false)),
                Err(_) => Expr::Value(SqlValue::Null),
            },
            Param::Text(s) => Expr::Value(SqlValue::SingleQuotedString(s.clone())),
            Param::Bytes(b) => Expr::Value(SqlValue::HexStringLiteral(hex::encode(b))),
            Param::Ts(t) => Expr::TypedString {
                data_type: DataType::Timestamp(None, TimezoneInfo::None),
                value: t.format("%Y-%m-%d %H:%M:%S%.6f").to_string(),
            },
            Param::Date(d) => Expr::TypedString { data_type: DataType::Date, value: d.format("%Y-%m-%d").to_string() },
        }
    }

}

impl Param {
    pub fn text(&self) -> Option<String> {
        match self {
            Param::Null => None,
            Param::Bool(b) => Some(b.to_string()),
            Param::Int(i) => Some(i.to_string()),
            Param::Num(s) | Param::Text(s) => Some(s.clone()),
            Param::Float(f) => Some(f.to_string()),
            Param::Bytes(b) => Some(format!("\\x{}", hex::encode(b))),
            Param::Ts(t) => Some(t.to_string()),
            Param::Date(d) => Some(d.to_string()),
        }
    }
}

/// Replace $n placeholders with literal expressions in the AST (never by string splicing).
pub fn bind_params(stmt: &mut Statement, params: &[Param]) -> Result<(), String> {
    let mut err = None;
    let _ = sqlparser::ast::visit_expressions_mut(stmt, |e| {
        if let Expr::Value(SqlValue::Placeholder(p)) = e {
            match p.strip_prefix('$').and_then(|n| n.parse::<usize>().ok()) {
                Some(n) if n >= 1 && n <= params.len() => *e = params[n - 1].to_expr(),
                _ => {
                    err = Some(format!("there is no parameter {p}"));
                    return ControlFlow::Break(());
                }
            }
        }
        ControlFlow::Continue(())
    });
    match err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// Parse timestamps as clients send them, e.g. "2024-05-01 10:00:00.123+02" (pgjdbc).
/// Values with an offset are converted to UTC; we store timestamps as UTC.
pub fn parse_pg_timestamp(s: &str) -> Option<NaiveDateTime> {
    let s = s.trim();
    let (body, off_secs) = split_offset(s)?;
    let body = body.trim_end_matches(" BC");
    let ts = NaiveDateTime::parse_from_str(body, "%Y-%m-%d %H:%M:%S%.f")
        .or_else(|_| NaiveDateTime::parse_from_str(body, "%Y-%m-%dT%H:%M:%S%.f"))
        .ok()?;
    Some(ts - chrono::Duration::seconds(off_secs as i64))
}

fn split_offset(s: &str) -> Option<(&str, i32)> {
    // Find a trailing [+-]HH[:MM[:SS]] after the time part.
    let tpos = s.find([' ', 'T'])?;
    let tail = &s[tpos..];
    if let Some(p) = tail.rfind(['+', '-']) {
        let off = &tail[p + 1..];
        let sign = if tail.as_bytes()[p] == b'-' { -1 } else { 1 };
        let parts: Vec<&str> = off.split(':').collect();
        if !parts.is_empty() && parts.iter().all(|x| !x.is_empty() && x.chars().all(|c| c.is_ascii_digit())) {
            let h: i32 = parts[0].get(..2).unwrap_or(parts[0]).parse().ok()?;
            let m: i32 = if parts[0].len() == 4 { parts[0][2..].parse().ok()? } else { parts.get(1).map(|x| x.parse().unwrap_or(0)).unwrap_or(0) };
            return Some((&s[..tpos + p], sign * (h * 3600 + m * 60)));
        }
    }
    if let Some(stripped) = s.strip_suffix('Z') {
        return Some((stripped, 0));
    }
    Some((s, 0))
}

pub fn looks_like_tz_timestamp(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() >= 22
        && b[4] == b'-'
        && b[7] == b'-'
        && (b[10] == b' ' || b[10] == b'T')
        && b[13] == b':'
        && s[19..].contains(['+', '-'])
}

fn utc_literal(e: &mut Expr) {
    if let Expr::Value(SqlValue::SingleQuotedString(s)) = e {
        if looks_like_tz_timestamp(s) {
            if let Some(t) = parse_pg_timestamp(s) {
                *s = t.format("%Y-%m-%d %H:%M:%S%.6f").to_string();
            }
        }
    }
}

fn expr_col(e: &Expr) -> Option<&str> {
    match e {
        Expr::Identifier(i) => Some(&i.value),
        Expr::CompoundIdentifier(v) => v.last().map(|i| i.value.as_str()),
        _ => None,
    }
}

/// Postgres coerces '2024-01-01 10:00:00+02' to timestamptz from context. GlueSQL can't
/// parse the offset, so convert such literals to UTC where the target is a timestamp column.
pub fn coerce_ts_literals(stmt: &mut Statement, is_ts_col: &dyn Fn(&str) -> bool) {
    use sqlparser::ast::{AssignmentTarget, BinaryOperator as B, SetExpr};
    match stmt {
        Statement::Insert(ins) => {
            let cols: Vec<String> = ins.columns.iter().map(ident_str).collect();
            if let Some(src) = ins.source.as_mut() {
                if let SetExpr::Values(v) = &mut *src.body {
                    for row in v.rows.iter_mut() {
                        for (i, e) in row.iter_mut().enumerate() {
                            if cols.get(i).map(|c| is_ts_col(c)).unwrap_or(false) {
                                utc_literal(e);
                            }
                        }
                    }
                }
            }
        }
        Statement::Update { assignments, .. } => {
            for a in assignments.iter_mut() {
                if let AssignmentTarget::ColumnName(n) = &a.target {
                    if is_ts_col(&object_last(n)) {
                        utc_literal(&mut a.value);
                    }
                }
            }
        }
        _ => {}
    }
    let _ = sqlparser::ast::visit_expressions_mut(stmt, |e| {
        match e {
            Expr::BinaryOp { left, op: B::Eq | B::NotEq | B::Lt | B::LtEq | B::Gt | B::GtEq, right } => {
                if expr_col(left).map(is_ts_col).unwrap_or(false) {
                    utc_literal(right);
                } else if expr_col(right).map(is_ts_col).unwrap_or(false) {
                    utc_literal(left);
                }
            }
            Expr::Between { expr, low, high, .. } if expr_col(expr).map(is_ts_col).unwrap_or(false) => {
                utc_literal(low);
                utc_literal(high);
            }
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
}

/// Map every table referenced by a statement to its schema-less name.
pub fn referenced_tables(stmt: &Statement) -> Vec<String> {
    let mut out = Vec::new();
    let _ = sqlparser::ast::visit_relations(stmt, |r| {
        let n = object_last(r);
        if !out.contains(&n) {
            out.push(n);
        }
        ControlFlow::<()>::Continue(())
    });
    out
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn folds_and_strips_schema() {
        let s = parse("SELECT ID FROM public.JiraIssue WHERE \"X\" = 1").unwrap();
        assert_eq!(s[0].to_string(), "SELECT id FROM jiraissue WHERE \"X\" = 1");
        let s = parse("select 1 from \"public\".\"AO_X\"").unwrap();
        assert_eq!(s[0].to_string(), "SELECT 1 FROM \"AO_X\"");
    }

    #[test]
    fn timestamps() {
        let t = parse_pg_timestamp("2024-05-01 10:00:00.123+02").unwrap();
        assert_eq!(t.to_string(), "2024-05-01 08:00:00.123");
        let t = parse_pg_timestamp("2024-05-01 10:00:00-05:30").unwrap();
        assert_eq!(t.to_string(), "2024-05-01 15:30:00");
        assert!(looks_like_tz_timestamp("2024-05-01 10:00:00.123+02"));
        assert!(!looks_like_tz_timestamp("hello world, this is text"));
    }
}
