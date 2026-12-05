//! Postgres wire protocol front end (pgwire) mapped onto `Session`.

use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use futures::{stream, Sink, SinkExt};
use gluesql_core::data::Value;
use pgwire::api::auth::cleartext::CleartextPasswordAuthStartupHandler;
use pgwire::api::auth::{AuthSource, DefaultServerParameterProvider, LoginInfo, Password, StartupHandler};
use pgwire::api::portal::Portal;
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{
    DataRowEncoder, DescribePortalResponse, DescribeStatementResponse, FieldFormat, FieldInfo, QueryResponse,
    Response, Tag,
};
use pgwire::api::stmt::{QueryParser, StoredStatement};
use pgwire::api::store::{Entry, PortalStore};
use pgwire::api::{ClientInfo, ClientPortalStore, PgWireServerHandlers, Type, DEFAULT_NAME};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::data::{DataRow, FieldDescription, NoData, ParameterDescription, RowDescription};
use pgwire::messages::extendedquery::{Describe, TARGET_TYPE_BYTE_STATEMENT};
use pgwire::messages::PgWireBackendMessage;
use pgwire::types::format::FormatOptions;
use postgres_types::FromSql;
use rust_decimal::Decimal;

use crate::catalog::Rows;
use crate::rowstore::RowStore;
use crate::session::{Output, PgErr, Session};
use crate::sql::{self, Param};

pub struct Shared {
    pub rs: Arc<RowStore>,
    pub password: String,
}

#[derive(Clone, Debug)]
pub struct Prepared {
    pub sql: Arc<String>,
}

#[derive(Debug, Default)]
pub struct PassParser;

#[async_trait]
impl QueryParser for PassParser {
    type Statement = Prepared;

    async fn parse_sql<C>(&self, _client: &C, sql: &str, _types: &[Option<Type>]) -> PgWireResult<Option<Prepared>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        Ok(Some(Prepared { sql: Arc::new(sql.to_owned()) }))
    }

    fn get_parameter_types(&self, _stmt: &Prepared) -> PgWireResult<Vec<Type>> {
        Ok(vec![])
    }

    fn get_result_schema(
        &self,
        _stmt: &Prepared,
        _f: Option<&pgwire::api::portal::Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        Ok(vec![])
    }
}

struct CachedResult {
    sql: Arc<String>,
    params: Vec<Option<Bytes>>,
    rows: Rows,
    tag: Option<&'static str>,
}

pub struct Conn {
    shared: Arc<Shared>,
    session: tokio::sync::Mutex<Option<Session>>,
    parser: Arc<PassParser>,
    /// Results computed during Describe(portal), handed to the following Execute.
    portal_cache: Mutex<HashMap<String, CachedResult>>,
    /// Column types promised to the client in Describe(statement), keyed by statement.
    stmt_cols: Mutex<HashMap<(String, Arc<String>), Vec<(String, Type)>>>,
}

fn pg_error(e: PgErr) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new("ERROR".to_owned(), e.code.to_owned(), e.msg)))
}

fn err_response(e: PgErr) -> Response {
    Response::Error(Box::new(ErrorInfo::new("ERROR".to_owned(), e.code.to_owned(), e.msg)))
}

impl Conn {
    async fn session<C: ClientInfo>(&self, client: &C) -> tokio::sync::MutexGuard<'_, Option<Session>> {
        let mut g = self.session.lock().await;
        if g.is_none() {
            let md = client.metadata();
            let user = md.get("user").cloned().unwrap_or_default();
            let db = md.get("database").cloned().unwrap_or_else(|| user.clone());
            *g = Some(Session::new(self.shared.rs.clone(), db, user));
        }
        g
    }
}

// ---------------------------------------------------------------------------
// Value encoding

fn as_i64(v: &Value) -> Option<i64> {
    Some(match v {
        Value::I8(x) => *x as i64,
        Value::I16(x) => *x as i64,
        Value::I32(x) => *x as i64,
        Value::I64(x) => *x,
        Value::I128(x) => i64::try_from(*x).ok()?,
        Value::U8(x) => *x as i64,
        Value::U16(x) => *x as i64,
        Value::U32(x) => *x as i64,
        Value::U64(x) => i64::try_from(*x).ok()?,
        Value::U128(x) => i64::try_from(*x).ok()?,
        Value::Decimal(d) => d.trunc().try_into().ok()?,
        Value::F32(f) => *f as i64,
        Value::F64(f) => *f as i64,
        Value::Bool(b) => *b as i64,
        Value::Str(s) => s.trim().parse().ok()?,
        _ => return None,
    })
}

fn as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::F32(f) => Some(*f as f64),
        Value::F64(f) => Some(*f),
        Value::Decimal(d) => d.to_string().parse().ok(),
        Value::Str(s) => s.trim().parse().ok(),
        other => as_i64(other).map(|i| i as f64),
    }
}

fn as_decimal(v: &Value) -> Option<Decimal> {
    match v {
        Value::Decimal(d) => Some(*d),
        Value::F32(f) => Decimal::try_from(*f).ok(),
        Value::F64(f) => Decimal::try_from(*f).ok(),
        Value::Str(s) => s.trim().parse().ok(),
        Value::I128(x) => Decimal::from_i128_with_scale(*x, 0).into(),
        Value::U64(x) => Some(Decimal::from(*x)),
        other => as_i64(other).map(Decimal::from),
    }
}

pub fn as_text(v: &Value) -> String {
    match v {
        Value::Str(s) => s.clone(),
        Value::Bool(b) => if *b { "t" } else { "f" }.to_owned(),
        Value::Timestamp(t) => t.format("%Y-%m-%d %H:%M:%S%.f").to_string(),
        Value::Date(d) => d.to_string(),
        Value::Time(t) => t.to_string(),
        Value::Uuid(u) => uuid::Uuid::from_u128(*u).to_string(),
        Value::Bytea(b) => format!("\\x{}", hex::encode(b)),
        Value::Decimal(d) => d.to_string(),
        Value::F32(f) => f.to_string(),
        Value::F64(f) => f.to_string(),
        Value::Null => String::new(),
        Value::Map(_) | Value::List(_) => serde_json::to_string(&gluesql_value_json(v)).unwrap_or_default(),
        other => as_i64(other).map(|i| i.to_string()).unwrap_or_else(|| format!("{other:?}")),
    }
}

fn gluesql_value_json(v: &Value) -> serde_json::Value {
    match v {
        Value::Map(m) => serde_json::Value::Object(m.iter().map(|(k, v)| (k.clone(), gluesql_value_json(v))).collect()),
        Value::List(l) => serde_json::Value::Array(l.iter().map(gluesql_value_json).collect()),
        Value::Null => serde_json::Value::Null,
        other => serde_json::Value::String(as_text(other)),
    }
}

fn as_ts(v: &Value) -> Option<NaiveDateTime> {
    match v {
        Value::Timestamp(t) => Some(*t),
        Value::Date(d) => d.and_hms_opt(0, 0, 0),
        Value::Str(s) => sql::parse_pg_timestamp(s),
        _ => None,
    }
}

fn encode_value(enc: &mut DataRowEncoder, v: &Value, ty: &Type, f: FieldFormat, o: &FormatOptions) -> PgWireResult<()> {
    match encode_typed(enc, v, ty, f, o) {
        Err(_) if f == FieldFormat::Text => enc.encode_field_with_type_and_format(&as_text(v), &Type::TEXT, f, o),
        r => r,
    }
}

fn encode_typed(enc: &mut DataRowEncoder, v: &Value, ty: &Type, f: FieldFormat, o: &FormatOptions) -> PgWireResult<()> {
    let bad = || PgWireError::ApiError(format!("cannot encode {v:?} as {ty}").into());
    if matches!(v, Value::Null) {
        return enc.encode_field_with_type_and_format(&None::<i32>, ty, f, o);
    }
    match *ty {
        Type::BOOL => {
            let b = match v {
                Value::Bool(b) => *b,
                Value::Str(s) => matches!(s.as_str(), "t" | "true" | "1" | "y" | "yes" | "on"),
                other => as_i64(other).ok_or_else(bad)? != 0,
            };
            enc.encode_field_with_type_and_format(&b, ty, f, o)
        }
        Type::INT2 => enc.encode_field_with_type_and_format(&(as_i64(v).ok_or_else(bad)? as i16), ty, f, o),
        Type::INT4 => enc.encode_field_with_type_and_format(&(as_i64(v).ok_or_else(bad)? as i32), ty, f, o),
        Type::INT8 => enc.encode_field_with_type_and_format(&as_i64(v).ok_or_else(bad)?, ty, f, o),
        Type::OID => enc.encode_field_with_type_and_format(&(as_i64(v).ok_or_else(bad)? as u32), ty, f, o),
        Type::FLOAT4 => enc.encode_field_with_type_and_format(&(as_f64(v).ok_or_else(bad)? as f32), ty, f, o),
        Type::FLOAT8 => enc.encode_field_with_type_and_format(&as_f64(v).ok_or_else(bad)?, ty, f, o),
        Type::NUMERIC => enc.encode_field_with_type_and_format(&as_decimal(v).ok_or_else(bad)?, ty, f, o),
        Type::BYTEA => {
            let b = match v {
                Value::Bytea(b) => b.clone(),
                other => as_text(other).into_bytes(),
            };
            enc.encode_field_with_type_and_format(&b, ty, f, o)
        }
        Type::DATE => {
            let d: NaiveDate = match v {
                Value::Date(d) => *d,
                other => as_ts(other).ok_or_else(bad)?.date(),
            };
            enc.encode_field_with_type_and_format(&d, ty, f, o)
        }
        Type::TIME => {
            let t: NaiveTime = match v {
                Value::Time(t) => *t,
                other => as_ts(other).ok_or_else(bad)?.time(),
            };
            enc.encode_field_with_type_and_format(&t, ty, f, o)
        }
        Type::TIMESTAMP => enc.encode_field_with_type_and_format(&as_ts(v).ok_or_else(bad)?, ty, f, o),
        Type::TIMESTAMPTZ => {
            let t = DateTime::<Utc>::from_naive_utc_and_offset(as_ts(v).ok_or_else(bad)?, Utc);
            enc.encode_field_with_type_and_format(&t, ty, f, o)
        }
        _ => enc.encode_field_with_type_and_format(&as_text(v), &Type::TEXT, f, o),
    }
}

fn tagged(resp: Response, tag: Option<&str>) -> Response {
    match (resp, tag) {
        (Response::Query(mut q), Some(t)) => {
            q.set_command_tag(t);
            Response::Query(q)
        }
        (r, _) => r,
    }
}

fn query_response(rows: Rows, fixed: Option<&Vec<(String, Type)>>, fmt: &dyn Fn(usize) -> FieldFormat) -> Response {
    let cols: Vec<(String, Type)> = match fixed {
        Some(f) if f.len() == rows.cols.len() => f.clone(),
        _ => rows.cols.clone(),
    };
    let fields: Vec<FieldInfo> =
        cols.iter().enumerate().map(|(i, (n, t))| FieldInfo::new(n.clone(), None, None, t.clone(), fmt(i))).collect();
    let fields = Arc::new(fields);
    let opts = FormatOptions::default();
    let mut out: Vec<PgWireResult<DataRow>> = Vec::with_capacity(rows.rows.len());
    for r in &rows.rows {
        let mut enc = DataRowEncoder::new(fields.clone());
        let mut res = Ok(());
        for (i, v) in r.iter().enumerate() {
            let (_, ty) = &cols[i];
            if let Err(e) = encode_value(&mut enc, v, ty, fmt(i), &opts) {
                res = Err(e);
                break;
            }
        }
        out.push(res.map(|_| enc.take_row()));
    }
    Response::Query(QueryResponse::new(fields, stream::iter(out)))
}

fn to_response(out: Output, fixed: Option<&Vec<(String, Type)>>, fmt: &dyn Fn(usize) -> FieldFormat) -> Response {
    match out {
        Output::Rows(r) => query_response(r, fixed, fmt),
        Output::RowsTag(r, tag) => tagged(query_response(r, fixed, fmt), Some(tag)),
        Output::Command { tag, rows } => {
            let mut t = Tag::new(&tag);
            if tag == "INSERT" {
                t = t.with_oid(0);
            }
            if let Some(n) = rows {
                t = t.with_rows(n);
            }
            Response::Execution(t)
        }
        Output::Begin => Response::TransactionStart(Tag::new("BEGIN")),
        Output::End(tag) => Response::TransactionEnd(Tag::new(tag)),
        Output::Empty => Response::EmptyQuery,
    }
}

// ---------------------------------------------------------------------------
// Parameters

fn decode_param(raw: &[u8], ty: &Type, binary: bool) -> Result<Param, PgErr> {
    let bad = |m: String| PgErr::new("22P02", m);
    if binary {
        let arr = |n: usize| -> Result<&[u8], PgErr> {
            if raw.len() == n { Ok(raw) } else { Err(bad(format!("bad binary length for {ty}"))) }
        };
        return Ok(match *ty {
            Type::INT2 => Param::Int(i16::from_be_bytes(arr(2)?.try_into().unwrap()) as i64),
            Type::INT4 => Param::Int(i32::from_be_bytes(arr(4)?.try_into().unwrap()) as i64),
            Type::OID => Param::Int(u32::from_be_bytes(arr(4)?.try_into().unwrap()) as i64),
            Type::INT8 => Param::Int(i64::from_be_bytes(arr(8)?.try_into().unwrap())),
            Type::FLOAT4 => Param::Float(f32::from_be_bytes(arr(4)?.try_into().unwrap()) as f64),
            Type::FLOAT8 => Param::Float(f64::from_be_bytes(arr(8)?.try_into().unwrap())),
            Type::BOOL => Param::Bool(arr(1)?[0] != 0),
            Type::BYTEA => Param::Bytes(raw.to_vec()),
            Type::NUMERIC => Param::Num(Decimal::from_sql(ty, raw).map_err(|e| bad(e.to_string()))?.to_string()),
            Type::TIMESTAMP | Type::TIMESTAMPTZ => {
                Param::Ts(NaiveDateTime::from_sql(&Type::TIMESTAMP, raw).map_err(|e| bad(e.to_string()))?)
            }
            Type::DATE => Param::Date(NaiveDate::from_sql(ty, raw).map_err(|e| bad(e.to_string()))?),
            Type::UUID => Param::Text(uuid::Uuid::from_slice(raw).map_err(|e| bad(e.to_string()))?.to_string()),
            _ => Param::Text(String::from_utf8(raw.to_vec()).map_err(|e| bad(e.to_string()))?),
        });
    }
    let s = std::str::from_utf8(raw).map_err(|e| bad(e.to_string()))?.to_owned();
    Ok(match *ty {
        Type::INT2 | Type::INT4 | Type::INT8 | Type::OID => match s.trim().parse::<i64>() {
            Ok(i) => Param::Int(i),
            Err(_) => Param::Num(s),
        },
        Type::FLOAT4 | Type::FLOAT8 => Param::Float(s.trim().parse().map_err(|_| bad(format!("invalid float: {s}")))?),
        Type::NUMERIC => Param::Num(s),
        Type::BOOL => Param::Bool(matches!(s.trim().to_lowercase().as_str(), "t" | "true" | "1" | "y" | "yes" | "on")),
        Type::BYTEA => match s.strip_prefix("\\x") {
            Some(h) => Param::Bytes(hex::decode(h).map_err(|e| bad(e.to_string()))?),
            None => Param::Bytes(s.into_bytes()),
        },
        Type::TIMESTAMP | Type::TIMESTAMPTZ => Param::Ts(sql::parse_pg_timestamp(&s).ok_or_else(|| bad(format!("invalid timestamp: {s}")))?),
        Type::DATE => Param::Date(NaiveDate::parse_from_str(s.trim(), "%Y-%m-%d").map_err(|e| bad(e.to_string()))?),
        // pgjdbc sends setTimestamp() values untyped; recognise them so they compare and
        // store as timestamps rather than strings.
        Type::UNKNOWN if sql::looks_like_tz_timestamp(&s) => match sql::parse_pg_timestamp(&s) {
            Some(t) => Param::Ts(t),
            None => Param::Text(s),
        },
        _ => Param::Text(s),
    })
}

fn decode_params(portal: &Portal<Prepared>) -> Result<Vec<Param>, PgErr> {
    let types = &portal.statement.parameter_types;
    (0..portal.parameter_len())
        .map(|i| match &portal.parameters[i] {
            None => Ok(Param::Null),
            Some(raw) => {
                let ty = types.get(i).cloned().flatten().unwrap_or(Type::UNKNOWN);
                decode_param(raw, &ty, portal.parameter_format.is_binary(i))
            }
        })
        .collect()
}

fn returns_rows(sql: &str) -> bool {
    if crate::catalog::try_answer(sql, &crate::catalog::CatalogView::default(), "", "").is_some() {
        return true;
    }
    use sqlparser::ast::Statement as S;
    match sql::parse(sql) {
        Ok(s) if s.len() == 1 => match &s[0] {
            S::Query(_) | S::ShowVariable { .. } => true,
            S::Insert(i) => i.returning.is_some(),
            S::Update { returning, .. } => returning.is_some(),
            S::Delete(d) => d.returning.is_some(),
            _ => false,
        },
        _ => false,
    }
}

// ---------------------------------------------------------------------------
// Handlers

#[async_trait]
impl SimpleQueryHandler for Conn {
    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let mut g = self.session(client).await;
        let sess = g.as_mut().unwrap();
        let results = sess.run(query, &[]).await;
        Ok(results
            .into_iter()
            .map(|r| match r {
                Ok(o) => to_response(o, None, &|_| FieldFormat::Text),
                Err(e) => err_response(e),
            })
            .collect())
    }
}

#[async_trait]
impl ExtendedQueryHandler for Conn {
    type Statement = Prepared;
    type QueryParser = PassParser;

    fn query_parser(&self) -> Arc<PassParser> {
        self.parser.clone()
    }

    /// Same as pgwire's default except a statement with parameters but no result
    /// columns gets NoData (as Postgres sends), not an empty RowDescription; pgjdbc
    /// treats the latter as "this statement returns a result set".
    async fn on_describe<C>(&self, client: &mut C, message: Describe) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Prepared>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if message.target_type != TARGET_TYPE_BYTE_STATEMENT {
            return self._on_describe(client, message).await;
        }
        let name = message.name.as_deref().unwrap_or(DEFAULT_NAME);
        let stmt = match client.portal_store().get_statement(name) {
            Some(Entry::Value(s)) => s,
            Some(Entry::Empty) => {
                client.send(PgWireBackendMessage::ParameterDescription(ParameterDescription::new(vec![]))).await?;
                client.send(PgWireBackendMessage::NoData(NoData::new())).await?;
                return Ok(());
            }
            None => return Err(PgWireError::StatementNotFound(name.to_owned())),
        };
        let resp = self.do_describe_statement(client, &stmt).await?;
        client
            .send(PgWireBackendMessage::ParameterDescription(ParameterDescription::new(
                resp.parameters.iter().map(|t| t.oid()).collect(),
            )))
            .await?;
        if resp.fields.is_empty() {
            client.send(PgWireBackendMessage::NoData(NoData::new())).await?;
        } else {
            let fields = resp.fields.iter().map(FieldDescription::from).collect();
            client.send(PgWireBackendMessage::RowDescription(RowDescription::new(fields))).await?;
        }
        Ok(())
    }

    async fn do_describe_statement<C>(
        &self,
        client: &mut C,
        target: &StoredStatement<Prepared>,
    ) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Prepared>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let sql = target.statement.sql.clone();
        let n = target.parameter_types.len().max(sql::count_placeholders(&sql));
        let params: Vec<Type> =
            (0..n).map(|i| target.parameter_types.get(i).cloned().flatten().unwrap_or(Type::UNKNOWN)).collect();
        let mut g = self.session(client).await;
        let cols = g.as_mut().unwrap().describe(&sql, n).await.map_err(pg_error)?;
        let fields = match cols {
            Some(cols) => {
                let f = cols.iter().map(|(n, t)| FieldInfo::new(n.clone(), None, None, t.clone(), FieldFormat::Text)).collect();
                self.stmt_cols.lock().unwrap().insert((target.id.clone(), sql), cols);
                f
            }
            None => vec![],
        };
        Ok(DescribeStatementResponse::new(params, fields))
    }

    async fn do_describe_portal<C>(&self, client: &mut C, portal: &Portal<Prepared>) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Prepared>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let sql = portal.statement.statement.sql.clone();
        if !returns_rows(&sql) {
            return Ok(DescribePortalResponse::new(vec![]));
        }
        // Run the query now so the row description matches the rows exactly, and hand
        // the result to the Execute that follows.
        let params = decode_params(portal).map_err(pg_error)?;
        let mut g = self.session(client).await;
        let mut res = g.as_mut().unwrap().run(&sql, &params).await;
        drop(g);
        let (rows, tag) = match res.pop() {
            Some(Ok(Output::Rows(r))) => (r, None),
            Some(Ok(Output::RowsTag(r, t))) => (r, Some(t)),
            Some(Err(e)) => return Err(pg_error(e)),
            _ => return Ok(DescribePortalResponse::new(vec![])),
        };
        let fixed = self.stmt_cols.lock().unwrap().get(&(portal.statement.id.clone(), sql.clone())).cloned();
        let cols = match fixed {
            Some(f) if f.len() == rows.cols.len() => f,
            _ => rows.cols.clone(),
        };
        let fields = cols
            .iter()
            .enumerate()
            .map(|(i, (n, t))| FieldInfo::new(n.clone(), None, None, t.clone(), portal.result_column_format.format_for(i)))
            .collect();
        self.portal_cache.lock().unwrap().insert(
            portal.name.clone(),
            CachedResult { sql, params: portal.parameters.clone(), rows: Rows { cols, rows: rows.rows }, tag },
        );
        Ok(DescribePortalResponse::new(fields))
    }

    async fn do_query<C>(&self, client: &mut C, portal: &Portal<Prepared>, _max_rows: usize) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Prepared>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let sql = portal.statement.statement.sql.clone();
        let fmt = |i: usize| portal.result_column_format.format_for(i);
        let cached = {
            let mut pc = self.portal_cache.lock().unwrap();
            match pc.remove(&portal.name) {
                Some(c) if c.sql == sql && c.params == portal.parameters => Some((c.rows, c.tag)),
                _ => None,
            }
        };
        if let Some((rows, tag)) = cached {
            return Ok(tagged(query_response(rows, None, &fmt), tag));
        }
        let params = decode_params(portal).map_err(pg_error)?;
        let mut g = self.session(client).await;
        let mut res = g.as_mut().unwrap().run(&sql, &params).await;
        drop(g);
        if res.len() > 1 {
            return Err(pg_error(PgErr::new("42601", "cannot insert multiple commands into a prepared statement")));
        }
        let fixed = self.stmt_cols.lock().unwrap().get(&(portal.statement.id.clone(), sql.clone())).cloned();
        match res.pop() {
            Some(Ok(o)) => Ok(to_response(o, fixed.as_ref(), &fmt)),
            Some(Err(e)) => Err(pg_error(e)),
            None => Ok(Response::EmptyQuery),
        }
    }
}

// ---------------------------------------------------------------------------
// Startup / auth

#[derive(Debug)]
pub struct EnvPassword(pub String);

#[async_trait]
impl AuthSource for EnvPassword {
    async fn get_password(&self, _login: &LoginInfo) -> PgWireResult<Password> {
        Ok(Password::new(None, self.0.as_bytes().to_vec()))
    }
}

pub struct Handlers {
    pub conn: Arc<Conn>,
    pub shared: Arc<Shared>,
}

impl Handlers {
    pub fn new(shared: Arc<Shared>) -> Self {
        let conn = Arc::new(Conn {
            shared: shared.clone(),
            session: tokio::sync::Mutex::new(None),
            parser: Arc::new(PassParser),
            portal_cache: Mutex::new(HashMap::new()),
            stmt_cols: Mutex::new(HashMap::new()),
        });
        Self { conn, shared }
    }
}

impl PgWireServerHandlers for Handlers {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.conn.clone()
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        self.conn.clone()
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        let mut params = DefaultServerParameterProvider::default();
        params.server_version = "16.6".to_owned();
        params.is_superuser = false;
        Arc::new(CleartextPasswordAuthStartupHandler::new(EnvPassword(self.shared.password.clone()), params))
    }
}
