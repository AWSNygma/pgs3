mod catalog;
mod ddl;
mod objstore;
mod planner;
mod rowstore;
mod server;
mod session;
mod sql;
mod storage;

use std::sync::atomic::Ordering;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use gluesql_core::data::Value;
use pgwire::api::Type;
use tokio::net::TcpListener;

use crate::catalog::Rows;
use crate::rowstore::RowStore;
use crate::server::{Handlers, Shared};

fn env_or(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}

fn avg(us: &std::sync::atomic::AtomicU64, n: &std::sync::atomic::AtomicU64) -> String {
    let n = n.load(Ordering::Relaxed);
    if n == 0 { "0".into() } else { format!("{:.1}", us.load(Ordering::Relaxed) as f64 / n as f64 / 1000.0) }
}

pub fn stats_rows(rs: &RowStore) -> Rows {
    let s = &rs.stats;
    let c = &rs.store.counters;
    let l = |a: &std::sync::atomic::AtomicU64| a.load(Ordering::Relaxed).to_string();
    let commits = s.commits_single.load(Ordering::Relaxed) + s.commits_multi.load(Ordering::Relaxed);
    let avg_commit_ms = if commits > 0 { s.commit_us_total.load(Ordering::Relaxed) as f64 / commits as f64 / 1000.0 } else { 0.0 };
    let items: Vec<(&str, String)> = vec![
        ("proxy_id", rs.proxy_id.clone()),
        ("mode", "stateless (rows in S3)".into()),
        ("commits_single_row", l(&s.commits_single)),
        ("commits_multi_row", l(&s.commits_multi)),
        ("avg_commit_ms", format!("{avg_commit_ms:.2}")),
        ("row_reads", l(&s.reads)),
        ("table_scans", l(&s.scans)),
        ("index_probes", l(&s.index_probes)),
        ("row_locks", l(&s.locks)),
        ("lock_waits", l(&s.lock_waits)),
        ("lock_timeouts", l(&s.lock_timeouts)),
        ("commit_conflicts", l(&s.conflicts)),
        ("rollbacks", l(&s.rollbacks)),
        ("rollforwards", l(&s.rollforwards)),
        ("lease_aborts", l(&s.lease_aborts)),
        ("s3_put", l(&c.put)),
        ("s3_put_precondition_failed", l(&c.put_conflict)),
        ("s3_get", l(&c.get)),
        ("s3_list", l(&c.list)),
        ("s3_delete", l(&c.delete)),
        ("s3_avg_put_ms", avg(&c.put_us, &c.put)),
        ("s3_avg_get_ms", avg(&c.get_us, &c.get)),
        ("s3_avg_list_ms", avg(&c.list_us, &c.list)),
        ("s3_bytes_out", l(&c.bytes_out)),
        ("s3_bytes_in", l(&c.bytes_in)),
    ];
    Rows {
        cols: vec![("name".into(), Type::TEXT), ("value".into(), Type::TEXT)],
        rows: items.into_iter().map(|(k, v)| vec![Value::Str(k.into()), Value::Str(v)]).collect(),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    let bucket = std::env::var("PGS3_BUCKET").context("PGS3_BUCKET is required")?;
    let prefix = env_or("PGS3_PREFIX", "pgs3/db1");
    let listen = env_or("PGS3_LISTEN", "127.0.0.1:5433");
    let proxy_id = env_or("PGS3_PROXY_ID", &format!("proxy-{}", std::process::id()));
    let password = match std::env::var("PGS3_PASSWORD") {
        Ok(p) if !p.is_empty() => p,
        _ => bail!("PGS3_PASSWORD is required (clients authenticate with it)"),
    };

    let store = objstore::ObjStore::from_env(bucket.clone(), prefix.clone()).await?;
    let rs = Arc::new(RowStore::new(store, proxy_id.clone()));
    tracing::info!(%proxy_id, %bucket, %prefix, "stateless proxy ready (all table data in S3)");
    let shared = Arc::new(Shared { rs: rs.clone(), password });

    let listener = TcpListener::bind(&listen).await.with_context(|| format!("bind {listen}"))?;
    tracing::info!("listening on {listen}");
    loop {
        let (sock, addr) = listener.accept().await?;
        let _ = sock.set_nodelay(true);
        let handlers = Handlers::new(shared.clone());
        tokio::spawn(async move {
            if let Err(e) = pgwire::tokio::process_socket(sock, None, handlers).await {
                tracing::debug!("connection {addr} ended: {e}");
            }
        });
    }
}
