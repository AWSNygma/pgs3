mod catalog;
mod engine;
mod objstore;
mod server;
mod session;
mod sql;
mod storage;

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use gluesql_core::data::Value;
use pgwire::api::Type;
use tokio::net::TcpListener;

use crate::catalog::Rows;
use crate::engine::Engine;
use crate::server::{Handlers, Shared};

fn env_or(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}

fn avg(us: &std::sync::atomic::AtomicU64, n: &std::sync::atomic::AtomicU64) -> String {
    let n = n.load(Ordering::Relaxed);
    if n == 0 { "0".into() } else { format!("{:.1}", us.load(Ordering::Relaxed) as f64 / n as f64 / 1000.0) }
}

pub fn stats_rows(e: &Engine) -> Rows {
    let s = &e.stats;
    let c = &e.store.counters;
    let commits = s.commits.load(Ordering::Relaxed);
    let avg_commit_ms = if commits > 0 { s.commit_us_total.load(Ordering::Relaxed) as f64 / commits as f64 / 1000.0 } else { 0.0 };
    let items: Vec<(&str, String)> = vec![
        ("proxy_id", e.proxy_id.clone()),
        ("version", e.snapshot().version.to_string()),
        ("tables", e.snapshot().tables.len().to_string()),
        ("commits", commits.to_string()),
        ("log_entries_written", s.batches.load(Ordering::Relaxed).to_string()),
        ("commit_attempts", s.commit_attempts.load(Ordering::Relaxed).to_string()),
        ("ambiguous_puts_resolved", s.ambiguous_resolved.load(Ordering::Relaxed).to_string()),
        ("rebases", s.rebases.load(Ordering::Relaxed).to_string()),
        ("aborts_conflict", s.aborts_conflict.load(Ordering::Relaxed).to_string()),
        ("aborts_unique", s.aborts_unique.load(Ordering::Relaxed).to_string()),
        ("lock_waits", e.locks.waits.load(Ordering::Relaxed).to_string()),
        ("deadlocks", e.locks.deadlocks.load(Ordering::Relaxed).to_string()),
        ("avg_commit_ms", format!("{avg_commit_ms:.2}")),
        ("max_commit_ms", format!("{:.2}", s.commit_us_max.load(Ordering::Relaxed) as f64 / 1000.0)),
        ("refreshes", s.refreshes.load(Ordering::Relaxed).to_string()),
        ("refreshes_coalesced", s.refreshes_coalesced.load(Ordering::Relaxed).to_string()),
        ("entries_applied", s.entries_applied.load(Ordering::Relaxed).to_string()),
        ("checkpoints", s.checkpoints.load(Ordering::Relaxed).to_string()),
        ("s3_put", c.put.load(Ordering::Relaxed).to_string()),
        ("s3_put_precondition_failed", c.put_conflict.load(Ordering::Relaxed).to_string()),
        ("s3_get", c.get.load(Ordering::Relaxed).to_string()),
        ("s3_list", c.list.load(Ordering::Relaxed).to_string()),
        ("s3_avg_put_ms", avg(&c.put_us, &c.put)),
        ("s3_avg_get_ms", avg(&c.get_us, &c.get)),
        ("s3_avg_list_ms", avg(&c.list_us, &c.list)),
        ("s3_bytes_out", c.bytes_out.load(Ordering::Relaxed).to_string()),
        ("s3_bytes_in", c.bytes_in.load(Ordering::Relaxed).to_string()),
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
    let checkpoint_every: u64 = env_or("PGS3_CHECKPOINT_EVERY", "500").parse()?;
    let freshness = Duration::from_millis(env_or("PGS3_FRESHNESS_MS", "0").parse()?);
    let password = match std::env::var("PGS3_PASSWORD") {
        Ok(p) if !p.is_empty() => p,
        _ => bail!("PGS3_PASSWORD is required (clients authenticate with it)"),
    };

    let store = objstore::ObjStore::from_env(bucket.clone(), prefix.clone()).await?;
    let engine = Engine::open(store, proxy_id.clone(), checkpoint_every, freshness).await?;
    tracing::info!(%proxy_id, %bucket, %prefix, version = engine.snapshot().version, "engine ready");

    let shared = Arc::new(Shared { engine: engine.clone(), password });

    {
        let engine = engine.clone();
        tokio::spawn(async move {
            let mut last = 0;
            loop {
                tokio::time::sleep(Duration::from_secs(15)).await;
                let commits = engine.stats.commits.load(Ordering::Relaxed);
                if commits != last {
                    last = commits;
                    let r = stats_rows(&engine);
                    let line: Vec<String> = r.rows.iter().map(|r| format!("{}={}", server::as_text(&r[0]), server::as_text(&r[1]))).collect();
                    tracing::info!("stats {}", line.join(" "));
                }
            }
        });
    }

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
