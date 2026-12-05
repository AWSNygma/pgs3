//! Thin wrapper over S3 with the three primitives the engine needs:
//! create-if-absent (the commit CAS), plain GET, and ordered LIST.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::Client;

#[derive(Debug, PartialEq, Eq)]
pub enum PutOutcome {
    Created,
    /// Object already exists (HTTP 412). Someone else won this version.
    AlreadyExists,
    /// Concurrent conditional write in flight on the same key (HTTP 409). Retryable.
    Conflict,
}

#[derive(Default, Debug)]
pub struct Counters {
    pub put: AtomicU64,
    pub put_conflict: AtomicU64,
    pub get: AtomicU64,
    pub list: AtomicU64,
    pub bytes_out: AtomicU64,
    pub bytes_in: AtomicU64,
    pub delete: AtomicU64,
    pub put_us: AtomicU64,
    pub get_us: AtomicU64,
    pub list_us: AtomicU64,
}

pub struct ObjStore {
    client: Client,
    bucket: String,
    prefix: String,
    sim_latency: Option<Duration>,
    pub counters: Counters,
}

impl ObjStore {
    pub async fn from_env(bucket: String, prefix: String) -> Result<Self> {
        let sdk = aws_config::load_from_env().await;
        let mut b = aws_sdk_s3::config::Builder::from(&sdk);
        if let Ok(ep) = std::env::var("PGS3_S3_ENDPOINT") {
            b = b.endpoint_url(ep).force_path_style(true);
        }
        let sim_latency = std::env::var("PGS3_SIM_LATENCY_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|v| *v > 0)
            .map(Duration::from_millis);
        Ok(Self {
            client: Client::from_conf(b.build()),
            bucket,
            prefix: prefix.trim_end_matches('/').to_owned(),
            sim_latency,
            counters: Counters::default(),
        })
    }

    fn full(&self, key: &str) -> String {
        if self.prefix.is_empty() {
            key.to_owned()
        } else {
            format!("{}/{}", self.prefix, key)
        }
    }

    async fn delay(&self) {
        if let Some(d) = self.sim_latency {
            tokio::time::sleep(d).await;
        }
    }

    /// PUT with `If-None-Match: *`. This is the only primitive used for commits.
    pub async fn put_if_absent(&self, key: &str, body: Vec<u8>) -> Result<PutOutcome> {
        self.delay().await;
        let _t = Slow::new("put_if_absent", key, &self.counters.put_us);
        self.counters.put.fetch_add(1, Ordering::Relaxed);
        self.counters.bytes_out.fetch_add(body.len() as u64, Ordering::Relaxed);
        let res = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(self.full(key))
            .if_none_match("*")
            .body(ByteStream::from(body))
            .send()
            .await;
        match res {
            Ok(_) => Ok(PutOutcome::Created),
            Err(e) => {
                let status = e.raw_response().map(|r| r.status().as_u16());
                match status {
                    Some(412) => {
                        self.counters.put_conflict.fetch_add(1, Ordering::Relaxed);
                        Ok(PutOutcome::AlreadyExists)
                    }
                    Some(409) => {
                        self.counters.put_conflict.fetch_add(1, Ordering::Relaxed);
                        Ok(PutOutcome::Conflict)
                    }
                    _ => Err(anyhow::Error::new(e).context(format!("put_if_absent {key}"))),
                }
            }
        }
    }

    /// Unconditional PUT, used only for idempotent data (checkpoint files, hints).
    pub async fn put(&self, key: &str, body: Vec<u8>) -> Result<()> {
        self.delay().await;
        self.counters.put.fetch_add(1, Ordering::Relaxed);
        self.counters.bytes_out.fetch_add(body.len() as u64, Ordering::Relaxed);
        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(self.full(key))
            .body(ByteStream::from(body))
            .send()
            .await
            .with_context(|| format!("put {key}"))?;
        Ok(())
    }

    pub async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        self.delay().await;
        let _t = Slow::new("get", key, &self.counters.get_us);
        self.counters.get.fetch_add(1, Ordering::Relaxed);
        let res = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(self.full(key))
            .send()
            .await;
        match res {
            Ok(out) => {
                let bytes = out.body.collect().await.context("read body")?.into_bytes().to_vec();
                self.counters.bytes_in.fetch_add(bytes.len() as u64, Ordering::Relaxed);
                Ok(Some(bytes))
            }
            Err(e) => {
                if e.raw_response().map(|r| r.status().as_u16()) == Some(404) {
                    Ok(None)
                } else {
                    Err(anyhow::Error::new(e).context(format!("get {key}")))
                }
            }
        }
    }

    /// List keys under `dir/` that sort after `start_after` (both relative to prefix).
    pub async fn list_after(&self, dir: &str, start_after: Option<&str>) -> Result<Vec<String>> {
        let full_dir = self.full(dir);
        let strip = if self.prefix.is_empty() { 0 } else { self.prefix.len() + 1 };
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        loop {
            self.delay().await;
            let _t = Slow::new("list", dir, &self.counters.list_us);
            self.counters.list.fetch_add(1, Ordering::Relaxed);
            let mut req = self.client.list_objects_v2().bucket(&self.bucket).prefix(&full_dir);
            if let Some(t) = &token {
                req = req.continuation_token(t);
            } else if let Some(sa) = start_after {
                req = req.start_after(self.full(sa));
            }
            let resp = req.send().await.with_context(|| format!("list {dir}"))?;
            for obj in resp.contents() {
                if let Some(k) = obj.key() {
                    out.push(k[strip..].to_owned());
                }
            }
            match resp.next_continuation_token() {
                Some(t) if resp.is_truncated() == Some(true) => token = Some(t.to_owned()),
                _ => break,
            }
        }
        Ok(out)
    }
}

/// Write precondition for `put_cond`.
#[derive(Debug, Clone)]
pub enum Cond {
    /// Only if the key does not exist.
    Absent,
    /// Only if the object's current ETag equals this one.
    Etag(String),
}

impl ObjStore {
    /// GET returning the body and its ETag (the version token for `Cond::Etag`).
    pub async fn get_versioned(&self, key: &str) -> Result<Option<(Vec<u8>, String)>> {
        self.delay().await;
        let _t = Slow::new("get", key, &self.counters.get_us);
        self.counters.get.fetch_add(1, Ordering::Relaxed);
        match self.client.get_object().bucket(&self.bucket).key(self.full(key)).send().await {
            Ok(out) => {
                let etag = out.e_tag().unwrap_or_default().to_owned();
                let bytes = out.body.collect().await.context("read body")?.into_bytes().to_vec();
                self.counters.bytes_in.fetch_add(bytes.len() as u64, Ordering::Relaxed);
                Ok(Some((bytes, etag)))
            }
            Err(e) if e.raw_response().map(|r| r.status().as_u16()) == Some(404) => Ok(None),
            Err(e) => Err(anyhow::Error::new(e).context(format!("get {key}"))),
        }
    }

    /// Conditional PUT. Returns the new ETag, or None if the precondition failed
    /// (another writer got there first).
    pub async fn put_cond(&self, key: &str, body: Vec<u8>, cond: Cond) -> Result<Option<String>> {
        self.delay().await;
        let _t = Slow::new("put_cond", key, &self.counters.put_us);
        self.counters.put.fetch_add(1, Ordering::Relaxed);
        self.counters.bytes_out.fetch_add(body.len() as u64, Ordering::Relaxed);
        let mut req = self.client.put_object().bucket(&self.bucket).key(self.full(key)).body(ByteStream::from(body));
        req = match &cond {
            Cond::Absent => req.if_none_match("*"),
            Cond::Etag(e) => req.if_match(e),
        };
        match req.send().await {
            Ok(out) => Ok(Some(out.e_tag().unwrap_or_default().to_owned())),
            Err(e) => match e.raw_response().map(|r| r.status().as_u16()) {
                Some(412) | Some(409) | Some(404) => {
                    self.counters.put_conflict.fetch_add(1, Ordering::Relaxed);
                    Ok(None)
                }
                _ => Err(anyhow::Error::new(e).context(format!("put_cond {key}"))),
            },
        }
    }

    /// Unconditional PUT returning the ETag.
    pub async fn put_etag(&self, key: &str, body: Vec<u8>) -> Result<String> {
        self.delay().await;
        let _t = Slow::new("put", key, &self.counters.put_us);
        self.counters.put.fetch_add(1, Ordering::Relaxed);
        self.counters.bytes_out.fetch_add(body.len() as u64, Ordering::Relaxed);
        let out = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(self.full(key))
            .body(ByteStream::from(body))
            .send()
            .await
            .with_context(|| format!("put {key}"))?;
        Ok(out.e_tag().unwrap_or_default().to_owned())
    }

    pub async fn delete(&self, key: &str) -> Result<()> {
        self.delay().await;
        self.counters.delete.fetch_add(1, Ordering::Relaxed);
        self.client
            .delete_object()
            .bucket(&self.bucket)
            .key(self.full(key))
            .send()
            .await
            .with_context(|| format!("delete {key}"))?;
        Ok(())
    }

    /// All keys under `prefix` (relative to the store prefix), in key order.
    pub async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        let full = self.full(prefix);
        let strip = if self.prefix.is_empty() { 0 } else { self.prefix.len() + 1 };
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        loop {
            self.delay().await;
            let _t = Slow::new("list", prefix, &self.counters.list_us);
            self.counters.list.fetch_add(1, Ordering::Relaxed);
            let mut req = self.client.list_objects_v2().bucket(&self.bucket).prefix(&full);
            if let Some(t) = &token {
                req = req.continuation_token(t);
            }
            let resp = req.send().await.with_context(|| format!("list {prefix}"))?;
            for obj in resp.contents() {
                if let Some(k) = obj.key() {
                    out.push(k[strip..].to_owned());
                }
            }
            match resp.next_continuation_token() {
                Some(t) if resp.is_truncated() == Some(true) => token = Some(t.to_owned()),
                _ => break,
            }
        }
        Ok(out)
    }
}

/// Logs S3 calls slower than 250 ms (to tell storage latency apart from our own).
struct Slow<'a> {
    op: &'static str,
    key: &'a str,
    total: &'a AtomicU64,
    start: std::time::Instant,
}

impl<'a> Slow<'a> {
    fn new(op: &'static str, key: &'a str, total: &'a AtomicU64) -> Self {
        Self { op, key, total, start: std::time::Instant::now() }
    }
}

impl Drop for Slow<'_> {
    fn drop(&mut self) {
        self.total.fetch_add(self.start.elapsed().as_micros() as u64, Ordering::Relaxed);
        let ms = self.start.elapsed().as_millis();
        if ms >= 250 {
            tracing::warn!(op = self.op, key = self.key, ms, "slow S3 request");
        }
    }
}
