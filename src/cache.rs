use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use dashmap::DashMap;

/// Minimal async KV cache used for code → link lookups.
///
/// Two implementations: Redis (production) and in-memory (tests, Redis-less
/// deploys). Both are cache-aside only — a missing key is a normal event, the
/// caller resolves from Postgres and calls `set`.
#[async_trait::async_trait]
pub trait KvCache: Send + Sync + 'static {
    async fn get(&self, key: &str) -> anyhow::Result<Option<String>>;
    async fn set(&self, key: &str, value: &str, ttl: Duration) -> anyhow::Result<()>;
    /// Best-effort invalidation (used on link deletion in future).
    #[allow(dead_code)]
    async fn del(&self, key: &str) -> anyhow::Result<()>;
}

#[async_trait::async_trait]
impl KvCache for redis::aio::ConnectionManager {
    async fn get(&self, key: &str) -> anyhow::Result<Option<String>> {
        let mut conn = self.clone();
        let v: Option<String> = redis::cmd("GET")
            .arg(key)
            .query_async(&mut conn)
            .await
            .map_err(|e| anyhow::anyhow!("redis GET: {e}"))?;
        Ok(v)
    }

    async fn set(&self, key: &str, value: &str, ttl: Duration) -> anyhow::Result<()> {
        let mut conn = self.clone();
        let ms = ttl.as_millis().min(i64::MAX as u128) as i64;
        redis::cmd("PSETEX")
            .arg(key)
            .arg(ms)
            .arg(value)
            .query_async::<()>(&mut conn)
            .await
            .map_err(|e| anyhow::anyhow!("redis PSETEX: {e}"))?;
        Ok(())
    }

    async fn del(&self, key: &str) -> anyhow::Result<()> {
        let mut conn = self.clone();
        redis::cmd("DEL")
            .arg(key)
            .query_async::<()>(&mut conn)
            .await
            .map_err(|e| anyhow::anyhow!("redis DEL: {e}"))?;
        Ok(())
    }
}

/// In-memory TTL cache. Entries are lazily expired on read; a background
/// sweeper is unnecessary at the intended cardinality (only cached codes
/// occupy memory, each entry is ~one URL).
#[derive(Default)]
pub struct MemoryCache {
    map: DashMap<String, (String, Instant)>,
}

impl MemoryCache {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
}

#[async_trait::async_trait]
impl KvCache for MemoryCache {
    async fn get(&self, key: &str) -> anyhow::Result<Option<String>> {
        match self.map.get(key) {
            Some(entry) if entry.value().1 > Instant::now() => Ok(Some(entry.value().0.clone())),
            Some(entry) => {
                let expired = entry.key().clone();
                drop(entry);
                self.map.remove(&expired);
                Ok(None)
            }
            None => Ok(None),
        }
    }

    async fn set(&self, key: &str, value: &str, ttl: Duration) -> anyhow::Result<()> {
        self.map
            .insert(key.to_string(), (value.to_string(), Instant::now() + ttl));
        Ok(())
    }

    async fn del(&self, key: &str) -> anyhow::Result<()> {
        self.map.remove(key);
        Ok(())
    }
}

/// Depth gauge for the pipeline spill queue (populated by the worker).
#[derive(Default)]
pub struct SpillDepth(pub Mutex<u64>);

impl SpillDepth {
    #[allow(dead_code)]
    pub fn get(&self) -> u64 {
        *self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn set(&self, v: u64) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = v;
    }
}
