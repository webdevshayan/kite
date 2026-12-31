//! Token-bucket rate limiting per API key.
//!
//! Redis implementation uses one small Lua script so the whole
//! read-refill-decide-write is atomic; the in-memory implementation backs
//! tests and Redis-less deployments.

use std::sync::{Arc, Mutex};
use std::time::Instant;

use dashmap::DashMap;
use redis::aio::ConnectionManager;

#[async_trait::async_trait]
pub trait RateLimiter: Send + Sync + 'static {
    /// One request attempt against a bucket. Returns `true` when allowed.
    async fn allow(&self, bucket: &str, capacity: u32, refill_per_sec: f64)
        -> anyhow::Result<bool>;
}

pub struct Bucket {
    tokens: f64,
    last: Instant,
}

/// Property-test helper: a bucket pre-filled to capacity.
#[allow(dead_code)]
pub fn test_bucket(capacity: u32) -> Bucket {
    Bucket {
        tokens: capacity as f64,
        last: Instant::now(),
    }
}

#[derive(Default)]
pub struct MemoryLimiter {
    buckets: DashMap<String, Arc<Mutex<Bucket>>>,
}

impl MemoryLimiter {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Pure token-bucket step, separated from `Instant::now()` so property
    /// tests can drive it with logical time. Returns (allowed, tokens_after).
    pub fn advance(
        b: &mut Bucket,
        capacity: u32,
        refill_per_sec: f64,
        now: Instant,
    ) -> (bool, f64) {
        let elapsed = now.duration_since(b.last).as_secs_f64();
        b.tokens = (b.tokens + elapsed * refill_per_sec).min(capacity as f64);
        b.last = now;
        if b.tokens >= 1.0 {
            b.tokens -= 1.0;
            (true, b.tokens)
        } else {
            (false, b.tokens)
        }
    }
}

#[async_trait::async_trait]
impl RateLimiter for MemoryLimiter {
    async fn allow(
        &self,
        bucket: &str,
        capacity: u32,
        refill_per_sec: f64,
    ) -> anyhow::Result<bool> {
        let entry = self
            .buckets
            .entry(bucket.to_string())
            .or_insert_with(|| {
                Arc::new(Mutex::new(Bucket {
                    tokens: capacity as f64,
                    last: Instant::now(),
                }))
            })
            .clone();
        let mut b = entry.lock().unwrap_or_else(|e| e.into_inner());
        let (allowed, _) = Self::advance(&mut b, capacity, refill_per_sec, Instant::now());
        Ok(allowed)
    }
}

/// Atomic token bucket in Redis:
///   KEYS[1] bucket key, ARGV[1] capacity, ARGV[2] refill/sec, ARGV[3] ttl_ms
/// Uses the server clock (redis.call('TIME')) so several Kite processes share
/// one bucket consistently.
const BUCKET_LUA: &str = r#"
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + tonumber(t[2]) / 1000
local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts = tonumber(state[2])
if tokens == nil or ts == nil then
    tokens = tonumber(ARGV[1])
    ts = now
end
local capacity = tonumber(ARGV[1])
local refill = tonumber(ARGV[2])
local elapsed = math.max(0, now - ts)
tokens = math.min(capacity, tokens + elapsed * refill / 1000)
local allowed = 0
if tokens >= 1 then
    tokens = tokens - 1
    allowed = 1
end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[3]))
return {allowed, tostring(tokens)}
"#;

#[derive(Clone)]
pub struct RedisLimiter {
    conn: ConnectionManager,
}

impl RedisLimiter {
    pub fn new(conn: ConnectionManager) -> Arc<Self> {
        Arc::new(Self { conn })
    }
}

#[async_trait::async_trait]
impl RateLimiter for RedisLimiter {
    async fn allow(
        &self,
        bucket: &str,
        capacity: u32,
        refill_per_sec: f64,
    ) -> anyhow::Result<bool> {
        let mut conn = self.conn.clone();
        let ttl_ms = ((capacity as f64 / refill_per_sec.max(0.001)) * 2.0 * 1000.0) as i64;
        let script = redis::Script::new(BUCKET_LUA);
        let result: (i64, String) = script
            .key(bucket)
            .arg(capacity)
            .arg(refill_per_sec)
            .arg(ttl_ms)
            .invoke_async(&mut conn)
            .await
            .map_err(|e| anyhow::anyhow!("rate limiter EVAL: {e}"))?;
        Ok(result.0 == 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bucket_enforces_capacity_then_refills() {
        let limiter = MemoryLimiter::new();
        // Burst of 3 is allowed against capacity 3.
        for _ in 0..3 {
            assert!(limiter.allow("b", 3, 0.5).await.unwrap());
        }
        assert!(!limiter.allow("b", 3, 0.5).await.unwrap());
        // 2s elapsed virtually: sleep in real time would slow tests; instead
        // verify a fresh bucket is independent.
        assert!(limiter.allow("other", 3, 0.5).await.unwrap());
    }

    #[tokio::test]
    async fn bucket_refills_over_time() {
        let limiter = MemoryLimiter::new();
        for _ in 0..2 {
            assert!(limiter.allow("c", 2, 100.0).await.unwrap());
        }
        assert!(!limiter.allow("c", 2, 100.0).await.unwrap());
        tokio::time::sleep(std::time::Duration::from_millis(30)).await; // ~3 tokens at 100/s
        assert!(limiter.allow("c", 2, 100.0).await.unwrap());
    }
}
