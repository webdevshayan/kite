use std::sync::Arc;
use std::time::Duration;

use sqlx::PgPool;
use tokio::sync::broadcast;

use crate::cache::KvCache;
use crate::config::Config;
use crate::limiter::RateLimiter;
use crate::pipeline::{ClickEvent, ClickPipeline};
use crate::singleflight::SingleFlight;

#[derive(Clone)]
pub struct AppState {
    pub cfg: Arc<Config>,
    pub pool: PgPool,
    pub cache: Arc<dyn KvCache>,
    /// Collapses concurrent cache misses for the same code.
    pub lookup_flight: Arc<SingleFlight<String, Option<(uuid::Uuid, String)>>>,
    pub pipeline: Arc<ClickPipeline>,
    /// Live click fan-out to WS subscribers (best-effort, lag-tolerant).
    pub live: broadcast::Sender<ClickEvent>,
    pub limiter: Arc<dyn RateLimiter>,
}

/// Cache key for a code → "link_id|target" mapping (or "0" = negative entry).
pub fn code_cache_key(code: &str) -> String {
    format!("tgt:{code}")
}

pub fn cache_ttl(cfg: &Config) -> Duration {
    Duration::from_secs(cfg.cache_ttl_s)
}

/// Negative-cache TTL: repeated 404 probes for a code must not hit Postgres.
pub const NEGATIVE_TTL: Duration = Duration::from_secs(60);
