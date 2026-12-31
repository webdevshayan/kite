use std::net::SocketAddr;

#[derive(Clone, Debug)]
pub struct Config {
    pub database_url: String,
    pub redis_url: Option<String>,
    pub bind: SocketAddr,
    pub pool_min: u32,
    pub pool_max: u32,
    /// Click-batch flush bounds: whichever hits first triggers a COPY.
    pub batch_size: usize,
    pub flush_interval_ms: u64,
    /// Redirect cache TTL (seconds).
    pub cache_ttl_s: u64,
    /// Token-bucket capacity per API key (burst size) for POST /links.
    pub rate_capacity: u32,
    /// Token-bucket refill rate per API key (tokens/second).
    pub rate_refill_per_s: f64,
    /// Dev convenience: seed this API key at startup. Never set in prod.
    pub bootstrap_api_key: Option<String>,
}

fn env_str(name: &str) -> anyhow::Result<String> {
    std::env::var(name).map_err(|_| anyhow::anyhow!("missing required env var {name}"))
}

fn env_parse<T: std::str::FromStr>(name: &str, default: T) -> anyhow::Result<T> {
    match std::env::var(name) {
        Ok(v) => v
            .parse()
            .map_err(|_| anyhow::anyhow!("env var {name}={v} is not parseable")),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(e) => Err(anyhow::anyhow!("env var {name}: {e}")),
    }
}

fn env_opt(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

impl Config {
    pub fn from_env() -> anyhow::Result<Self> {
        Ok(Self {
            database_url: env_str("DATABASE_URL")?,
            redis_url: env_opt("REDIS_URL"),
            bind: env_parse("KITE_BIND", "0.0.0.0:8080".parse().unwrap())?,
            pool_min: env_parse("KITE_POOL_MIN", 5)?,
            pool_max: env_parse("KITE_POOL_MAX", 20)?,
            batch_size: env_parse("KITE_BATCH_SIZE", 1_000)?,
            flush_interval_ms: env_parse("KITE_FLUSH_INTERVAL_MS", 1_000)?,
            cache_ttl_s: env_parse("KITE_CACHE_TTL_S", 300)?,
            rate_capacity: env_parse("KITE_RATE_CAPACITY", 120)?,
            rate_refill_per_s: env_parse("KITE_RATE_REFILL_PER_S", 10.0)?,
            bootstrap_api_key: env_opt("KITE_BOOTSTRAP_API_KEY"),
        })
    }
}
