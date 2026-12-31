//! Kite — high-throughput URL shortener with a lossless batched click pipeline.
//!
//! The crate is structured as a library (used by integration tests and the
//! thin `main` binary): [`state::AppState`] + a Router is the whole service.

pub mod auth;
pub mod cache;
pub mod config;
pub mod error;
pub mod health;
pub mod limiter;
pub mod links;
pub mod live;
pub mod pipeline;
pub mod redirect;
pub mod singleflight;
pub mod ssrf;
pub mod state;

use std::sync::Arc;
use std::time::Duration;

use axum::extract::Request;
use axum::http::HeaderName;
use axum::routing::{get, post};
use axum::Router;
use tokio::sync::broadcast;
use tower_http::request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer};
use tower_http::services::ServeDir;
use tower_http::trace::TraceLayer;

pub const X_REQUEST_ID: HeaderName = HeaderName::from_static("x-request-id");

/// Build the fully-wired application router.
///
/// Unmatched paths fall through to the static dashboard (`dashboard/dist`,
/// built with `npm run build`); every API route and `/{code}` is matched
/// before the fallback.
pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health::health))
        .route("/links", post(links::create))
        .route("/links/{id}/stats", get(links::stats))
        .route("/live/{id}", get(live::live))
        .route("/{code}", get(redirect::redirect))
        .fallback_service(ServeDir::new("dashboard/dist"))
        .layer(
            TraceLayer::new_for_http().make_span_with(|req: &Request| {
                let request_id = req
                    .headers()
                    .get(&X_REQUEST_ID)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("-");
                tracing::info_span!(
                    "http",
                    method = %req.method(),
                    path = %req.uri().path(),
                    request_id,
                )
            }),
        )
        .layer(SetRequestIdLayer::new(X_REQUEST_ID.clone(), MakeRequestUuid))
        .layer(PropagateRequestIdLayer::new(X_REQUEST_ID.clone()))
        .with_state(state)
}

/// Async init of the full AppState (pool, cache, limiter, pipeline).
/// `bootstrap_key` seeds an API key when `KITE_BOOTSTRAP_API_KEY` is set.
pub async fn build_state(cfg: Config) -> anyhow::Result<AppState> {
    let pool = init_db(&cfg).await?;

    let cache: Arc<dyn cache::KvCache> = match &cfg.redis_url {
        Some(url) => {
            let client = redis::Client::open(url.as_str())?;
            let cm = redis::aio::ConnectionManager::new(client).await?;
            tracing::info!("cache backend: redis");
            Arc::new(cm)
        }
        None => {
            tracing::info!("cache backend: in-memory (set REDIS_URL for shared caching)");
            cache::MemoryCache::new()
        }
    };

    let limiter_backend: Arc<dyn limiter::RateLimiter> = match &cfg.redis_url {
        Some(url) => {
            let client = redis::Client::open(url.as_str())?;
            let cm = redis::aio::ConnectionManager::new(client).await?;
            tracing::info!("rate limiter backend: redis");
            limiter::RedisLimiter::new(cm)
        }
        None => {
            tracing::info!("rate limiter backend: in-memory");
            limiter::MemoryLimiter::new()
        }
    };

    let sink = Arc::new(pipeline::PostgresSink { pool: pool.clone() });
    let pipeline_instance = pipeline::ClickPipeline::start(
        sink,
        cfg.batch_size,
        Duration::from_millis(cfg.flush_interval_ms),
    );
    let (live, _) = broadcast::channel(4096);

    let state = AppState {
        cfg: Arc::new(cfg.clone()),
        pool,
        cache,
        lookup_flight: Arc::new(SingleFlight::new()),
        pipeline: pipeline_instance,
        live,
        limiter: limiter_backend,
    };

    if let Some(key) = &cfg.bootstrap_api_key {
        auth::bootstrap_key(&state.pool, key, "bootstrap").await?;
        tracing::info!("bootstrap API key seeded");
    }

    Ok(state)
}

use crate::config::Config;
use crate::singleflight::SingleFlight;
use crate::state::AppState;

/// Connect the pool and run migrations.
pub async fn init_db(cfg: &Config) -> anyhow::Result<sqlx::PgPool> {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .min_connections(cfg.pool_min)
        .max_connections(cfg.pool_max)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&cfg.database_url)
        .await?;
    sqlx::migrate!().run(&pool).await?;
    tracing::info!(pool_min = cfg.pool_min, pool_max = cfg.pool_max, "postgres pool ready");
    Ok(pool)
}
