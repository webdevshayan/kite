mod auth;
mod cache;
mod config;
mod error;
mod health;
mod limiter;
mod links;
mod live;
mod pipeline;
mod redirect;
mod singleflight;
mod ssrf;
mod state;

use std::sync::Arc;
use std::time::Duration;

use axum::extract::Request;
use axum::http::HeaderName;
use axum::routing::{get, post};
use axum::Router;
use socket2::{Domain, Protocol, Socket, Type};
use tokio::sync::broadcast;
use tower_http::request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer};
use tower_http::trace::TraceLayer;
use tracing_subscriber::EnvFilter;

use crate::cache::{KvCache, MemoryCache};
use crate::config::Config;
use crate::limiter::MemoryLimiter;
use crate::pipeline::{ClickPipeline, PostgresSink};
use crate::singleflight::SingleFlight;
use crate::state::AppState;

const X_REQUEST_ID: HeaderName = HeaderName::from_static("x-request-id");

/// Bind with SO_REUSEPORT so N processes can share the port for scale-out.
fn reuse_port_listener(addr: std::net::SocketAddr) -> std::io::Result<tokio::net::TcpListener> {
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_port(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&addr.into())?;
    socket.listen(4096)?;
    tokio::net::TcpListener::from_std(socket.into())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c().await.ok();
    };
    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    tracing::info!("shutdown signal received");
}

async fn init_db(cfg: &Config) -> anyhow::Result<sqlx::PgPool> {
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

async fn build_state(cfg: Config) -> anyhow::Result<AppState> {
    let pool = init_db(&cfg).await?;

    let cache: Arc<dyn KvCache> = match &cfg.redis_url {
        Some(url) => {
            let client = redis::Client::open(url.as_str())?;
            let cm = redis::aio::ConnectionManager::new(client).await?;
            tracing::info!("cache backend: redis");
            Arc::new(cm)
        }
        None => {
            tracing::info!("cache backend: in-memory (set REDIS_URL for shared caching)");
            MemoryCache::new()
        }
    };

    let limiter: Arc<dyn limiter::RateLimiter> = match &cfg.redis_url {
        Some(url) => {
            let client = redis::Client::open(url.as_str())?;
            let cm = redis::aio::ConnectionManager::new(client).await?;
            tracing::info!("rate limiter backend: redis");
            limiter::RedisLimiter::new(cm)
        }
        None => {
            tracing::info!("rate limiter backend: in-memory");
            MemoryLimiter::new()
        }
    };

    let sink = Arc::new(PostgresSink { pool: pool.clone() });
    let pipeline = ClickPipeline::start(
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
        pipeline,
        live,
        limiter,
    };

    if let Some(key) = &cfg.bootstrap_api_key {
        auth::bootstrap_key(&state.pool, key, "bootstrap").await?;
        tracing::info!("bootstrap API key seeded");
    }

    Ok(state)
}

async fn serve(cfg: Config) -> anyhow::Result<()> {
    let addr = cfg.bind;
    let state = build_state(cfg).await?;
    let pipeline = state.pipeline.clone();

    let app = Router::new()
        .route("/health", get(health::health))
        .route("/links", post(links::create))
        .route("/links/{id}/stats", get(links::stats))
        .route("/live/{id}", get(live::live))
        .route("/{code}", get(redirect::redirect))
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
        .with_state(state);

    let listener = reuse_port_listener(addr)?;
    tracing::info!(%addr, "kite listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    // Server stopped accepting: drain the click pipeline before exit.
    let written = pipeline.flush_and_stop().await?;
    tracing::info!(written, "final click batch flushed; exiting");
    Ok(())
}

async fn cmd_bootstrap_key(cfg: Config, name: Option<String>) -> anyhow::Result<()> {
    let pool = init_db(&cfg).await?;
    let key = auth::create_key(&pool, name.as_deref().unwrap_or("default")).await?;
    println!("{key}");
    Ok(())
}

/// Seed N links with sequential codes for k6 cache-miss benchmarks.
async fn cmd_bench_seed(cfg: Config, count: usize, prefix: String) -> anyhow::Result<()> {
    let pool = init_db(&cfg).await?;
    let mut payload = String::with_capacity(count * 48);
    for i in 0..count {
        let code = format!("{prefix}{i}");
        let target = format!("https://example.com/{code}");
        payload.push_str(&code.replace('\\', "\\\\").replace('\t', "\\t"));
        payload.push('\t');
        payload.push_str(&target.replace('\\', "\\\\").replace('\t', "\\t"));
        payload.push('\n');
    }
    let mut conn = pool.acquire().await?;
    let mut copy = conn
        .copy_in_raw("COPY links (code, target) FROM STDIN WITH (FORMAT text)")
        .await?;
    copy.send(payload.as_bytes()).await?;
    copy.finish().await?;
    println!("seeded {count} links with prefix {prefix}");
    Ok(())
}

fn init_tracing() {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .json()
        .flatten_event(true)
        .with_current_span(false)
        .with_span_list(false)
        .with_target(false)
        .init();
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();
    let cfg = Config::from_env()?;
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        None | Some("serve") => serve(cfg).await,
        Some("bootstrap-key") => cmd_bootstrap_key(cfg, args.next()).await,
        Some("bench-seed") => {
            let count: usize = args
                .next()
                .unwrap_or_else(|| "100000".into())
                .parse()
                .map_err(|_| anyhow::anyhow!("bench-seed COUNT must be a number"))?;
            let prefix = args.next().unwrap_or_else(|| "bm".into());
            cmd_bench_seed(cfg, count, prefix).await
        }
        Some(other) => Err(anyhow::anyhow!("unknown command '{other}' (serve | bootstrap-key | bench-seed)")),
    }
}
