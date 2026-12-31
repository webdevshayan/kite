//! Thin binary: CLI entry (serve | bootstrap-key | bench-seed) over the `kite` lib.

use kite::config::Config;
use socket2::{Domain, Protocol, Socket, Type};
use tracing_subscriber::EnvFilter;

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

async fn serve(cfg: Config) -> anyhow::Result<()> {
    let addr = cfg.bind;
    let state = kite::build_state(cfg).await?;
    let pipeline = state.pipeline.clone();
    let app = kite::build_router(state);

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
    let pool = kite::init_db(&cfg).await?;
    let key = kite::auth::create_key(&pool, name.as_deref().unwrap_or("default")).await?;
    println!("{key}");
    Ok(())
}

/// Seed N links with sequential codes for k6 cache-miss benchmarks.
async fn cmd_bench_seed(cfg: Config, count: usize, prefix: String) -> anyhow::Result<()> {
    let pool = kite::init_db(&cfg).await?;
    // Idempotent: re-seeding a prefix replaces that range (bench data only).
    let like = format!(
        "{}%",
        prefix
            .replace('\\', "\\\\")
            .replace('%', "\\%")
            .replace('_', "\\_")
    );
    sqlx::query!("DELETE FROM links WHERE code LIKE $1", like)
        .execute(&pool)
        .await?;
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
    // Logs to stderr: stdout belongs to command output (e.g. bootstrap-key).
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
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
        Some(other) => Err(anyhow::anyhow!(
            "unknown command '{other}' (serve | bootstrap-key | bench-seed)"
        )),
    }
}
