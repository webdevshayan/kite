use std::sync::OnceLock;
use std::time::Instant;

use axum::extract::State;
use axum::Json;
use serde::Serialize;

use crate::state::AppState;

static STARTED: OnceLock<Instant> = OnceLock::new();

pub fn uptime_s() -> u64 {
    STARTED.get_or_init(Instant::now).elapsed().as_secs()
}

/// Current resident set size in MB, read from /proc/self/status.
/// 0.0 when /proc is unavailable (non-Linux).
fn rss_mb() -> f64 {
    let status = match std::fs::read_to_string("/proc/self/status") {
        Ok(s) => s,
        Err(_) => return 0.0,
    };
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: f64 = rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0.0);
            return kb / 1024.0;
        }
    }
    0.0
}

#[derive(Serialize)]
pub struct HealthInfo {
    pub ok: bool,
    pub rss_mb: f64,
    pub uptime_s: u64,
    /// Current depth of the click pipeline spill queue (non-zero means the
    /// batch worker is falling behind the redirect rate).
    pub spill_depth: u64,
}

pub async fn health(State(state): State<AppState>) -> Json<HealthInfo> {
    Json(HealthInfo {
        ok: true,
        rss_mb: rss_mb(),
        uptime_s: uptime_s(),
        spill_depth: state.pipeline.spill_depth(),
    })
}
