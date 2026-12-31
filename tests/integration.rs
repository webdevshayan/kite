//! In-process integration tests against a real Postgres.
//!
//! Skipped automatically when `DATABASE_URL` is unset; runs locally and in CI
//! (docker-compose services). The full router is exercised in-process via
//! `tower::ServiceExt::oneshot` — no TCP sockets involved.

use axum::body::Body;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

use kite::config::Config;
use kite::state::AppState;

/// Only a real postgres:// URL enables the tests — anything else (including
/// an unrelated ambient DATABASE_URL, e.g. a sqlite file) skips them.
fn postgres_url() -> Option<String> {
    std::env::var("DATABASE_URL")
        .ok()
        .filter(|u| u.starts_with("postgres://"))
}

fn test_config(rate_capacity: u32, rate_refill: f64) -> Config {
    Config {
        database_url: postgres_url().unwrap_or_default(),
        redis_url: None,
        bind: "127.0.0.1:0".parse().unwrap(),
        pool_min: 1,
        pool_max: 4,
        batch_size: 10,
        flush_interval_ms: 200,
        cache_ttl_s: 60,
        rate_capacity,
        rate_refill_per_s: rate_refill,
        bootstrap_api_key: Some("itest_key".into()),
    }
}

async fn test_state(rate_capacity: u32, rate_refill: f64) -> Option<AppState> {
    if std::env::var("DATABASE_URL").is_err() {
        eprintln!("DATABASE_URL not set; skipping integration test");
        return None;
    }
    Some(
        kite::build_state(test_config(rate_capacity, rate_refill))
            .await
            .unwrap(),
    )
}

async fn request(
    app: axum::Router,
    method: &str,
    uri: &str,
    api_key: Option<&str>,
    body: Option<String>,
) -> axum::response::Response {
    let mut builder = http::Request::builder().method(method).uri(uri);
    if let Some(k) = api_key {
        builder = builder.header("x-api-key", k);
    }
    if body.is_some() {
        builder = builder.header("content-type", "application/json");
    }
    let req = builder.body(Body::from(body.unwrap_or_default())).unwrap();
    app.oneshot(req).await.unwrap()
}

#[tokio::test]
async fn create_redirect_stats_flow() {
    let Some(state) = test_state(10_000, 1.0).await else {
        return;
    };
    let app = kite::build_router(state.clone());

    // 1. Create a link.
    let res = request(
        app.clone(),
        "POST",
        "/links",
        Some("itest_key"),
        Some(json!({"target": "https://example.com/integration"}).to_string()),
    )
    .await;
    assert_eq!(res.status(), 201, "create must succeed");
    let out: Value =
        serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let code = out["code"].as_str().unwrap().to_string();

    // 2. Redirect 3 times with distinct geo/referrer metadata.
    for (geo, referrer) in [
        ("US", "https://reddit.com/r/rust"),
        ("DE", "https://news.ycombinator.com"),
        ("US", "https://reddit.com/r/rust"),
    ] {
        let res = app
            .clone()
            .oneshot(
                http::Request::builder()
                    .uri(format!("/{code}"))
                    .header("x-geo-country", geo)
                    .header("referer", referrer)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), 302);
        assert_eq!(res.headers()["location"], "https://example.com/integration");
    }

    // 3. Unknown code → 404 (and negative-cached).
    let res = request(app.clone(), "GET", "/it_unknown_code", None, None).await;
    assert_eq!(res.status(), 404);

    // 4. SSRF-blocked target → 400.
    let res = request(
        app.clone(),
        "POST",
        "/links",
        Some("itest_key"),
        Some(json!({"target": "http://10.0.0.1/admin"}).to_string()),
    )
    .await;
    assert_eq!(res.status(), 400);

    // 5. Flush the pipeline; every click must be persisted (zero loss).
    state.pipeline.clone().flush_and_stop().await.unwrap();

    // 6. Stats: code or UUID both resolve; aggregates match what we sent.
    let res = request(
        app.clone(),
        "GET",
        &format!("/links/{code}/stats"),
        Some("itest_key"),
        None,
    )
    .await;
    assert_eq!(res.status(), 200);
    let stats: Value =
        serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(stats["target"], "https://example.com/integration");
    assert_eq!(stats["total_clicks"].as_i64().unwrap(), 3);
    assert_eq!(stats["last_24h"].as_i64().unwrap(), 3);
    let countries = stats["countries"].as_array().unwrap();
    let us = countries
        .iter()
        .find(|c| c["key"] == "US")
        .expect("US bucket");
    assert_eq!(us["clicks"].as_i64().unwrap(), 2);
    let de = countries
        .iter()
        .find(|c| c["key"] == "DE")
        .expect("DE bucket");
    assert_eq!(de["clicks"].as_i64().unwrap(), 1);
    let referrers = stats["referrers"].as_array().unwrap();
    assert!(referrers.iter().any(|r| r["key"] == "reddit.com"));
    assert!(referrers.iter().any(|r| r["key"] == "news.ycombinator.com"));

    // 7. Health reports zero spill when the worker keeps up.
    let res = request(app, "GET", "/health", None, None).await;
    assert_eq!(res.status(), 200);
    let health: Value =
        serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(health["ok"], true);
    assert_eq!(health["spill_depth"].as_u64().unwrap(), 0);
}

#[tokio::test]
async fn rate_limit_returns_429_after_burst() {
    let Some(state) = test_state(2, 0.001).await else {
        return;
    };
    let app = kite::build_router(state);

    for i in 0..2 {
        let res = request(
            app.clone(),
            "POST",
            "/links",
            Some("itest_key"),
            Some(json!({"target": format!("https://example.com/rl{i}")}).to_string()),
        )
        .await;
        assert_eq!(res.status(), 201, "first {i} requests must pass");
    }
    let res = request(
        app,
        "POST",
        "/links",
        Some("itest_key"),
        Some(json!({"target": "https://example.com/rl-over"}).to_string()),
    )
    .await;
    assert_eq!(res.status(), 429, "bucket exhausted → 429");
}

#[tokio::test]
async fn unauthorized_requests_are_rejected() {
    let Some(state) = test_state(10_000, 1.0).await else {
        return;
    };
    let app = kite::build_router(state);

    let res = request(
        app.clone(),
        "POST",
        "/links",
        Some("wrong_key"),
        Some("{}".into()),
    )
    .await;
    assert_eq!(res.status(), 401);
    let res = request(app, "POST", "/links", None, Some("{}".into())).await;
    assert_eq!(res.status(), 401);
}
