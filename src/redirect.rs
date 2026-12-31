use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use uuid::Uuid;

use crate::error::{ApiError, ApiResult};
use crate::pipeline::ClickEvent;
use crate::state::{cache_ttl, code_cache_key, AppState, NEGATIVE_TTL};

pub const GEO_HEADER: &str = "x-geo-country";

/// Direct Postgres lookup for a code. `anyhow` here because it is used inside
/// the singleflight closure (which must not carry request-typed errors).
pub(crate) async fn load_link(
    pool: &sqlx::PgPool,
    code: &str,
) -> anyhow::Result<Option<(Uuid, String)>> {
    let row = sqlx::query!("SELECT id, target FROM links WHERE code = $1", code)
        .fetch_optional(pool)
        .await?;
    Ok(row.map(|r| (r.id, r.target)))
}

fn parse_cached(v: &str) -> Option<Option<(Uuid, String)>> {
    if v == "0" {
        return Some(None); // known-missing (negative cache entry)
    }
    let (id, target) = v.split_once('|')?;
    match Uuid::parse_str(id) {
        Ok(id) => Some(Some((id, target.to_string()))),
        Err(_) => None, // corrupt entry: treat as absent
    }
}

/// Code → (link_id, target) via cache-aside with singleflight on misses.
///
/// Cache failures degrade to the Postgres path (an outage of Redis must not
/// take redirects down); Postgres failures are 500s.
pub(crate) async fn resolve_code(
    state: &AppState,
    code: &str,
) -> ApiResult<Option<(Uuid, String)>> {
    let key = code_cache_key(code);
    match state.cache.get(&key).await {
        Ok(Some(cached)) => {
            if let Some(parsed) = parse_cached(&cached) {
                return Ok(parsed);
            }
            // Corrupt/unknown value: fall through and re-resolve.
        }
        Ok(None) => {}
        Err(e) => {
            tracing::warn!(error = %e, "cache GET failed; resolving from Postgres");
        }
    }

    let value: Arc<Option<(Uuid, String)>> = state
        .lookup_flight
        .run(code.to_string(), || async {
            let found = load_link(&state.pool, code).await?;
            Ok(found)
        })
        .await
        .map_err(ApiError::internal)?;

    match value.as_ref() {
        Some((id, target)) => {
            let _ = state
                .cache
                .set(&key, &format!("{id}|{target}"), cache_ttl(&state.cfg))
                .await;
            Ok(Some((*id, target.clone())))
        }
        None => {
            // Negative caching: repeated 404 probes never reach Postgres.
            let _ = state.cache.set(&key, "0", NEGATIVE_TTL).await;
            Ok(None)
        }
    }
}

fn is_valid_code(code: &str) -> bool {
    (1..=64).contains(&code.len())
        && code
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

/// GET /{code} — cache-aside resolve, emit click, 302. Postgres is never
/// touched in this handler except on a cache miss resolved through the
/// singleflight SELECT.
pub async fn redirect(
    State(state): State<AppState>,
    Path(code): Path<String>,
    headers: HeaderMap,
) -> ApiResult<Response> {
    if !is_valid_code(&code) {
        return Err(ApiError::not_found("unknown code"));
    }
    let Some((link_id, target)) = resolve_code(&state, &code).await? else {
        return Err(ApiError::not_found("unknown code"));
    };

    // Click metadata: country from the edge header if present (documented
    // scope cut: no bundled GeoIP); referrer reduced to host for cardinality.
    let country = headers
        .get(GEO_HEADER)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown")
        .to_owned();
    let referrer = headers
        .get("referer")
        .and_then(|v| v.to_str().ok())
        .and_then(|r| url::Url::parse(r).ok())
        .and_then(|u| u.host_str().map(|h| h.to_owned()))
        .unwrap_or_else(|| "direct".to_owned());

    let ev = ClickEvent::now(link_id, country, referrer);
    state.pipeline.emit(ev.clone());
    // Live subscribers are best-effort; a full/lagged channel must not
    // affect the redirect.
    let _ = state.live.send(ev);

    Ok((
        StatusCode::FOUND,
        [
            ("location", target.as_str()),
            ("cache-control", "private, no-store"),
        ],
    )
        .into_response())
}
