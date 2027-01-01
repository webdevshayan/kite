use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::auth::ApiKey;
use crate::error::{ApiError, ApiResult};
use crate::redirect::resolve_code;
use crate::ssrf::validate_target;
use crate::state::AppState;

const CODE_ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

fn is_valid_custom_code(code: &str) -> bool {
    (3..=64).contains(&code.len())
        && code
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

fn generate_code() -> String {
    use rand::Rng;
    let mut rng = rand::thread_rng();
    (0..8)
        .map(|_| CODE_ALPHABET[rng.gen_range(0..CODE_ALPHABET.len())] as char)
        .collect()
}

fn is_unique_violation(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .map(|d| d.is_unique_violation())
        .unwrap_or(false)
}

#[derive(Deserialize)]
pub struct CreateLink {
    pub target: String,
    /// Optional custom code; generated when absent.
    pub code: Option<String>,
}

#[derive(Serialize)]
pub struct CreateLinkOut {
    pub code: String,
    pub target: String,
}

/// POST /links — API-key authenticated, SSRF-validated target, rate limited.
pub async fn create(
    State(state): State<AppState>,
    ApiKey(key_id): ApiKey,
    Json(payload): Json<CreateLink>,
) -> ApiResult<(StatusCode, Json<CreateLinkOut>)> {
    // Token bucket per API key.
    let bucket = format!("rl:{key_id}");
    let allowed = state
        .limiter
        .allow(
            &bucket,
            state.cfg.rate_capacity,
            state.cfg.rate_refill_per_s,
        )
        .await
        .map_err(ApiError::internal)?;
    if !allowed {
        return Err(ApiError {
            status: StatusCode::TOO_MANY_REQUESTS,
            message: "rate limit exceeded for this API key".into(),
        });
    }

    let target = validate_target(&payload.target)
        .await
        .map_err(ApiError::bad_request)?;
    // Store the Url-serialized (percent-encoded) form so the Location header
    // is always ASCII-safe.
    let target = url::Url::parse(&target)
        .map(|u| u.to_string())
        .unwrap_or(target);

    if let Some(code) = &payload.code {
        if !is_valid_custom_code(code) {
            return Err(ApiError::bad_request(
                "custom code must be 3-64 chars of [A-Za-z0-9_-]",
            ));
        }
    }

    let mut last_err: Option<ApiError> = None;
    for attempt in 0..3 {
        let code = payload.code.clone().unwrap_or_else(generate_code);
        let result = sqlx::query!(
            "INSERT INTO links (code, target, api_key_id) VALUES ($1, $2, $3)
             RETURNING id, code, target",
            code,
            target,
            key_id
        )
        .fetch_one(&state.pool)
        .await;
        match result {
            Ok(row) => {
                tracing::info!(link_id = %row.id, code = %row.code, "link created");
                return Ok((
                    StatusCode::CREATED,
                    Json(CreateLinkOut {
                        code: row.code,
                        target: row.target,
                    }),
                ));
            }
            Err(e) if is_unique_violation(&e) => {
                if payload.code.is_some() {
                    return Err(ApiError {
                        status: StatusCode::CONFLICT,
                        message: "custom code is already taken".into(),
                    });
                }
                // Generated-code collision: astronomically unlikely; retry.
                last_err = Some(ApiError::internal(e));
                let _ = attempt;
            }
            Err(e) => return Err(ApiError::internal(e)),
        }
    }
    Err(last_err.unwrap_or_else(|| ApiError::internal("could not allocate a code")))
}

#[derive(Serialize)]
pub struct StatsOut {
    pub id: Uuid,
    pub code: String,
    pub target: String,
    pub total_clicks: i64,
    pub last_24h: i64,
    pub last_7d: i64,
    pub hourly: Vec<Hourly>,
    pub countries: Vec<Bucket>,
    pub referrers: Vec<Bucket>,
}

#[derive(Serialize)]
pub struct Hourly {
    /// RFC3339 timestamp of the hour bucket (UTC).
    pub hour: String,
    pub clicks: i64,
}

#[derive(Serialize)]
pub struct Bucket {
    pub key: String,
    pub clicks: i64,
}

/// GET /links/{id}/stats — id may be a link UUID or a code.
pub async fn stats(
    State(state): State<AppState>,
    Path(id): Path<String>,
    key: ApiKey,
) -> ApiResult<Json<StatsOut>> {
    let (link_id, _code, target) = match Uuid::parse_str(&id) {
        Ok(link_id) => {
            let row = sqlx::query!("SELECT code, target FROM links WHERE id = $1", link_id)
                .fetch_optional(&state.pool)
                .await
                .map_err(ApiError::internal)?
                .ok_or_else(|| ApiError::not_found("unknown link"))?;
            (link_id, row.code, row.target)
        }
        Err(_) => {
            let (link_id, target) = resolve_code(&state, &id)
                .await?
                .ok_or_else(|| ApiError::not_found("unknown link"))?;
            (link_id, id, target)
        }
    };

    // Ownership: a valid API key may only read stats for its own links.
    let owner = sqlx::query!("SELECT api_key_id FROM links WHERE id = $1", link_id)
        .fetch_optional(&state.pool)
        .await
        .map_err(ApiError::internal)?
        .ok_or_else(|| ApiError::not_found("unknown link"))?
        .api_key_id;
    if owner != Some(key.0) {
        return Err(ApiError::not_found("unknown link"));
    }

    let hourly = sqlx::query!(
        r#"SELECT date_trunc('hour', ts) AS "hour!", count(*)::bigint AS "clicks!"
         FROM clicks
         WHERE link_id = $1 AND ts >= now() - INTERVAL '48 hours'
         GROUP BY 1 ORDER BY 1"#,
        link_id
    )
    .fetch_all(&state.pool)
    .await
    .map_err(ApiError::internal)?
    .into_iter()
    .map(|r| Hourly {
        hour: r
            .hour
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap_or_default(),
        clicks: r.clicks,
    })
    .collect();

    let countries = sqlx::query!(
        r#"SELECT country AS key, count(*)::bigint AS "clicks!"
         FROM clicks
         WHERE link_id = $1 AND ts >= now() - INTERVAL '7 days'
         GROUP BY 1 ORDER BY 2 DESC LIMIT 10"#,
        link_id
    )
    .fetch_all(&state.pool)
    .await
    .map_err(ApiError::internal)?
    .into_iter()
    .map(|r| Bucket {
        key: r.key,
        clicks: r.clicks,
    })
    .collect();

    let referrers = sqlx::query!(
        r#"SELECT referrer AS key, count(*)::bigint AS "clicks!"
         FROM clicks
         WHERE link_id = $1 AND ts >= now() - INTERVAL '7 days'
         GROUP BY 1 ORDER BY 2 DESC LIMIT 10"#,
        link_id
    )
    .fetch_all(&state.pool)
    .await
    .map_err(ApiError::internal)?
    .into_iter()
    .map(|r| Bucket {
        key: r.key,
        clicks: r.clicks,
    })
    .collect();

    let totals = sqlx::query!(
        r#"SELECT
            count(*) FILTER (WHERE ts >= now() - INTERVAL '24 hours') AS "last_24h!",
            count(*) FILTER (WHERE ts >= now() - INTERVAL '7 days') AS "last_7d!",
            count(*) AS "total!"
         FROM clicks WHERE link_id = $1"#,
        link_id
    )
    .fetch_one(&state.pool)
    .await
    .map_err(ApiError::internal)?;

    Ok(Json(StatsOut {
        id: link_id,
        code: _code,
        target,
        total_clicks: totals.total,
        last_24h: totals.last_24h,
        last_7d: totals.last_7d,
        hourly,
        countries,
        referrers,
    }))
}
