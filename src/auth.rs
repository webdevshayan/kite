use axum::extract::FromRequestParts;
use axum::http::request::Parts;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

use crate::error::{ApiError, ApiResult};

/// API keys are stored as SHA-256 hex hashes; lookup is by hash (indexed).
/// The plaintext exists only at creation time and in the client's header.
pub fn hash_key(key: &str) -> String {
    let digest = Sha256::digest(key.as_bytes());
    hex::encode(digest)
}

/// Generate a new plaintext API key (shown exactly once).
pub fn generate_key() -> String {
    use rand::RngCore;
    let mut bytes = [0u8; 24];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    format!("kite_{}", hex::encode(bytes))
}

async fn resolve_key(pool: &PgPool, presented: &str) -> ApiResult<Uuid> {
    let hash = hash_key(presented);
    let row = sqlx::query!(
        "SELECT id FROM api_keys WHERE key_hash = $1 AND NOT revoked",
        hash
    )
    .fetch_optional(pool)
    .await
    .map_err(ApiError::internal)?;
    row.map(|r| r.id)
        .ok_or_else(|| ApiError::unauthorized("invalid API key"))
}

/// Extractor: authenticates the request and yields the key's id.
pub struct ApiKey(pub Uuid);

impl FromRequestParts<crate::state::AppState> for ApiKey {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &crate::state::AppState,
    ) -> Result<Self, Self::Rejection> {
        let presented = parts
            .headers
            .get("x-api-key")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
            .or_else(|| {
                parts
                    .headers
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.strip_prefix("Bearer ").map(str::to_owned))
            })
            .filter(|k| !k.is_empty())
            .ok_or_else(|| ApiError::unauthorized("missing API key"))?;
        let id = resolve_key(&state.pool, &presented).await?;
        Ok(ApiKey(id))
    }
}

/// Idempotently register a key (bootstrap). Returns the key id.
pub async fn bootstrap_key(pool: &PgPool, plaintext: &str, name: &str) -> ApiResult<Uuid> {
    let hash = hash_key(plaintext);
    let row = sqlx::query!(
        "INSERT INTO api_keys (name, key_hash) VALUES ($1, $2)
         ON CONFLICT (key_hash) DO UPDATE SET name = EXCLUDED.name
         RETURNING id",
        name,
        hash
    )
    .fetch_one(pool)
    .await
    .map_err(ApiError::internal)?;
    Ok(row.id)
}

/// Create a fresh key; the plaintext is returned ONCE and never stored.
pub async fn create_key(pool: &PgPool, name: &str) -> ApiResult<String> {
    let plaintext = generate_key();
    let hash = hash_key(&plaintext);
    sqlx::query!(
        "INSERT INTO api_keys (name, key_hash) VALUES ($1, $2)",
        name,
        hash
    )
    .execute(pool)
    .await
    .map_err(ApiError::internal)?;
    Ok(plaintext)
}
