use std::time::Duration;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::response::Response;
use serde_json::json;
use tokio::sync::broadcast::error::RecvError;
use uuid::Uuid;

use crate::auth::ApiKey;
use crate::error::{ApiError, ApiResult};
use crate::redirect::resolve_code;
use crate::state::AppState;

/// GET /live/{id} — WebSocket stream of clicks-per-second for a link.
/// The id may be a link UUID or a code.
pub async fn live(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    Path(id): Path<String>,
    key: ApiKey,
) -> ApiResult<Response> {
    let link_id = match Uuid::parse_str(&id) {
        Ok(link_id) => link_id,
        Err(_) => {
            resolve_code(&state, &id)
                .await?
                .ok_or_else(|| ApiError::not_found("unknown link"))?
                .0
        }
    };
    // Ownership: the socket may only stream a link belonging to this key.
    let owner = sqlx::query!("SELECT api_key_id FROM links WHERE id = $1", link_id)
        .fetch_optional(&state.pool)
        .await
        .map_err(ApiError::internal)?
        .ok_or_else(|| ApiError::not_found("unknown link"))?
        .api_key_id;
    if owner != Some(key.0) {
        return Err(ApiError::not_found("unknown link"));
    }

    Ok(ws.on_upgrade(move |socket| stream_clicks(socket, state, link_id)))
}

async fn stream_clicks(mut socket: WebSocket, state: AppState, link_id: Uuid) {
    let mut rx = state.live.subscribe();
    let mut ticker = tokio::time::interval(Duration::from_secs(1));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut window: u64 = 0;
    loop {
        tokio::select! {
            ev = rx.recv() => match ev {
                Ok(ev) if ev.link_id == link_id => window += 1,
                Ok(_) => {}
                Err(RecvError::Lagged(n)) => {
                    // Best-effort stream: skip what we missed, keep going.
                    tracing::warn!(skipped = n, "live subscriber lagged");
                }
                Err(RecvError::Closed) => break,
            },
            _ = ticker.tick() => {
                let frame = json!({ "cps": window, "ts": time::OffsetDateTime::now_utc() });
                let ok = socket
                    .send(Message::text(frame.to_string()))
                    .await
                    .is_ok();
                window = 0;
                if !ok {
                    break;
                }
            }
        }
    }
}
