use std::collections::HashSet;
use std::convert::Infallible;
use std::time::Duration;

use async_stream::stream;
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::IntoResponse;
use carton_events::StoredEvent;
use carton_store::{Store, EVENT_LIST_PAGE_SIZE};
use tokio::sync::broadcast::error::RecvError;

use crate::auth::{verify_api_key, verify_binder_api_key};
use crate::state::ControllerState;

pub async fn events_sse(
    State(state): State<ControllerState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, StatusCode> {
    let provided = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    if !verify_api_key(provided, &state.api_key) {
        return Err(StatusCode::UNAUTHORIZED);
    }

    let last_event_id = parse_last_event_id(&headers);
    let store = state.store.clone();
    let mut live = store.subscribe_events();
    let replay = load_replay(store.as_ref(), last_event_id)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let mut cursor = last_event_id.unwrap_or(0);
    let mut delivered = HashSet::new();

    let sse_stream = stream! {
        for stored in replay.events {
            if stored.id <= cursor || !delivered.insert(stored.id) {
                continue;
            }
            cursor = stored.id;
            yield sse_item(stored);
        }
        loop {
            match live.recv().await {
                Ok(stored) if stored.id > cursor && delivered.insert(stored.id) => {
                    cursor = stored.id;
                    yield sse_item(stored);
                }
                Ok(_) => {}
                Err(RecvError::Lagged(_)) => {
                    let catch_up = match load_replay(store.as_ref(), Some(cursor)).await {
                        Ok(r) => r,
                        Err(_) => break,
                    };
                    for stored in catch_up.events {
                        if stored.id > cursor && delivered.insert(stored.id) {
                            cursor = stored.id;
                            yield sse_item(stored);
                        }
                    }
                }
                Err(RecvError::Closed) => break,
            }
        }
    };

    Ok(Sse::new(sse_stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("heartbeat"),
    ))
}

struct ReplayBatch {
    events: Vec<StoredEvent>,
}

async fn load_replay(
    store: &dyn Store,
    after_id: Option<u64>,
) -> Result<ReplayBatch, carton_store::StoreError> {
    let mut cursor = after_id.unwrap_or(0);
    let mut events = Vec::new();
    loop {
        let batch = store
            .list_events_after(Some(cursor), EVENT_LIST_PAGE_SIZE)
            .await?;
        if batch.is_empty() {
            break;
        }
        let batch_len = batch.len();
        for stored in batch {
            cursor = stored.id;
            events.push(stored);
        }
        if batch_len < EVENT_LIST_PAGE_SIZE {
            break;
        }
    }
    Ok(ReplayBatch { events })
}

fn sse_item(stored: StoredEvent) -> Result<Event, Infallible> {
    let data = serde_json::to_string(&stored.payload).unwrap_or_else(|_| "{}".into());
    Ok(Event::default()
        .id(stored.id.to_string())
        .event(stored.payload.sse_name())
        .data(data))
}

fn parse_last_event_id(headers: &HeaderMap) -> Option<u64> {
    let raw = headers.get("Last-Event-ID").and_then(|v| v.to_str().ok())?;
    raw.trim().parse().ok()
}

pub async fn require_binder_auth(
    state: &ControllerState,
    headers: &HeaderMap,
) -> Result<(), StatusCode> {
    let provided = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    if verify_binder_api_key(provided, &state.binder_api_key) {
        Ok(())
    } else {
        Err(StatusCode::FORBIDDEN)
    }
}
