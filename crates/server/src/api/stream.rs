//! `GET /api/stream?since=<seq>`: server-sent events with replay, resync,
//! and per-client coalescing.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Query, State};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::IntoResponse;
use futures::stream::Stream;
use serde::Deserialize;
use tokio::sync::broadcast::error::RecvError;

use crate::state::AppState;
use crate::stream::{coalesce, StreamEvent, REPLAY_MAX};

const COALESCE_WINDOW: Duration = Duration::from_millis(50);

#[derive(Deserialize, utoipa::IntoParams)]
pub struct StreamQuery {
    /// Last sequence number the client has seen.
    pub since: Option<u64>,
}

fn resync(latest: u64) -> Event {
    Event::default()
        .id(latest.to_string())
        .event("resync")
        .data(serde_json::json!({"latest": latest}).to_string())
}

/// What a client that was away is sent before live events: the latest event
/// for each entity that changed, or one `resync` when it missed more than is
/// kept or more than is worth replaying. A client replays each event by
/// refetching or patching what it shows, so a thousand of them after a nap
/// cost it more than fetching afresh.
fn backlog_for(replayed: Option<Vec<Arc<StreamEvent>>>, latest: u64) -> Vec<Event> {
    match replayed.map(coalesce) {
        Some(events) if events.len() <= REPLAY_MAX => events.iter().map(|e| to_sse(e)).collect(),
        _ => vec![resync(latest)],
    }
}

fn to_sse(e: &StreamEvent) -> Event {
    Event::default()
        .id(e.seq.to_string())
        .event(e.kind)
        .data(&*e.data)
}

#[utoipa::path(get, path = "/api/stream", params(StreamQuery), responses((status = 200, description = "text/event-stream of hello, run.updated, task_run.updated, log.appended, event.created, flow.registered, rule.updated, variable.updated, artifact.updated, schedule.updated, backfill.created, backfill.updated, expectation.armed, expectation.met, expectation.lapsed, and resync")))]
pub async fn stream(
    State(state): State<Arc<AppState>>,
    Query(q): Query<StreamQuery>,
) -> impl IntoResponse {
    let mut rx = state.stream.subscribe();
    let latest = state.stream.latest_seq();
    let since = q.since.unwrap_or(latest);
    let backlog = backlog_for(state.stream.replay(since), latest);
    let hello = Event::default()
        .event("hello")
        .data(serde_json::json!({"latest": latest, "since": since}).to_string());
    let mut shutdown = state.shutdown.clone();

    let live = async_stream(
        move |yielder: tokio::sync::mpsc::Sender<Event>| async move {
            let _ = yielder.send(hello).await;
            for e in backlog {
                if yielder.send(e).await.is_err() {
                    return;
                }
            }
            loop {
                let received = tokio::select! {
                    r = rx.recv() => r,
                    _ = shutdown.changed() => return,
                };
                let first = match received {
                    Ok(e) => e,
                    Err(RecvError::Lagged(_)) => {
                        let _ = yielder.send(resync(state.stream.latest_seq())).await;
                        continue;
                    }
                    Err(RecvError::Closed) => return,
                };
                // Coalesce: keep the latest message per (kind, key) within the window.
                let mut batch: Vec<Arc<StreamEvent>> = vec![first];
                let deadline = tokio::time::Instant::now() + COALESCE_WINDOW;
                // Events were dropped for this subscriber while its batch was
                // being gathered. It is told, as it is when that happens between
                // batches: carrying on would leave it sure of a state it missed.
                let mut lagged = false;
                loop {
                    match tokio::time::timeout_at(deadline, rx.recv()).await {
                        Ok(Ok(e)) => batch.push(e),
                        Ok(Err(RecvError::Lagged(_))) => {
                            lagged = true;
                            break;
                        }
                        Ok(Err(RecvError::Closed)) => break,
                        Err(_) => break,
                    }
                }
                if lagged {
                    if yielder
                        .send(resync(state.stream.latest_seq()))
                        .await
                        .is_err()
                    {
                        return;
                    }
                    continue;
                }
                for e in coalesce(batch) {
                    if yielder.send(to_sse(&e)).await.is_err() {
                        return;
                    }
                }
            }
        },
    );
    // nginx buffers proxied responses by default, which would hold events back.
    (
        [("x-accel-buffering", "no")],
        Sse::new(live).keep_alive(KeepAlive::new().interval(Duration::from_secs(15))),
    )
}

/// Small helper turning a producer future into a Stream via an mpsc channel.
fn async_stream<F, Fut>(producer: F) -> impl Stream<Item = Result<Event, Infallible>>
where
    F: FnOnce(tokio::sync::mpsc::Sender<Event>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let (tx, rx) = tokio::sync::mpsc::channel::<Event>(256);
    tokio::spawn(producer(tx));
    tokio_stream::wrappers::ReceiverStream::new(rx).map(Ok)
}

use tokio_stream::StreamExt;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stream::{Broadcaster, RING_SIZE};

    /// The names of the frames a client that last saw `since` is sent.
    fn frames(b: &Broadcaster, since: u64) -> Vec<Event> {
        backlog_for(b.replay(since), b.latest_seq())
    }

    #[test]
    fn a_short_gap_is_replayed_as_the_latest_of_each_entity() {
        let b = Broadcaster::new();
        b.publish("run.updated", "0", 0);
        let seen = b.latest_seq();
        // Thirty updates to three runs.
        for i in 0..30 {
            b.publish("run.updated", (i % 3).to_string(), i);
        }
        assert_eq!(frames(&b, seen).len(), 3);
    }

    #[test]
    fn a_long_gap_is_one_resync() {
        let b = Broadcaster::new();
        b.publish("run.updated", "0", 0);
        let seen = b.latest_seq();
        for i in 0..5_000 {
            b.publish("task_run.updated", i.to_string(), i);
        }
        assert_eq!(
            frames(&b, seen).len(),
            1,
            "one resync, not five thousand events"
        );
        // Exactly at the limit is still replayed.
        let b = Broadcaster::new();
        for i in 0..REPLAY_MAX {
            b.publish("task_run.updated", i.to_string(), i);
        }
        assert_eq!(frames(&b, 0).len(), REPLAY_MAX);
        b.publish("task_run.updated", "one more", 0);
        assert_eq!(frames(&b, 0).len(), 1);
    }

    #[test]
    fn a_client_further_behind_than_the_ring_resyncs() {
        let b = Broadcaster::new();
        for i in 0..(RING_SIZE + 10) {
            b.publish("run.updated", "same", i);
        }
        // Even though every event is about one run, what it missed is gone.
        assert!(b.replay(3).is_none());
        assert_eq!(frames(&b, 3).len(), 1);
    }

    #[test]
    fn a_client_that_missed_nothing_is_sent_nothing() {
        let b = Broadcaster::new();
        assert!(frames(&b, 0).is_empty());
        b.publish("run.updated", "1", 1);
        assert!(frames(&b, b.latest_seq()).is_empty());
    }
}
