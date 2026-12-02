//! Server-sent events: a ring buffer of the last changes with sequence
//! numbers and a broadcast channel for live subscribers.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde::Serialize;
use tokio::sync::broadcast;

/// Events kept for a client that reconnects. One further behind than this
/// resyncs: it fetches what it shows again, as it does when it loads.
pub const RING_SIZE: usize = 16_384;

/// Events a subscriber may lag by between two reads before it is told to
/// resync. The channel allocates every slot up front, so this is sized for a
/// burst, not for the ring.
pub const CHANNEL_SIZE: usize = 4_096;

/// A reconnecting client is replayed at most this many events, after the
/// latest per entity is kept; more than that and it is told to resync.
pub const REPLAY_MAX: usize = 1_000;

/// Sent once after a database reset, with its scope; clients reload everything.
pub const DATABASE_RESET: &str = "database.reset";

#[derive(Clone, Debug)]
pub struct StreamEvent {
    pub seq: u64,
    pub kind: &'static str,
    /// Entity key used for coalescing (run id, task run id, flow id).
    pub key: String,
    /// The event's JSON, as it is sent. Written once, when the event is
    /// published: the ring used to hold each event as a parsed tree, about
    /// seven times the size of its text, and every subscriber wrote the text
    /// out again for itself.
    pub data: Arc<str>,
}

pub struct Broadcaster {
    ring: Mutex<VecDeque<Arc<StreamEvent>>>,
    next_seq: AtomicU64,
    tx: broadcast::Sender<Arc<StreamEvent>>,
}

impl Default for Broadcaster {
    fn default() -> Self {
        Self::new()
    }
}

impl Broadcaster {
    pub fn new() -> Broadcaster {
        let (tx, _) = broadcast::channel(CHANNEL_SIZE);
        Broadcaster {
            ring: Mutex::new(VecDeque::with_capacity(RING_SIZE)),
            next_seq: AtomicU64::new(1),
            tx,
        }
    }

    pub fn publish(&self, kind: &'static str, key: impl Into<String>, data: impl Serialize) -> u64 {
        let data: Arc<str> = serde_json::to_string(&data)
            .unwrap_or_else(|_| "null".into())
            .into();
        let seq = self.next_seq.fetch_add(1, Ordering::SeqCst);
        let event = Arc::new(StreamEvent {
            seq,
            kind,
            key: key.into(),
            data,
        });
        {
            let mut ring = self.ring.lock().unwrap_or_else(|e| e.into_inner());
            if ring.len() >= RING_SIZE {
                ring.pop_front();
            }
            ring.push_back(event.clone());
        }
        let _ = self.tx.send(event);
        seq
    }

    pub fn latest_seq(&self) -> u64 {
        self.next_seq.load(Ordering::SeqCst) - 1
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Arc<StreamEvent>> {
        self.tx.subscribe()
    }

    /// Events after `since`, or None when `since` is older than the ring.
    ///
    /// Returns `None` when `since` is so old that the ring has wrapped around
    /// and the requested events are gone. Specifically, if `since < oldest - 1`,
    /// the events are no longer in the ring. The boundary case `since == oldest - 1`
    /// returns the oldest event (since `seq > since` includes it).
    ///
    /// Sequence numbers in the ring are consecutive, so the first event wanted
    /// is found by its position; a client that is up to date, which is every
    /// new connection, costs nothing here.
    pub fn replay(&self, since: u64) -> Option<Vec<Arc<StreamEvent>>> {
        let ring = self.ring.lock().unwrap_or_else(|e| e.into_inner());
        let oldest = ring.front().map(|e| e.seq);
        match oldest {
            None => Some(Vec::new()),
            // `since < oldest - 1` is equivalent to `since + 1 < oldest` but
            // more readable: the requested events are gone.
            Some(oldest) if since < oldest.saturating_sub(1) => None,
            Some(oldest) => {
                let skip = (since + 1).saturating_sub(oldest) as usize;
                Some(ring.iter().skip(skip).cloned().collect())
            }
        }
    }
}

/// The latest event for each (kind, key), in the order those first appear.
/// Ten updates to one run are one thing to tell a client: where the run is now.
pub fn coalesce(batch: Vec<Arc<StreamEvent>>) -> Vec<Arc<StreamEvent>> {
    let mut latest: HashMap<(&'static str, &str), usize> = HashMap::new();
    let mut keep: Vec<Option<&Arc<StreamEvent>>> = Vec::new();
    for event in &batch {
        match latest.get(&(event.kind, event.key.as_str())) {
            Some(&at) => keep[at] = Some(event),
            None => {
                latest.insert((event.kind, event.key.as_str()), keep.len());
                keep.push(Some(event));
            }
        }
    }
    keep.into_iter().flatten().cloned().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_and_resync() {
        let b = Broadcaster::new();
        assert_eq!(b.replay(0).unwrap().len(), 0);
        for i in 0..(RING_SIZE + 10) {
            b.publish("run.updated", i.to_string(), serde_json::json!({"i": i}));
        }
        // Newer than the ring: only the tail comes back.
        let latest = b.latest_seq();
        assert_eq!(b.replay(latest - 5).unwrap().len(), 5);
        // Older than the ring holds: resync.
        assert!(b.replay(3).is_none());
        // Exactly the oldest buffered position is still replayable.
        let oldest = latest - RING_SIZE as u64 + 1;
        assert_eq!(b.replay(oldest - 1).unwrap().len(), RING_SIZE);
    }

    #[test]
    fn replay_boundary_case() {
        let b = Broadcaster::new();
        // Publish 5 events with seq 1..=5.
        for i in 1..=5 {
            b.publish("run.updated", i.to_string(), serde_json::json!({"i": i}));
        }
        // since = 0: all events are after 0.
        assert_eq!(b.replay(0).unwrap().len(), 5);
        // since = 1: events 2..=5 are after 1.
        assert_eq!(b.replay(1).unwrap().len(), 4);
        // since = 4: only event 5 is after 4.
        assert_eq!(b.replay(4).unwrap().len(), 1);
        // since = 5: no events after 5.
        assert_eq!(b.replay(5).unwrap().len(), 0);
    }

    #[test]
    fn an_event_is_kept_as_the_text_it_is_sent_as() {
        #[derive(serde::Serialize)]
        struct Thing {
            id: i64,
            name: &'static str,
        }
        let b = Broadcaster::new();
        let mut rx = b.subscribe();
        b.publish("run.updated", "7", Thing { id: 7, name: "a" });
        b.publish("run.updated", "8", serde_json::json!({"id": 8}));
        let first = rx.try_recv().unwrap();
        assert_eq!(&*first.data, r#"{"id":7,"name":"a"}"#);
        // A subscriber and the ring hold the same text, not a copy each.
        let kept = b.replay(0).unwrap();
        assert!(Arc::ptr_eq(&kept[0], &first));
        assert_eq!(&*kept[1].data, r#"{"id":8}"#);
    }

    #[test]
    fn the_ring_keeps_its_size_and_a_small_channel() {
        let b = Broadcaster::new();
        for i in 0..(RING_SIZE + 100) {
            b.publish("run.updated", i.to_string(), i);
        }
        assert_eq!(
            b.replay(b.latest_seq() - RING_SIZE as u64).unwrap().len(),
            RING_SIZE
        );
        assert!(b.replay(b.latest_seq() - RING_SIZE as u64 - 1).is_none());
        const { assert!(CHANNEL_SIZE < RING_SIZE) };
    }

    #[test]
    fn coalescing_keeps_the_latest_of_each_in_first_seen_order() {
        let b = Broadcaster::new();
        for (kind, key, value) in [
            ("run.updated", "1", 1),
            ("run.updated", "2", 2),
            ("run.updated", "1", 3),
            ("task_run.updated", "1", 4),
            ("run.updated", "2", 5),
            ("run.updated", "1", 6),
        ] {
            b.publish(kind, key, value);
        }
        let kept = coalesce(b.replay(0).unwrap());
        let seen: Vec<(&str, &str, &str)> = kept
            .iter()
            .map(|e| (e.kind, e.key.as_str(), &*e.data))
            .collect();
        assert_eq!(
            seen,
            vec![
                ("run.updated", "1", "6"),
                ("run.updated", "2", "5"),
                ("task_run.updated", "1", "4"),
            ]
        );
        assert!(coalesce(Vec::new()).is_empty());
    }
}
