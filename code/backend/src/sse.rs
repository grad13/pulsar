//! SSE fan-out broker for real-time Hub message push.

use pulsar_core::types::WireMessage;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

pub const SSE_QUEUE_MAX: usize = 512;

struct SubscriberEntry {
    id: u64,
    teams: HashSet<String>,
    to_filter: Option<HashSet<String>>,
    exclude_from: String,
    tx: mpsc::Sender<WireMessage>,
}

#[derive(Default)]
struct BrokerInner {
    next_id: u64,
    subscribers: HashMap<u64, SubscriberEntry>,
}

#[derive(Clone, Default)]
pub struct SseBroker {
    inner: Arc<Mutex<BrokerInner>>,
}

pub struct Subscription {
    id: u64,
    broker: SseBroker,
    pub rx: mpsc::Receiver<WireMessage>,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.broker.unsubscribe(self.id);
    }
}

impl SseBroker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn subscribe(
        &self,
        teams: HashSet<String>,
        to_filter: Option<HashSet<String>>,
        exclude_from: String,
    ) -> Subscription {
        let (tx, rx) = mpsc::channel(SSE_QUEUE_MAX);
        let mut inner = self.inner.lock().unwrap();
        inner.next_id += 1;
        let id = inner.next_id;
        inner.subscribers.insert(
            id,
            SubscriberEntry {
                id,
                teams,
                to_filter,
                exclude_from,
                tx,
            },
        );
        Subscription {
            id,
            broker: self.clone(),
            rx,
        }
    }

    fn unsubscribe(&self, id: u64) {
        let mut inner = self.inner.lock().unwrap();
        inner.subscribers.remove(&id);
    }

    pub fn broadcast(&self, event: &WireMessage) {
        let mut inner = self.inner.lock().unwrap();
        let mut dead = Vec::new();
        for entry in inner.subscribers.values() {
            if !entry.teams.is_empty() && !entry.teams.contains(&event.team) {
                continue;
            }
            if let Some(ref filter) = entry.to_filter {
                if !filter.contains(&event.to) {
                    continue;
                }
            }
            if !entry.exclude_from.is_empty() && event.from == entry.exclude_from {
                continue;
            }
            match entry.tx.try_send(event.clone()) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Closed(_)) => dead.push(entry.id),
                Err(mpsc::error::TrySendError::Full(_)) => {
                    // Slow consumer: drop it so it reconnects and replays from SQLite.
                    dead.push(entry.id);
                }
            }
        }
        for id in dead {
            inner.subscribers.remove(&id);
        }
    }
}
