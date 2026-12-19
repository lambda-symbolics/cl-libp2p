//! Per-node async requests. Completions and peer notices have independent
//! bounded queues, so slow event consumers can't lose a request result.
#![forbid(unsafe_code)]

use crate::{
    Error, Result, handles,
    node::{Node, Notice, PendingStream, protocol},
};
use futures::FutureExt;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub const CONNECT: u32 = 1;
pub const OPEN: u32 = 2;
pub const ACCEPT: u32 = 3;

const COMPLETE: i64 = 1;
const CONNECTED: i64 = 2;
const DISCONNECTED: i64 = 3;
const OVERFLOW: i64 = 4;
pub const EVENT_SIZE: usize = 152;
const LIMIT: usize = 64;
type Completion = (i64, Result<Option<PendingStream>>);

#[derive(Default)]
struct Requests {
    last: i64,
    pending: HashMap<i64, CancellationToken>,
}

struct Inbox {
    replies: mpsc::Receiver<Completion>,
    notices: mpsc::Receiver<Notice>,
}

pub struct Events {
    requests: Mutex<Requests>,
    tx: mpsc::Sender<Completion>,
    inbox: Mutex<Inbox>,
}

impl Events {
    pub fn new() -> (Self, mpsc::Sender<Notice>) {
        let (tx, replies) = mpsc::channel(LIMIT);
        let (sender, notices) = mpsc::channel(LIMIT);
        let events = Self {
            requests: Mutex::default(),
            tx,
            inbox: Mutex::new(Inbox { replies, notices }),
        };
        (events, sender)
    }

    pub fn cancel(&self, id: i64) -> Result<i64> {
        let requests = self.requests.lock().map_err(|_| Error::Closed)?;
        requests.pending.get(&id).ok_or(Error::Handle)?.cancel();
        Ok(0)
    }
}

impl Node {
    pub fn submit(&self, op: u32, addr: &str, name: &str, ms: u32) -> Result<i64> {
        match op {
            CONNECT if name.is_empty() => {
                self.schedule(ms, self.connecting(addr)?.map(|r| r.map(|_| None)))
            }
            OPEN => self.schedule(
                ms,
                self.opening(addr, protocol(name)?)?.map(|r| r.map(Some)),
            ),
            ACCEPT if addr.is_empty() => {
                self.schedule(ms, self.accepting(protocol(name)?)?.map(|r| r.map(Some)))
            }
            _ => Err(Error::Invalid),
        }
    }

    fn schedule(
        &self,
        ms: u32,
        op: impl Future<Output = Result<Option<PendingStream>>> + Send + 'static,
    ) -> Result<i64> {
        let mut requests = self.events.requests.lock().map_err(|_| Error::Closed)?;
        if requests.pending.len() >= LIMIT {
            return Err(Error::Busy);
        }
        let id = requests.last.checked_add(1).ok_or(Error::Busy)?;
        requests.last = id;
        let cancel = self.stop.child_token();
        requests.pending.insert(id, cancel.clone());
        let tx = self.events.tx.clone();
        let stop = self.stop.clone();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(ms.into());
        self.runtime.spawn(async move {
            // Fail the node on task panic rather than strand a waiter.
            let guard = stop.drop_guard();
            let result = tokio::select! {
                biased;
                _ = cancel.cancelled() => Err(Error::Cancelled),
                result = async {
                    if ms == u32::MAX {
                        op.await
                    } else {
                        tokio::time::timeout_at(deadline, op).await.unwrap_or(Err(Error::Timeout))
                    }
                } => result,
            };
            // Each pending ID owns one reply slot until the caller consumes it.
            if tx.try_send((id, result)).is_ok() {
                guard.disarm();
            }
        });
        Ok(id)
    }

    fn collect(self: &Arc<Self>, owner: i64, (id, result): Completion) -> Result<i64> {
        let token = self
            .events
            .requests
            .lock()
            .map_err(|_| Error::Closed)?
            .pending
            .remove(&id)
            .ok_or(Error::Handle)?;
        // Shutdown also cancels every child token, even after dequeue.
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        if token.is_cancelled() {
            return Ok(Error::Cancelled as i64);
        }
        Ok(result
            .and_then(|stream| match stream {
                Some(s) => handles::add_stream(owner, s.attach(self)),
                None => Ok(0),
            })
            .unwrap_or_else(|e| e as i64))
    }

    pub fn next_event(self: &Arc<Self>, owner: i64, ms: u32) -> Result<Vec<u8>> {
        let mut inbox = self.events.inbox.try_lock().map_err(|_| Error::Busy)?;
        let Inbox { replies, notices } = &mut *inbox;
        let (kind, id, status, peer): (i64, i64, i64, Option<_>) =
            self.wait(&self.stop, ms, async {
                tokio::select! {
                    reply = replies.recv() => {
                        let reply = reply.ok_or(Error::Closed)?;
                        Ok((COMPLETE, reply.0, self.collect(owner, reply)?, None))
                    }
                    notice = notices.recv() => match notice.ok_or(Error::Closed)? {
                        Notice::Connected(peer) => Ok((CONNECTED, 0, 0, Some(peer))),
                        Notice::Disconnected(peer) => Ok((DISCONNECTED, 0, 0, Some(peer))),
                        Notice::Overflow => Ok((OVERFLOW, 0, 0, None)),
                    }
                }
            })?;
        let mut bytes = Vec::with_capacity(EVENT_SIZE);
        for field in [kind, id, status] {
            bytes.extend_from_slice(&field.to_ne_bytes());
        }
        if let Some(peer) = peer {
            bytes.extend_from_slice(peer.to_string().as_bytes());
        }
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shutdown_after_dequeue_takes_priority_over_child_cancellation() {
        let node = Arc::new(Node::new("").unwrap());
        let id = node.schedule(1000, async { Ok(None) }).unwrap();
        let mut inbox = node.events.inbox.lock().unwrap();
        let reply = node
            .wait(&node.stop, 5000, async {
                inbox.replies.recv().await.ok_or(Error::Closed)
            })
            .unwrap();
        assert_eq!(reply.0, id);
        node.stop.cancel();
        assert_eq!(node.collect(0, reply), Err(Error::Closed));
    }

    #[test]
    fn full_reply_queue_backpressures_until_collection() {
        let node = Arc::new(Node::new("").unwrap());
        let submit = || node.schedule(1000, async { Ok(None) });
        let ids: Vec<_> = (0..LIMIT).map(|_| submit().unwrap()).collect();
        assert_eq!(submit(), Err(Error::Busy));
        for id in &ids {
            node.events.cancel(*id).unwrap();
        }
        let mut seen = Vec::new();
        for _ in 0..LIMIT {
            let bytes = node.next_event(0, 5000).unwrap();
            seen.push(i64::from_ne_bytes(bytes[8..16].try_into().unwrap()));
            assert_eq!(bytes[16..], (Error::Cancelled as i64).to_ne_bytes());
        }
        seen.sort();
        assert_eq!(seen, ids);
        assert!(submit().is_ok());
    }
}
