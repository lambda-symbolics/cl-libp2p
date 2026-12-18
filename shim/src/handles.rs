//! A generation is never reused, even after a handle is closed. Clone under
//! the registry lock and release it before waiting on a network operation.
#![forbid(unsafe_code)]

use crate::{
    Error, Result,
    node::{Channel, Node},
};
use std::{
    collections::HashMap,
    sync::{Arc, LazyLock, Mutex, MutexGuard},
};

#[derive(Default)]
struct Table {
    generation: i64,
    nodes: HashMap<i64, Arc<Node>>,
    streams: HashMap<i64, Arc<Channel>>,
}

impl Table {
    fn next(&mut self) -> Result<i64> {
        self.generation = self.generation.checked_add(1).ok_or(Error::Busy)?;
        Ok(self.generation)
    }
}

fn table() -> Result<MutexGuard<'static, Table>> {
    static TABLE: LazyLock<Mutex<Table>> = LazyLock::new(Mutex::default);
    TABLE.lock().map_err(|_| Error::Closed)
}

pub fn add_node(node: Node) -> Result<i64> {
    let mut t = table()?;
    let key = t.next()?;
    t.nodes.insert(key, Arc::new(node));
    Ok(key)
}

pub fn add_stream(owner: i64, stream: Channel) -> Result<i64> {
    let mut t = table()?;
    // Close may have won the race while open/accept was waiting.
    if !t.nodes.contains_key(&owner) || stream.stop.is_cancelled() {
        return Err(Error::Closed);
    }
    let key = t.next()?;
    t.streams.insert(key, Arc::new(stream));
    Ok(key)
}

pub fn node(id: i64) -> Result<Arc<Node>> {
    let n = table()?.nodes.get(&id).cloned().ok_or(Error::Handle)?;
    if n.stop.is_cancelled() {
        return Err(Error::Closed);
    }
    Ok(n)
}

pub fn stream(id: i64) -> Result<Arc<Channel>> {
    let s = table()?.streams.get(&id).cloned().ok_or(Error::Handle)?;
    if s.stop.is_cancelled() {
        return Err(Error::Closed);
    }
    Ok(s)
}

pub fn close(id: i64) -> Result<i64> {
    let mut t = table()?;
    if let Some(node) = t.nodes.remove(&id) {
        let streams: Vec<_> = t
            .streams
            .extract_if(|_, s| Arc::ptr_eq(&s.node, &node))
            .collect();
        drop(t);
        node.stop.cancel();
        drop(streams);
    } else if let Some(stream) = t.streams.remove(&id) {
        drop(t);
        stream.stop.cancel();
    } else {
        return Err(Error::Handle);
    }
    Ok(0)
}
