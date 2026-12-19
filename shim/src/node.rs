//! One swarm per node. The worker never holds a Node or calls foreign code.
#![forbid(unsafe_code)]

use crate::{Error, Result, events::Events};
use futures::{
    AsyncReadExt, AsyncWriteExt, FutureExt, StreamExt,
    io::{ReadHalf, WriteHalf},
};
use libp2p::{
    Multiaddr, PeerId, StreamProtocol, Swarm, SwarmBuilder, connection_limits,
    multiaddr::Protocol,
    noise,
    swarm::{NetworkBehaviour, Stream, SwarmEvent},
    tcp, yamux,
};
use libp2p_stream::{Behaviour, Control, IncomingStreams, OpenStreamError};
use std::{
    collections::HashMap,
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};
use tokio::{
    runtime::{Builder, Runtime},
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

static NODES: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(16)));
const CONNECT: Duration = Duration::from_secs(10);
const PER_PEER: usize = 8;
const MAX_DIALS: u32 = 4;
// libp2p-stream 0.5.0-alpha retains a sender per established connection
// after disconnect. Bound retained metadata even under continuous churn.
const CONNECTION_BUDGET: usize = 4096;

#[derive(NetworkBehaviour)]
struct Network {
    limits: connection_limits::Behaviour,
    streams: Behaviour,
}

fn network() -> Result<Swarm<Network>> {
    let limits = connection_limits::ConnectionLimits::default()
        .with_max_pending_incoming(Some(8))
        .with_max_pending_outgoing(Some(MAX_DIALS))
        .with_max_established(Some(32))
        .with_max_established_per_peer(Some(1));
    let builder = SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_tcp(
            tcp::Config::default().nodelay(true),
            noise::Config::new,
            || {
                let mut config = yamux::Config::default();
                config.set_max_num_streams(PER_PEER);
                config
            },
        )
        .map_err(|_| Error::Io)?
        .with_behaviour(|_| Network {
            limits: connection_limits::Behaviour::new(limits),
            streams: Behaviour::new(),
        })
        .map_err(|_| Error::Io)?;
    Ok(builder
        .with_swarm_config(|c| {
            c.with_max_negotiating_inbound_streams(4)
                .with_idle_connection_timeout(Duration::from_secs(60))
        })
        .with_connection_timeout(CONNECT)
        .build())
}

pub fn protocol(name: &str) -> Result<StreamProtocol> {
    if !(2..=128).contains(&name.len()) || !name.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(Error::Invalid);
    }
    StreamProtocol::try_from_owned(name.to_owned()).map_err(|_| Error::Invalid)
}

fn tcp_address(addr: &Multiaddr, dialing: bool) -> Result<()> {
    let mut parts = addr.iter();
    let specified = match parts.next() {
        Some(Protocol::Ip4(ip)) => !ip.is_unspecified(),
        Some(Protocol::Ip6(ip)) => !ip.is_unspecified(),
        _ => false,
    };
    match (specified, parts.next(), parts.next()) {
        (true, Some(Protocol::Tcp(port)), None) if !dialing || port != 0 => Ok(()),
        _ => Err(Error::Invalid),
    }
}

fn destination(text: &str) -> Result<(PeerId, Multiaddr)> {
    let mut address: Multiaddr = text.parse().map_err(|_| Error::Invalid)?;
    let Some(Protocol::P2p(peer)) = address.pop() else {
        return Err(Error::Invalid);
    };
    if !address.is_empty() {
        tcp_address(&address, true)?;
    }
    Ok((peer, address))
}

struct Dial {
    peer: PeerId,
    address: Multiaddr,
    reply: oneshot::Sender<Result<()>>,
}

// Track results by connection ID: unrelated inbound connections and failed
// concurrent attempts must never satisfy a caller's authentication check.
async fn drive(
    mut swarm: Swarm<Network>,
    mut commands: mpsc::Receiver<Dial>,
    notices: mpsc::Sender<Notice>,
    peers: Arc<Mutex<Vec<PeerId>>>,
    stop: CancellationToken,
) {
    let _guard = stop.clone().drop_guard();
    let mut pending = HashMap::new();
    let mut connections = 0;
    loop {
        tokio::select! {
            _ = stop.cancelled() => return,
            command = commands.recv() => {
                let Some(Dial { peer, address, reply }) = command else { return };
                if reply.is_closed() { continue; }
                if swarm.is_connected(&peer) {
                    let _ = reply.send(Ok(()));
                    continue;
                }
                if address.is_empty() {
                    let _ = reply.send(Err(Error::Io));
                    continue;
                }
                if pending.len() >= MAX_DIALS as usize {
                    let _ = reply.send(Err(Error::Busy));
                    continue;
                }
                let opts = libp2p::swarm::dial_opts::DialOpts::peer_id(peer)
                    .addresses(vec![address]).build();
                let id = opts.connection_id();
                if swarm.dial(opts).is_ok() { pending.insert(id, reply); }
                else { let _ = reply.send(Err(Error::Io)); }
            }
            event = swarm.select_next_some() => match event {
                SwarmEvent::ConnectionEstablished { connection_id, peer_id, .. } => {
                    connections += 1;
                    if connections > CONNECTION_BUDGET { return; }
                    let Ok(mut snapshot) = peers.lock() else { return };
                    snapshot.push(peer_id);
                    drop(snapshot);
                    notify(&notices, Notice::Connected(peer_id));
                    if let Some(reply) = pending.remove(&connection_id) { let _ = reply.send(Ok(())); }
                }
                SwarmEvent::ConnectionClosed { peer_id, .. } => {
                    let Ok(mut snapshot) = peers.lock() else { return };
                    snapshot.retain(|p| *p != peer_id);
                    drop(snapshot);
                    notify(&notices, Notice::Disconnected(peer_id));
                }
                SwarmEvent::OutgoingConnectionError { connection_id, .. } => {
                    if let Some(reply) = pending.remove(&connection_id) { let _ = reply.send(Err(Error::Io)); }
                }
                SwarmEvent::ListenerClosed { .. } => return,
                _ => {}
            }
        }
    }
}

pub enum Notice {
    Connected(PeerId),
    Disconnected(PeerId),
    Overflow,
}

// Only the swarm produces notices. Reserve its last queue position for an
// explicit gap marker. A slow observer must never stall network progress.
fn notify(tx: &mpsc::Sender<Notice>, notice: Notice) {
    let notice = if tx.capacity() <= 1 {
        Notice::Overflow
    } else {
        notice
    };
    let _ = tx.try_send(notice);
}

type Incoming = Arc<tokio::sync::Mutex<IncomingStreams>>;

// A Tokio task must never hold the node that owns its Runtime. Attach the
// node on the calling thread only when the stream is actually collected.
pub struct PendingStream(PeerId, Stream, OwnedSemaphorePermit);

impl PendingStream {
    pub fn attach(self, node: &Arc<Node>) -> Channel {
        Channel::new(node.clone(), self.0, self.1, self.2)
    }
}
pub struct Node {
    pub address: String,
    pub stop: CancellationToken,
    pub(crate) runtime: Runtime,
    pub events: Events,
    peers: Arc<Mutex<Vec<PeerId>>>,
    dial: mpsc::Sender<Dial>,
    control: Control,
    incoming: Mutex<HashMap<StreamProtocol, Incoming>>,
    slots: Arc<Semaphore>,
    _permit: OwnedSemaphorePermit,
}

impl Node {
    pub fn new(listen: &str) -> Result<Self> {
        let address = if listen.is_empty() {
            None
        } else {
            let addr = listen.parse().map_err(|_| Error::Invalid)?;
            tcp_address(&addr, false)?;
            Some(addr)
        };
        let permit = NODES.clone().try_acquire_owned().map_err(|_| Error::Busy)?;
        let runtime = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .map_err(|_| Error::Io)?;
        let (swarm, address) = runtime.block_on(async {
            let mut swarm = network()?;
            let mut bound = Multiaddr::empty();
            if let Some(addr) = address {
                swarm.listen_on(addr).map_err(|_| Error::Io)?;
                bound = timeout(CONNECT, async {
                    loop {
                        match swarm.select_next_some().await {
                            SwarmEvent::NewListenAddr { address, .. } => return Ok(address),
                            SwarmEvent::ListenerClosed { .. }
                            | SwarmEvent::ListenerError { .. } => return Err(Error::Io),
                            _ => {}
                        }
                    }
                })
                .await
                .map_err(|_| Error::Timeout)??;
            }
            bound.push(Protocol::P2p(*swarm.local_peer_id()));
            Ok((swarm, bound.to_string()))
        })?;
        let control = swarm.behaviour().streams.new_control();
        let (dial, commands) = mpsc::channel(8);
        let stop = CancellationToken::new();
        let (events, notices) = Events::new();
        let peers = Arc::default();
        runtime.spawn(drive(
            swarm,
            commands,
            notices,
            Arc::clone(&peers),
            stop.clone(),
        ));
        Ok(Self {
            address,
            stop,
            events,
            peers,
            runtime,
            dial,
            control,
            incoming: Mutex::default(),
            slots: Arc::new(Semaphore::new(64)),
            _permit: permit,
        })
    }

    pub fn connected_peers(&self) -> Result<Vec<u8>> {
        let peers = self.peers.lock().map_err(|_| Error::Closed)?.clone();
        Ok(peers
            .iter()
            .map(PeerId::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            .into_bytes())
    }
    pub(crate) fn wait<T>(
        &self,
        stop: &CancellationToken,
        ms: u32,
        op: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        self.runtime.block_on(async {
            if ms == 0 {
                if stop.is_cancelled() {
                    return Err(Error::Closed);
                }
                return op.now_or_never().ok_or(Error::Timeout)?;
            }
            tokio::select! {
                biased;
                _ = stop.cancelled() => Err(Error::Closed),
                result = async {
                    if ms == u32::MAX {
                        op.await
                    } else {
                        timeout(Duration::from_millis(ms.into()), op).await.map_err(|_| Error::Timeout)?
                    }
                } => result,
            }
        })
    }

    pub fn register(&self, protocol: StreamProtocol) -> Result<()> {
        let mut map = self.incoming.lock().map_err(|_| Error::Closed)?;
        if map.contains_key(&protocol) {
            return Ok(());
        }
        if map.len() >= 16 {
            return Err(Error::Busy);
        }
        let incoming = self
            .control
            .clone()
            .accept(protocol.clone())
            .map_err(|_| Error::Io)?;
        map.insert(protocol, Arc::new(tokio::sync::Mutex::new(incoming)));
        Ok(())
    }

    fn slot(&self) -> Result<OwnedSemaphorePermit> {
        self.slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Busy)
    }

    pub fn accepting(
        &self,
        protocol: StreamProtocol,
    ) -> Result<impl Future<Output = Result<PendingStream>> + use<>> {
        let incoming = self
            .incoming
            .lock()
            .map_err(|_| Error::Closed)?
            .get(&protocol)
            .cloned()
            .ok_or(Error::Invalid)?;
        let slot = self.slot()?;
        let mut rx = incoming.try_lock_owned().map_err(|_| Error::Busy)?;
        Ok(async move {
            let (peer, stream) = rx.next().await.ok_or(Error::Closed)?;
            Ok(PendingStream(peer, stream, slot))
        })
    }

    pub fn accept(self: &Arc<Self>, protocol: StreamProtocol, ms: u32) -> Result<Channel> {
        let pending = self.wait(&self.stop, ms, self.accepting(protocol)?)?;
        Ok(pending.attach(self))
    }

    pub fn open(
        self: &Arc<Self>,
        remote: &str,
        protocol: StreamProtocol,
        ms: u32,
    ) -> Result<Channel> {
        let pending = self.wait(&self.stop, ms, self.opening(remote, protocol)?)?;
        Ok(pending.attach(self))
    }

    pub fn connecting(&self, remote: &str) -> Result<impl Future<Output = Result<PeerId>> + use<>> {
        let (peer, address) = destination(remote)?;
        let dial = self.dial.clone();
        Ok(async move {
            let (reply, result) = oneshot::channel();
            dial.try_send(Dial {
                peer,
                address,
                reply,
            })
            .map_err(|_| Error::Busy)?;
            result.await.map_err(|_| Error::Closed)??;
            Ok(peer)
        })
    }

    pub fn opening(
        &self,
        remote: &str,
        protocol: StreamProtocol,
    ) -> Result<impl Future<Output = Result<PendingStream>> + use<>> {
        let connected = self.connecting(remote)?;
        let slot = self.slot()?;
        let mut control = self.control.clone();
        let stop = self.stop.clone();
        Ok(async move {
            let peer = connected.await?;
            // Dropping open_stream after enqueue does not retract the request.
            // Keep its slot until negotiation finishes, even on caller timeout.
            tokio::spawn(async move {
                let guard = stop.drop_guard();
                // A stuck internal queue must not retain permits forever. If it
                // stops progressing, invalidate the node rather than orphan work.
                let result = timeout(Duration::from_secs(60), control.open_stream(peer, protocol))
                    .await
                    .map_err(|_| Error::Timeout)?;
                guard.disarm();
                result
                    .map(|s| PendingStream(peer, s, slot))
                    .map_err(|e| match e {
                        OpenStreamError::UnsupportedProtocol(_) => Error::Unsupported,
                        _ => Error::Io,
                    })
            })
            .await
            .map_err(|_| Error::Panic)?
        })
    }
}

pub struct Channel {
    pub peer: String,
    pub stop: CancellationToken,
    read: Mutex<ReadHalf<Stream>>,
    write: Mutex<WriteHalf<Stream>>,
    _slot: OwnedSemaphorePermit,
    pub node: Arc<Node>,
}

impl Channel {
    fn new(node: Arc<Node>, peer: PeerId, stream: Stream, slot: OwnedSemaphorePermit) -> Self {
        let (read, write) = stream.split();
        Self {
            peer: peer.to_string(),
            stop: node.stop.child_token(),
            read: Mutex::new(read),
            write: Mutex::new(write),
            _slot: slot,
            node,
        }
    }

    pub fn read(&self, capacity: usize, ms: u32) -> Result<Vec<u8>> {
        let mut reader = self.read.try_lock().map_err(|_| Error::Busy)?;
        let mut bytes = vec![0; capacity];
        let n = self.node.wait(&self.stop, ms, async {
            reader.read(&mut bytes).await.map_err(|_| Error::Io)
        })?;
        bytes.truncate(n);
        Ok(bytes)
    }

    pub fn write(&self, bytes: &[u8], ms: u32) -> Result<usize> {
        let mut writer = self.write.try_lock().map_err(|_| Error::Busy)?;
        self.node.wait(&self.stop, ms, async {
            writer.write(bytes).await.map_err(|_| Error::Io)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_dial_queue_applies_backpressure() {
        let mut node = Node::new("").unwrap();
        let (tx, mut rx) = mpsc::channel(1);
        // Keep the worker's original sender alive. The test queue has no consumer.
        let _worker = std::mem::replace(&mut node.dial, tx);
        let node = Arc::new(node);
        let dest = format!("/ip4/127.0.0.1/tcp/1{}", node.address);
        let open = || node.open(&dest, protocol("/test").unwrap(), 0).err();
        assert_eq!(open(), Some(Error::Timeout));
        assert_eq!(open(), Some(Error::Busy));
        assert!(rx.try_recv().unwrap().reply.is_closed());
        assert_eq!(open(), Some(Error::Timeout));
    }

    #[test]
    fn validate_before_dial() {
        assert!(destination("/ip4/127.0.0.1/tcp/22").is_err());
        assert!(destination("/ip4/127.0.0.1/tcp/22/p2p/invalid").is_err());
        for bad in ["no-slash", "/", "/line\nbreak", "/\0", &"/".repeat(129)] {
            assert!(protocol(bad).is_err());
        }
    }
}
