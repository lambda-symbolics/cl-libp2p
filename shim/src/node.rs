//! One swarm per node. The worker never holds a Node or calls foreign code.
#![forbid(unsafe_code)]

use crate::{Error, Result, events::Events};
use futures::{
    AsyncReadExt, AsyncWriteExt, FutureExt, StreamExt,
    io::{ReadHalf, WriteHalf},
    stream::FuturesUnordered,
};
use libp2p::{
    Multiaddr, PeerId, StreamProtocol, Swarm, SwarmBuilder, connection_limits,
    multiaddr::Protocol,
    noise,
    swarm::{ConnectionId, NetworkBehaviour, Stream, SwarmEvent},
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
const NEGOTIATION: Duration = Duration::from_secs(60);
const STREAM_SLOTS: usize = 64;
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

struct Open {
    peer: PeerId,
    protocol: StreamProtocol,
    slot: OwnedSemaphorePermit,
    reply: oneshot::Sender<Result<PendingStream>>,
}

impl Open {
    async fn negotiate(self, mut control: Control, limit: Duration) -> Option<PeerId> {
        let Self {
            peer,
            protocol,
            slot,
            reply,
        } = self;
        let result = timeout(limit, control.open_stream(peer, protocol)).await;
        let stalled = result.is_err();
        let _ = reply.send(match result {
            Ok(Ok(stream)) => Ok(PendingStream(peer, stream, slot)),
            Ok(Err(OpenStreamError::UnsupportedProtocol(_))) => Err(Error::Unsupported),
            Ok(Err(OpenStreamError::Io(e))) if e.kind() == std::io::ErrorKind::TimedOut => {
                Err(Error::Timeout)
            }
            Ok(Err(_)) => Err(Error::Io),
            Err(_) => Err(Error::Timeout),
        });
        stalled.then_some(peer)
    }
}

#[derive(Default)]
struct Dials(HashMap<ConnectionId, Dial>);

impl Dials {
    fn full(&mut self) -> bool {
        self.0.retain(|_, dial| !dial.reply.is_closed());
        self.0.len() >= MAX_DIALS as usize
    }

    // A simultaneous inbound connection may have won the race. Check the
    // original authenticated destination, never an unrelated event's peer.
    fn finish(&mut self, id: ConnectionId, connected: impl FnOnce(&PeerId) -> bool) {
        if let Some(dial) = self.0.remove(&id) {
            let _ = dial
                .reply
                .send(connected(&dial.peer).then_some(()).ok_or(Error::Io));
        }
    }
}

// Only the first connection and the last disconnect change peer visibility.
fn transition(peer: PeerId, established: bool, count: u32) -> Option<Notice> {
    match (established, count) {
        (true, 1) => Some(Notice::Connected(peer)),
        (false, 0) => Some(Notice::Disconnected(peer)),
        _ => None,
    }
}
async fn drive(
    mut swarm: Swarm<Network>,
    mut commands: mpsc::Receiver<Dial>,
    mut opens: mpsc::Receiver<Open>,
    notices: mpsc::Sender<Notice>,
    peers: Arc<Mutex<Vec<PeerId>>>,
    stop: CancellationToken,
) {
    let _guard = stop.clone().drop_guard();
    let mut pending = Dials::default();
    let mut active = HashMap::new();
    let mut negotiating = FuturesUnordered::new();
    let mut connections = 0;
    loop {
        tokio::select! {
            _ = stop.cancelled() => return,
            request = opens.recv() => {
                let Some(open) = request else { return };
                if open.reply.is_closed() { continue; }
                let Some(&id) = active.get(&open.peer) else {
                    let _ = open.reply.send(Err(Error::Io));
                    continue;
                };
                // First poll before advancing the swarm: libp2p-stream otherwise
                // creates a pending dial queue if this connection disappears.
                let control = swarm.behaviour().streams.new_control();
                let mut task = Box::pin(async move {
                    (id, open.negotiate(control, NEGOTIATION).await)
                });
                if futures::poll!(&mut task).is_pending() {
                    negotiating.push(task);
                }
            }
            Some((id, stalled)) = negotiating.next(), if !negotiating.is_empty() => {
                // A late watchdog must not close a replacement connection.
                if let Some(peer) = stalled && active.get(&peer) == Some(&id) {
                    active.remove(&peer);
                    swarm.close_connection(id);
                }
            }
            command = commands.recv() => {
                let Some(dial) = command else { return };
                if dial.reply.is_closed() { continue; }
                if swarm.is_connected(&dial.peer) {
                    let _ = dial.reply.send(Ok(()));
                    continue;
                }
                if dial.address.is_empty() {
                    let _ = dial.reply.send(Err(Error::Io));
                    continue;
                }
                if pending.full() {
                    let _ = dial.reply.send(Err(Error::Busy));
                    continue;
                }
                let opts = libp2p::swarm::dial_opts::DialOpts::peer_id(dial.peer)
                    .addresses(vec![dial.address.clone()]).build();
                let id = opts.connection_id();
                if swarm.dial(opts).is_ok() { pending.0.insert(id, dial); }
                else { let _ = dial.reply.send(Err(Error::Io)); }
            }
            event = swarm.select_next_some() => match event {
                SwarmEvent::ConnectionEstablished { connection_id, peer_id, num_established, .. } => {
                    connections += 1;
                    if connections > CONNECTION_BUDGET { return; }
                    active.insert(peer_id, connection_id);
                    if let Some(notice) = transition(peer_id, true, num_established.get()) {
                        let Ok(mut snapshot) = peers.lock() else { return };
                        snapshot.push(peer_id);
                        drop(snapshot);
                        notify(&notices, notice);
                    }
                    pending.finish(connection_id, |peer| *peer == peer_id);
                }
                SwarmEvent::ConnectionClosed { peer_id, num_established, .. } => {
                    let Some(notice) = transition(peer_id, false, num_established) else { continue };
                    active.remove(&peer_id);
                    let Ok(mut snapshot) = peers.lock() else { return };
                    snapshot.retain(|p| *p != peer_id);
                    drop(snapshot);
                    notify(&notices, notice);
                }
                SwarmEvent::OutgoingConnectionError { connection_id, .. } => {
                    pending.finish(connection_id, |peer| swarm.is_connected(peer));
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
    opens: mpsc::Sender<Open>,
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
        let (opens, requests) = mpsc::channel(STREAM_SLOTS);
        let stop = CancellationToken::new();
        let (events, notices) = Events::new();
        let peers = Arc::default();
        runtime.spawn(drive(
            swarm,
            commands,
            requests,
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
            opens,
            control,
            incoming: Mutex::default(),
            slots: Arc::new(Semaphore::new(STREAM_SLOTS)),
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
        let opens = self.opens.clone();
        Ok(async move {
            let peer = connected.await?;
            let (reply, result) = oneshot::channel();
            // Once queued, the driver owns the permit through negotiation,
            // even if the request times out or is cancelled by the caller.
            opens
                .try_send(Open {
                    peer,
                    protocol,
                    slot,
                    reply,
                })
                .map_err(|_| Error::Closed)?;
            result.await.map_err(|_| Error::Closed)?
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
    fn stalled_negotiation_returns_its_slot_and_identifies_only_its_peer() {
        let node = Node::new("").unwrap();
        let peer = destination(&node.address).unwrap().0;
        let (reply, result) = oneshot::channel();
        let open = Open {
            peer,
            protocol: protocol("/stall").unwrap(),
            slot: node.slot().unwrap(),
            reply,
        };
        // Never poll this behaviour: its open cannot complete before the watchdog.
        let stalled = Behaviour::new();
        let target = node
            .runtime
            .block_on(open.negotiate(stalled.new_control(), Duration::ZERO));
        assert_eq!(target, Some(peer));
        assert_eq!(result.blocking_recv().unwrap().err(), Some(Error::Timeout));
        assert_eq!(node.slots.available_permits(), STREAM_SLOTS);
        assert!(!node.stop.is_cancelled());
    }

    #[test]
    fn simultaneous_connections_publish_only_peer_transitions() {
        let peer = PeerId::random();
        assert!(matches!(transition(peer, true, 1), Some(Notice::Connected(p)) if p == peer));
        assert!(transition(peer, true, 2).is_none());
        assert!(transition(peer, false, 1).is_none());
        assert!(matches!(transition(peer, false, 0), Some(Notice::Disconnected(p)) if p == peer));
    }

    #[test]
    fn prune_abandoned_dials_and_match_inbound_winner_by_identity() {
        let mut pending = Dials::default();
        let mut callers = Vec::new();
        for i in 0..MAX_DIALS {
            let id = ConnectionId::new_unchecked(i as usize);
            let peer = PeerId::random();
            let (reply, result) = oneshot::channel();
            pending.0.insert(
                id,
                Dial {
                    peer,
                    address: Multiaddr::empty(),
                    reply,
                },
            );
            callers.push((id, peer, result));
        }
        assert!(pending.full());
        drop(callers.pop());
        assert!(!pending.full());
        let inbound = callers[0].1;
        for (id, peer, result) in callers {
            pending.finish(id, |p| *p == inbound);
            let expected = if peer == inbound {
                Ok(())
            } else {
                Err(Error::Io)
            };
            assert_eq!(result.blocking_recv().unwrap(), expected);
        }
    }

    #[test]
    fn full_dial_queue_applies_backpressure() {
        let mut node = Node::new("").unwrap();
        let (tx, mut rx) = mpsc::channel(1);
        // Keep the worker's original sender alive. The test queue has no consumer.
        let _worker = std::mem::replace(&mut node.dial, tx);
        let dest = format!("/ip4/127.0.0.1/tcp/1{}", node.address);
        let open = || {
            node.wait(&node.stop, 0, node.connecting(&dest).unwrap())
                .err()
        };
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
