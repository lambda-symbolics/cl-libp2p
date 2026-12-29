//! Swarm-owned service state. See docs/services.md for the command wire format.
#![forbid(unsafe_code)]

use crate::network::{Network, NetworkEvent, destination, transport_address};
use crate::{Error, MAX_TEXT, Result, buffer::MAX};
use libp2p::core::transport::ListenerId;
use libp2p::multiaddr::Protocol;
use libp2p::{Multiaddr, PeerId, Swarm, autonat, gossipsub, identify, kad, mdns, relay};
use std::collections::{BTreeMap, VecDeque};

const MAX_PAYLOAD: usize = 64_000;
const MAX_MESSAGES: usize = 32;
const MAX_TOPICS: usize = 64;
const MAX_PEERS: usize = 128;
const MAX_LOGS: usize = 128;
const MAX_ADDRESSES: usize = 16;

type Dht = kad::Behaviour<kad::store::MemoryStore>;

#[derive(Default)]
pub(crate) struct Services {
    identities: VecDeque<(PeerId, Vec<u8>)>,
    pings: VecDeque<(PeerId, Vec<u8>)>,
    discovered: VecDeque<(PeerId, String)>,
    reservations: BTreeMap<PeerId, ListenerId>,
    messages: VecDeque<Vec<u8>>,
    counters: BTreeMap<&'static str, u64>,
    logs: VecDeque<String>,
    sequence: u64,
}

fn remember<T>(queue: &mut VecDeque<T>, item: T, limit: usize) {
    if queue.len() == limit {
        queue.pop_front();
    }
    queue.push_back(item);
}

fn cache(entries: &mut VecDeque<(PeerId, Vec<u8>)>, peer: PeerId, value: Vec<u8>) {
    entries.retain(|(id, _)| *id != peer);
    remember(entries, (peer, value), MAX_PEERS);
}

fn peer(arg: &str) -> Result<PeerId> {
    arg.parse().map_err(|_| Error::Invalid)
}

fn printable(text: &str) -> bool {
    text.bytes().all(|b| (b' '..=b'~').contains(&b))
}

fn valid_topic(topic: &str) -> bool {
    (1..=255).contains(&topic.len()) && printable(topic)
}

fn field(text: &str) -> String {
    text.chars()
        .take(MAX_TEXT)
        .map(|c| if (' '..='~').contains(&c) { c } else { '?' })
        .collect()
}

fn address(addr: &Multiaddr) -> Option<String> {
    let text = addr.to_string();
    (!text.is_empty() && text.len() <= MAX_TEXT && printable(&text)).then_some(text)
}

fn metadata(info: &identify::Info) -> Vec<u8> {
    let mut rows = vec![
        format!("agent={}", field(&info.agent_version)),
        format!("protocol={}", field(&info.protocol_version)),
    ];
    if let Some(addr) = address(&info.observed_addr) {
        rows.push(format!("observed={addr}"));
    }
    for addr in info
        .listen_addrs
        .iter()
        .filter_map(address)
        .take(MAX_ADDRESSES)
    {
        rows.push(format!("listen={addr}"));
    }
    for protocol in info.protocols.iter().take(64) {
        rows.push(format!("supports={}", field(protocol.as_ref())));
    }
    rows.join("\n").into_bytes()
}

fn add_route(kad: &mut Dht, id: PeerId, addr: Multiaddr) -> Result<()> {
    if addr.is_empty() {
        return Err(Error::Invalid);
    }
    let full = addr.with_p2p(id).map_err(|_| Error::Invalid)?;
    if address(&full).is_none() {
        return Err(Error::Invalid);
    }
    if let Some(bucket) = kad.kbucket(id) {
        for entry in bucket.iter() {
            if entry.node.key.preimage() == &id {
                if entry.node.value.iter().any(|a| a == &full) {
                    return Ok(());
                }
                if entry.node.value.len() >= MAX_ADDRESSES {
                    return Err(Error::Busy);
                }
            }
        }
    }
    match kad.add_address(&id, full) {
        kad::RoutingUpdate::Failed => Err(Error::Busy),
        _ => Ok(()),
    }
}

fn routes(kad: &mut Dht) -> Vec<u8> {
    let mut reply = String::new();
    for bucket in kad.kbuckets() {
        for entry in bucket.iter() {
            let id = entry.node.key.preimage();
            for addr in entry.node.value.iter().filter_map(address) {
                let row = format!("{id}\t{addr}");
                if reply.len() + row.len() + 1 > MAX {
                    return reply.into_bytes();
                }
                if !reply.is_empty() {
                    reply.push('\n');
                }
                reply.push_str(&row);
            }
        }
    }
    reply.into_bytes()
}

impl Services {
    fn count(&mut self, key: &'static str) {
        let count = self.counters.entry(key).or_default();
        *count = count.saturating_add(1);
    }

    fn record(&mut self, event: &'static str, peer: Option<PeerId>) {
        self.count(event);
        self.sequence = self.sequence.saturating_add(1);
        let mut row = format!("seq={} event={event}", self.sequence);
        if let Some(id) = peer {
            row.push_str(&format!(" peer={id}"));
        }
        remember(&mut self.logs, row, MAX_LOGS);
    }

    fn incoming(&mut self, message: gossipsub::Message) {
        let topic = message.topic.as_str();
        let Some(id) = message.source else {
            return self.record("dropped", None);
        };
        if !valid_topic(topic)
            || message.data.len() > MAX_PAYLOAD
            || self.messages.len() == MAX_MESSAGES
        {
            return self.record("dropped", Some(id));
        }
        let mut reply = format!("{id}\n{topic}\n").into_bytes();
        reply.extend_from_slice(&message.data);
        self.messages.push_back(reply);
        self.record("received", Some(id));
    }

    pub(crate) fn listener_closed(&mut self, listener: &ListenerId) {
        self.reservations.retain(|_, id| id != listener);
    }

    pub(crate) fn event(&mut self, swarm: &mut Swarm<Network>, event: NetworkEvent) {
        use NetworkEvent::*;
        match event {
            Identify(identify::Event::Received { peer_id, info, .. }) => {
                cache(&mut self.identities, peer_id, metadata(&info));
                self.record("identified", Some(peer_id));
                if let Some(kad) = swarm.behaviour_mut().kad.as_mut()
                    && info.protocols.contains(&kad::PROTOCOL_NAME)
                {
                    for addr in info.listen_addrs.into_iter().take(MAX_ADDRESSES) {
                        if transport_address(&addr, true).is_ok() {
                            let _ = add_route(kad, peer_id, addr);
                        }
                    }
                }
            }
            Identify(identify::Event::Error { peer_id, .. }) => {
                self.record("identify-error", Some(peer_id))
            }
            Ping(event) => match event.result {
                Ok(rtt) => {
                    cache(
                        &mut self.pings,
                        event.peer,
                        rtt.as_micros().to_string().into_bytes(),
                    );
                    self.record("ping", Some(event.peer));
                }
                Err(_) => self.record("ping-error", Some(event.peer)),
            },
            Mdns(mdns::Event::Discovered(peers)) => {
                for (id, addr) in peers {
                    if let Ok(full) = addr.with_p2p(id)
                        && let Some(text) = address(&full)
                        && destination(&text).is_ok()
                    {
                        let item = (id, text);
                        self.discovered.retain(|pair| pair != &item);
                        remember(&mut self.discovered, item, 96);
                        self.record("discovered", Some(id));
                    }
                }
            }
            Mdns(mdns::Event::Expired(peers)) => {
                for (id, addr) in peers {
                    if let Ok(full) = addr.with_p2p(id) {
                        let item = (id, full.to_string());
                        self.discovered.retain(|pair| pair != &item);
                        self.record("expired", Some(id));
                    }
                }
            }
            Kad(kad::Event::OutboundQueryProgressed { result, .. }) => match result {
                kad::QueryResult::GetClosestPeers(Ok(found)) => {
                    self.record("kad-result", PeerId::from_bytes(&found.key).ok());
                    if let Some(kad) = swarm.behaviour_mut().kad.as_mut() {
                        for peer in found.peers {
                            for addr in peer.addrs.into_iter().take(MAX_ADDRESSES) {
                                if let Ok(full) = addr.with_p2p(peer.peer_id)
                                    && let Some(text) = address(&full)
                                    && let Ok((id, base)) = destination(&text)
                                {
                                    let _ = add_route(kad, id, base);
                                }
                            }
                        }
                    }
                }
                kad::QueryResult::Bootstrap(Ok(ok)) => self.record("kad-bootstrap", Some(ok.peer)),
                kad::QueryResult::GetClosestPeers(Err(_)) | kad::QueryResult::Bootstrap(Err(_)) => {
                    self.record("kad-error", None)
                }
                _ => {}
            },
            Autonat(autonat::Event::StatusChanged { .. }) => self.record("nat-changed", None),
            Dcutr(event) => self.record(
                if event.result.is_ok() {
                    "hole-punched"
                } else {
                    "hole-punch-error"
                },
                Some(event.remote_peer_id),
            ),
            RelayClient(relay::client::Event::ReservationReqAccepted { relay_peer_id, .. }) => {
                self.record("reserved", Some(relay_peer_id))
            }
            RelayClient(_) => self.record("circuit", None),
            RelayServer(_) => self.record("relay-server", None),
            Gossip(gossipsub::Event::Message { message, .. }) => self.incoming(message),
            Gossip(gossipsub::Event::Subscribed { peer_id, .. }) => {
                self.record("subscriber", Some(peer_id))
            }
            _ => {}
        }
    }

    pub(crate) fn call(
        &mut self,
        swarm: &mut Swarm<Network>,
        op: &str,
        arg: &str,
        data: &[u8],
    ) -> Result<Vec<u8>> {
        self.count("commands");
        let result = self.execute(swarm, op, arg, data);
        if result.is_err() {
            self.record("errors", None);
        }
        result
    }

    fn execute(
        &mut self,
        swarm: &mut Swarm<Network>,
        op: &str,
        arg: &str,
        data: &[u8],
    ) -> Result<Vec<u8>> {
        if data.len() > MAX_PAYLOAD
            || (op != "publish" && !data.is_empty())
            || !printable(arg)
            || arg.len() > MAX_TEXT
        {
            return Err(Error::Invalid);
        }
        if !arg.is_empty()
            && matches!(
                op,
                "mdns"
                    | "kad-bootstrap"
                    | "kad-peers"
                    | "autonat"
                    | "relay-addresses"
                    | "receive"
                    | "stats"
                    | "logs"
            )
        {
            return Err(Error::Invalid);
        }
        match op {
            "identify" | "ping" => {
                let id = peer(arg)?;
                let entries = if op == "ping" {
                    &self.pings
                } else {
                    &self.identities
                };
                return Ok(entries
                    .iter()
                    .find(|(p, _)| *p == id)
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default());
            }
            "disconnect" => swarm
                .disconnect_peer_id(peer(arg)?)
                .map_err(|_| Error::Io)?,
            "mdns" => {
                swarm.behaviour().mdns.as_ref().ok_or(Error::Unsupported)?;
                return Ok(self
                    .discovered
                    .iter()
                    .map(|(id, addr)| format!("{id}\t{addr}"))
                    .collect::<Vec<_>>()
                    .join("\n")
                    .into_bytes());
            }
            "kad-add" | "kad-bootstrap" | "kad-find" | "kad-peers" => {
                let kad = swarm
                    .behaviour_mut()
                    .kad
                    .as_mut()
                    .ok_or(Error::Unsupported)?;
                if op == "kad-peers" {
                    return Ok(routes(kad));
                }
                if kad.iter_queries().count() >= 16 {
                    return Err(Error::Busy);
                }
                if op == "kad-add" {
                    let (id, addr) = destination(arg)?;
                    add_route(kad, id, addr)?;
                } else if op == "kad-bootstrap" {
                    kad.bootstrap().map_err(|_| Error::Io)?;
                } else {
                    kad.get_closest_peers(peer(arg)?);
                }
            }
            "relay-reserve" => {
                let (id, mut addr) = destination(arg)?;
                addr.push(Protocol::P2p(id));
                addr.push(Protocol::P2pCircuit);
                transport_address(&addr, false)?;
                if self.reservations.len() >= 8 || self.reservations.contains_key(&id) {
                    return Err(Error::Busy);
                }
                let listener = swarm.listen_on(addr).map_err(|_| Error::Io)?;
                self.reservations.insert(id, listener);
            }
            "relay-addresses" => {
                let mut rows = Vec::new();
                for addr in swarm.listeners() {
                    if addr.iter().any(|p| p == Protocol::P2pCircuit)
                        && let Ok(full) = addr.clone().with_p2p(*swarm.local_peer_id())
                        && let Some(text) = address(&full)
                    {
                        rows.push(text);
                        if rows.len() == 96 {
                            break;
                        }
                    }
                }
                return Ok(rows.join("\n").into_bytes());
            }
            "autonat" => {
                let nat = swarm
                    .behaviour()
                    .autonat
                    .as_ref()
                    .ok_or(Error::Unsupported)?;
                return Ok(match nat.nat_status() {
                    autonat::NatStatus::Unknown => b"unknown".to_vec(),
                    autonat::NatStatus::Private => b"private".to_vec(),
                    autonat::NatStatus::Public(addr) => {
                        format!("public {}", address(&addr).ok_or(Error::Io)?).into_bytes()
                    }
                });
            }
            "receive" => {
                swarm
                    .behaviour()
                    .gossip
                    .as_ref()
                    .ok_or(Error::Unsupported)?;
                return Ok(self.messages.pop_front().unwrap_or_default());
            }
            "subscribe" | "unsubscribe" | "publish" => {
                let gossip = swarm
                    .behaviour_mut()
                    .gossip
                    .as_mut()
                    .ok_or(Error::Unsupported)?;
                if !valid_topic(arg) {
                    return Err(Error::Invalid);
                }
                let topic = gossipsub::IdentTopic::new(arg);
                if op == "subscribe" {
                    if gossip.topics().count() >= MAX_TOPICS
                        && !gossip.topics().any(|t| t.as_str() == arg)
                    {
                        return Err(Error::Busy);
                    }
                    gossip.subscribe(&topic).map_err(|_| Error::Io)?;
                } else if op == "unsubscribe" {
                    gossip.unsubscribe(&topic);
                } else {
                    use gossipsub::PublishError::*;
                    gossip.publish(topic, data.to_vec()).map_err(|e| match e {
                        NoPeersSubscribedToTopic | AllQueuesFull(_) => Error::Busy,
                        MessageTooLarge => Error::Invalid,
                        _ => Error::Io,
                    })?;
                    self.count("published");
                }
            }
            "stats" => {
                let mut counts = self.counters.clone();
                for key in ["errors", "received", "dropped", "published"] {
                    counts.entry(key).or_default();
                }
                counts.insert("connected", swarm.connected_peers().count() as u64);
                counts.insert("queued", self.messages.len() as u64);
                return Ok(counts
                    .iter()
                    .map(|(k, v)| format!("{k}={v}"))
                    .collect::<Vec<_>>()
                    .join("\n")
                    .into_bytes());
            }
            "logs" => {
                return Ok(self
                    .logs
                    .iter()
                    .cloned()
                    .collect::<Vec<_>>()
                    .join("\n")
                    .into_bytes());
            }
            _ => return Err(Error::Unsupported),
        }
        Ok(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inbox_preserves_binary_and_drops_newest() {
        let mut services = Services::default();
        let id = libp2p::identity::Keypair::generate_ed25519()
            .public()
            .to_peer_id();
        let message = |topic: &str, data: Vec<u8>| gossipsub::Message {
            source: Some(id),
            data,
            sequence_number: Some(1),
            topic: gossipsub::IdentTopic::new(topic).hash(),
        };
        services.incoming(message("a\nb", vec![]));
        services.incoming(message("a", vec![0; MAX_PAYLOAD + 1]));
        assert!(services.messages.is_empty());
        for i in 0..=MAX_MESSAGES {
            services.incoming(message("a", vec![i as u8, 0, 10, 255]));
        }
        assert_eq!(services.counters["dropped"], 3);
        assert_eq!(services.messages.len(), MAX_MESSAGES);
        for i in 0..MAX_MESSAGES {
            let mut expected = format!("{id}\na\n").into_bytes();
            expected.extend_from_slice(&[i as u8, 0, 10, 255]);
            assert_eq!(services.messages.pop_front(), Some(expected));
        }
    }

    #[test]
    fn per_peer_route_limit() {
        let new_peer = || {
            libp2p::identity::Keypair::generate_ed25519()
                .public()
                .to_peer_id()
        };
        let local = new_peer();
        let remote = new_peer();
        let mut kad = Dht::new(local, kad::store::MemoryStore::new(local));
        let addr = |n| format!("/ip4/127.0.0.1/tcp/{n}").parse().unwrap();
        for n in 1..=MAX_ADDRESSES {
            add_route(&mut kad, remote, addr(n)).unwrap();
        }
        add_route(&mut kad, remote, addr(1)).unwrap();
        assert_eq!(
            add_route(&mut kad, remote, addr(MAX_ADDRESSES + 1)),
            Err(Error::Busy)
        );
        let reply = String::from_utf8(routes(&mut kad)).unwrap();
        assert_eq!(reply.lines().count(), MAX_ADDRESSES);
        assert!(
            reply
                .lines()
                .all(|row| row.ends_with(&format!("/p2p/{remote}")))
        );
    }
}
