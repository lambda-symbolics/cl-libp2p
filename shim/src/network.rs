//! Transport stack and wire protocols shared by all node operations.
#![forbid(unsafe_code)]

use crate::{
    Error, Result,
    node::{CONNECT, MAX_DIALS, PER_PEER},
};
use libp2p::{
    Multiaddr, PeerId, Swarm, SwarmBuilder, autonat, connection_limits, dcutr, gossipsub, identify,
    identity::Keypair,
    kad, mdns,
    multiaddr::Protocol,
    noise, ping, relay,
    swarm::{NetworkBehaviour, behaviour::toggle::Toggle},
    tcp, yamux,
};
use std::time::Duration;

const MDNS: u32 = 1;
const KAD: u32 = 2;
const AUTONAT: u32 = 4;
pub(crate) const DCUTR: u32 = 8;
pub(crate) const RELAY_SERVER: u32 = 16;
const GOSSIP: u32 = 32;
// Allow protocol traffic alongside the application's per-peer stream budget.
const MUX_STREAMS: usize = PER_PEER + 8;

#[derive(NetworkBehaviour)]
pub(crate) struct Network {
    pub(crate) limits: connection_limits::Behaviour,
    pub(crate) streams: libp2p_stream::Behaviour,
    pub(crate) identify: identify::Behaviour,
    pub(crate) ping: ping::Behaviour,
    pub(crate) relay_client: relay::client::Behaviour,
    pub(crate) mdns: Toggle<mdns::tokio::Behaviour>,
    pub(crate) kad: Toggle<kad::Behaviour<kad::store::MemoryStore>>,
    pub(crate) autonat: Toggle<autonat::Behaviour>,
    pub(crate) dcutr: Toggle<dcutr::Behaviour>,
    pub(crate) relay_server: Toggle<relay::Behaviour>,
    pub(crate) gossip: Toggle<gossipsub::Behaviour>,
}

fn multiplexer() -> yamux::Config {
    let mut config = yamux::Config::default();
    config.set_max_num_streams(MUX_STREAMS);
    config
}

fn gossip(key: &Keypair) -> Result<gossipsub::Behaviour> {
    // Include room for signing and framing a 64 KiB payload.
    let config = gossipsub::ConfigBuilder::default()
        .max_transmit_size(68 * 1024)
        .build()
        .map_err(|_| Error::Io)?;
    gossipsub::Behaviour::new(gossipsub::MessageAuthenticity::Signed(key.clone()), config)
        .map_err(|_| Error::Io)
}

pub(crate) fn network(key: Keypair, flags: u32) -> Result<Swarm<Network>> {
    let peer = key.public().to_peer_id();
    let enabled = |bit| flags & bit != 0;
    let mdns = enabled(MDNS)
        .then(|| mdns::tokio::Behaviour::new(Default::default(), peer))
        .transpose()
        .map_err(|_| Error::Io)?;
    let gossip = enabled(GOSSIP).then(|| gossip(&key)).transpose()?;
    let kad = enabled(KAD).then(|| {
        let mut kad = kad::Behaviour::new(peer, kad::store::MemoryStore::new(peer));
        kad.set_mode(Some(kad::Mode::Server));
        kad
    });
    let limits = connection_limits::ConnectionLimits::default()
        .with_max_pending_incoming(Some(8))
        .with_max_pending_outgoing(Some(MAX_DIALS))
        .with_max_established(Some(32))
        // Hole punching establishes a direct connection before dropping the circuit.
        .with_max_established_per_peer(Some(if enabled(DCUTR) { 2 } else { 1 }));
    // Sandboxed nodes can still use IP addresses without a resolver configuration.
    let (resolver, options) = hickory_resolver::system_conf::read_system_conf().unwrap_or_default();
    let builder = SwarmBuilder::with_existing_identity(key)
        .with_tokio()
        .with_tcp(
            tcp::Config::default().nodelay(true),
            noise::Config::new,
            multiplexer,
        )
        .map_err(|_| Error::Io)?
        .with_quic_config(|mut config| {
            config.max_concurrent_stream_limit = MUX_STREAMS as u32;
            config
        })
        .with_dns_config(resolver, options)
        .with_relay_client(noise::Config::new, multiplexer)
        .map_err(|_| Error::Io)?
        .with_behaviour(|key, relay_client| Network {
            limits: connection_limits::Behaviour::new(limits),
            streams: libp2p_stream::Behaviour::new(),
            identify: identify::Behaviour::new(identify::Config::new(
                "/cl-libp2p/1.0.0".into(),
                key.public(),
            )),
            ping: ping::Behaviour::default(),
            relay_client,
            mdns: mdns.into(),
            kad: kad.into(),
            autonat: enabled(AUTONAT)
                .then(|| autonat::Behaviour::new(peer, Default::default()))
                .into(),
            dcutr: enabled(DCUTR).then(|| dcutr::Behaviour::new(peer)).into(),
            relay_server: enabled(RELAY_SERVER)
                .then(|| relay::Behaviour::new(peer, Default::default()))
                .into(),
            gossip: gossip.into(),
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

fn hostname(name: &str) -> bool {
    let name = name.strip_suffix('.').unwrap_or(name);
    name.len() <= 253
        && name.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
}

/// The destination peer, if any, has already been stripped by `destination`.
pub(crate) fn transport_address(addr: &Multiaddr, dialing: bool) -> Result<()> {
    let mut parts = addr.iter();
    // A reservation still dials the relay, even though we requested a listener.
    let outbound = dialing || matches!(addr.iter().last(), Some(Protocol::P2pCircuit));
    match parts.next() {
        Some(Protocol::Ip4(ip)) if !ip.is_unspecified() => (),
        Some(Protocol::Ip6(ip)) if !ip.is_unspecified() => (),
        Some(Protocol::Dns(name) | Protocol::Dns4(name) | Protocol::Dns6(name))
            if outbound && hostname(&name) => {}
        Some(Protocol::Dnsaddr(name)) if dialing && hostname(&name) && parts.next().is_none() => {
            return Ok(());
        }
        _ => return Err(Error::Invalid),
    }
    let port = match parts.next() {
        Some(Protocol::Tcp(port)) => port,
        Some(Protocol::Udp(port)) if matches!(parts.next(), Some(Protocol::QuicV1)) => port,
        _ => return Err(Error::Invalid),
    };
    if outbound && port == 0 {
        return Err(Error::Invalid);
    }
    match (parts.next(), parts.next(), parts.next()) {
        (None, None, None) | (Some(Protocol::P2p(_)), Some(Protocol::P2pCircuit), None) => Ok(()),
        _ => Err(Error::Invalid),
    }
}

pub(crate) fn destination(text: &str) -> Result<(PeerId, Multiaddr)> {
    let mut address: Multiaddr = text.parse().map_err(|_| Error::Invalid)?;
    let Some(Protocol::P2p(peer)) = address.pop() else {
        return Err(Error::Invalid);
    };
    if !address.is_empty() {
        transport_address(&address, true)?;
    }
    Ok((peer, address))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_routes() {
        let peer = Keypair::generate_ed25519().public().to_peer_id();
        for route in [
            "",
            "/ip4/127.0.0.1/tcp/4001",
            "/ip6/::1/udp/4001/quic-v1",
            "/dns/example.org/tcp/4001",
            "/dns4/localhost/udp/4001/quic-v1",
            "/dns6/example.org/tcp/4001",
            "/dnsaddr/example.org",
        ] {
            let (id, addr) = destination(&format!("{route}/p2p/{peer}")).unwrap();
            assert_eq!(id, peer);
            assert_eq!(addr.to_string(), route);
        }
        for route in [
            "/ip4/0.0.0.0/tcp/1",
            "/ip6/::/tcp/1",
            "/ip4/127.0.0.1/udp/1",
            "/ip4/127.0.0.1/tcp/1/quic-v1",
            "/dns/example..org/tcp/1",
            "/dnsaddr/example.org/tcp/1",
            "/dns4/example.org/tcp/1/p2p-circuit",
        ] {
            assert!(destination(&format!("{route}/p2p/{peer}")).is_err());
        }
    }

    #[test]
    fn only_direct_listeners_can_use_port_zero() {
        let peer = Keypair::generate_ed25519().public().to_peer_id();
        for route in ["/ip4/127.0.0.1/tcp/0", "/ip6/::1/udp/0/quic-v1"] {
            let addr = route.parse().unwrap();
            assert!(transport_address(&addr, false).is_ok());
            assert!(transport_address(&addr, true).is_err());
            let relay = format!("{route}/p2p/{peer}/p2p-circuit").parse().unwrap();
            assert!(transport_address(&relay, false).is_err());
        }
    }

    #[test]
    fn circuit_has_two_peer_ids_but_only_one_hop() {
        let relay = Keypair::generate_ed25519().public().to_peer_id();
        let target = Keypair::generate_ed25519().public().to_peer_id();
        let route = format!("/dns4/example.org/tcp/1234/p2p/{relay}/p2p-circuit");
        let reservation = route.parse().unwrap();
        assert!(transport_address(&reservation, false).is_ok());
        assert!(destination(&route).is_err());
        let dial = format!("{route}/p2p/{target}");
        assert_eq!(destination(&dial).unwrap(), (target, reservation));
        assert!(destination(&format!("{dial}/p2p-circuit/p2p/{relay}")).is_err());
    }
}
