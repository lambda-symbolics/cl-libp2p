# Transports and addresses

Use a specific IPv4 or IPv6 address to listen. Choose port `0` to request
an available port. Use the actual port and append `/p2p/<peer-id>` to dial.

| Transport | Listen | Dial |
| --- | --- | --- |
| TCP, Noise, Yamux | `/ip4/127.0.0.1/tcp/0` | `/ip4/127.0.0.1/tcp/4001/p2p/<peer-id>` |
| QUIC v1 | `/ip6/::1/udp/0/quic-v1` | `/ip6/::1/udp/4001/quic-v1/p2p/<peer-id>` |

For outbound addresses, substitute `/dns/example.org`, `/dns4/example.org`
or `/dns6/example.org` for the IP component. Use ASCII DNS names, including
Punycode for international names. For TXT-based discovery, dial
`/dnsaddr/example.org/p2p/<peer-id>`. DNS uses the system resolver configuration.
If it is unavailable, use numeric IP addresses. To refer to a peer by ID
alone, use `/p2p/<peer-id>`.

## Circuit Relay v2

Every node can use a relay. Enable the relay server only on a node that
should forward traffic for others. To reserve a circuit, specify the relay's
reachable address, its peer ID and `/p2p-circuit`, for example:

```text
/ip4/192.0.2.1/tcp/4001/p2p/<relay-id>/p2p-circuit
```

To dial the reservation holder, append that peer's ID:

```text
/ip4/192.0.2.1/tcp/4001/p2p/<relay-id>/p2p-circuit/p2p/<peer-id>
```

Use a single relay hop. The endpoints negotiate Noise and Yamux over the circuit.

## Node flags

Identify, Ping, application streams and the relay client are always active.
Combine the following native options by bitwise OR at node creation:

| Bit value | Protocol |
| ---: | --- |
| 1 | mDNS for local network discovery |
| 2 | Kademlia in server mode, with an in-memory store |
| 4 | AutoNAT v1 for reachability checks |
| 8 | DCUtR to attempt a direct connection through NAT after relaying |
| 16 | Circuit Relay v2 server |
| 32 | GossipSub with signed messages |

Each swarm accepts up to 32 established connections. With DCUtR enabled,
a peer may have two simultaneous connections to allow a direct connection
and a circuit to overlap. Otherwise the limit is one per peer.
