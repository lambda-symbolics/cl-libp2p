# Native service commands

Send an operation name, a printable ASCII argument (empty unless specified), and a byte payload (empty except for `publish`). Successful mutations return zero bytes. A successful command means local acceptance. For example, after requesting a relay reservation, poll `relay-addresses` to check availability. A disabled service or unknown operation returns `Unsupported`.

Read replies as ASCII except for GossipSub payloads. Split rows on LF, with no trailing separator. Split assignments at the first `=`. Replies fit in 65,536 bytes. Treat advertised metadata and addresses as untrusted peer input.

## Peers

- `identify PEER` returns `agent`, `protocol`, optional `observed`, up to 16 `listen` and up to 64 `supports` assignments, one per row. Text fields are limited to 512 characters with controls and non-ASCII replaced by `?`. Empty, nonprintable and oversized addresses are omitted.
- `ping PEER` returns the last successful round trip in decimal microseconds. Both `identify` and `ping` read caches of 128 peers each. An empty reply means no sample. Cached data can outlive a connection.
- `disconnect PEER` requests closure of all connections to this peer. An absent connection returns `Io`.

Use a bare base58 peer ID for `PEER`. Use a transport multiaddress ending in `/p2p/PEER` for `DEST`.

## Discovery and reachability

- `mdns` lists up to 96 recent unexpired local discoveries. Each row is a peer ID, TAB, and destination. Discovery alone does not request a connection.
- `kad-add DEST` inserts a seed. `kad-bootstrap` starts bootstrap (`Io` without a seed). `kad-find PEER` starts a closest-peers query. Allow fewer than 16 concurrent queries when submitting these commands. `kad-peers` lists routing entries in the same format as `mdns`, stopping at the last complete row that fits. Look for an exact ID match. Results can include neighbours even if the target is unreachable. The routing table also incorporates supported addresses from Identify for peers advertising Kademlia.
- `relay-reserve DEST` requests a circuit listener via the named relay. Duplicate requests and more than eight simultaneous reservations (including pending requests) return `Busy`. `relay-addresses` lists up to 96 active relayed listen addresses including the local `/p2p/PEER` suffix.
- `autonat` returns `unknown`, `private`, or `public ADDRESS`. With DCUtR enabled, watch `hole-punched` and `hole-punch-error` in the logs for automatic direct connection attempts.

## GossipSub

Use 1 to 255 printable ASCII bytes for `TOPIC`, including spaces if needed.

- `subscribe TOPIC` and `unsubscribe TOPIC` change local subscriptions. The limit is 64 concurrent topics.
- `publish TOPIC` accepts up to 64,000 binary bytes. `Busy` indicates no subscribed peer yet or full outbound queues. Delivery is best effort.
- `receive` removes the oldest queued message. Split at the first two LF bytes to get the original publisher ID, topic and arbitrary binary payload, which may be empty. A zero-byte reply means the queue was empty. At most 32 messages are retained. The newest message is discarded on overflow. Oversize messages and invalid topics are also discarded.

## Observability

`stats` returns decimal assignments. `connected` and `queued` are current peer and message counts. `commands` includes the statistics request itself. `errors` counts failed service calls processed by the swarm. `published`, `received` and `dropped` count accepted outbound messages, queued inbound messages and discarded inbound messages. Additional event counters appear on first occurrence.

`logs` returns a snapshot of the last 128 service events, oldest first. Split each row on spaces for `seq=N event=NAME` and an optional `peer=PEER`. Sequence numbers are local to the node. Logs omit application payloads and peer-supplied text.
