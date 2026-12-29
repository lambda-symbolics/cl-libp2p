# Lisp client services

Use `:services` with `make-node` or `with-node` to select optional behaviours.
The default is `nil`. Identify and Ping run automatically. For example, to
subscribe and seed Kademlia from a known peer:

```lisp
(defun run-client (seed)
  (p2p:with-node (node :listen "/ip4/127.0.0.1/udp/0/quic-v1"
                       :services '(:kad :gossipsub))
    (p2p:subscribe node "updates")
    (p2p:connect node seed)
    (p2p:kad-add node seed)
    (p2p:kad-bootstrap node)
    (loop repeat 100
          do (multiple-value-bind (data topic sender) (p2p:receive-message node)
               (when data
                 (format t "~A: ~D bytes from ~A~%"
                         topic (length data) (p2p:peer-id sender))
                 (return data)))
             (sleep 0.1))))
```

Pass a dialable multiaddress ending in `/p2p/ID` as `seed`. Use string,
`multiaddress` or `peer` values for addresses. For a target, use a peer ID
string, a full address, a `peer` or a `node`. All calls below take the
local node first. Mutations return `t` on local acceptance. Network results
arrive asynchronously. Catch `p2p:p2p-error` for service errors and
`p2p:unsupported-protocol` for disabled services.

## Connected peers

* `(p2p:identify node target)` returns an `identity-info` snapshot, or `nil`
  before receipt. Read `identity-agent` and `identity-protocol` for version
  strings, `identity-observed` for the local address reported by the peer,
  `identity-listen` for the peer's listening multiaddresses and
  `identity-supports` for a list of protocol strings. Missing fields are
  `nil`. Treat all peer claims as untrusted.
* `(p2p:ping node target)` returns the last round-trip sample in integer
  microseconds or `nil` before the first sample.
* `(p2p:disconnect node target)` requests disconnection. Read
  `p2p:connected-peers` for a fresh snapshot.

## Discovery and reachability

* With `:mdns`, use `(p2p:mdns-peers node)` for local network discoveries.
* With `:kad`, supply seed addresses via `(p2p:kad-add node address)` and
  start `(p2p:kad-bootstrap node)`. Use `(p2p:kad-find node target)` to
  start a closest-peers lookup. Inspect `(p2p:kad-peers node)` for known
  peers. Both discovery snapshots return a list of `peer` objects, one per
  address. Choose discoveries according to your dial policy.
* With `:autonat`, read `(p2p:autonat-status node)` for two values:
  `:unknown`, `:private` or `:public`, and a public multiaddress or `nil`.
* Request a reservation via `(p2p:relay-reserve node address)`. Read
  `(p2p:relay-addresses node)` for a list of active local circuit
  multiaddresses. Enable `:relay-server` to serve reservations for others,
  and `:dcutr` to attempt direct upgrades on relayed connections.

## GossipSub and diagnostics

With `:gossipsub`, pass 1 to 255 printable ASCII characters as the topic in
`(p2p:subscribe node topic)` and `(p2p:unsubscribe node topic)`. Publish
via `(p2p:publish node topic data)` with a simple `(unsigned-byte 8)` vector
of up to 64000 bytes. Handle `p2p:busy` while waiting for remote
subscriptions to propagate. Apply a deadline when retrying.

Poll `(p2p:receive-message node)` for three values: the binary payload,
topic string and originating `peer`. An empty queue yields `nil`. An empty
payload is a zero-length vector.

Use `(p2p:node-stats node)` for a string-to-integer alist of counters,
including `published`, `received` and `dropped`. Read `(p2p:node-logs node)`
for a snapshot of recent records, each a string-to-string alist. Look up
keys with `assoc` and `:test #'string=`. See [native service details](services.md)
for queue limits and [the loopback tests](../tests/services.lisp) for examples.
