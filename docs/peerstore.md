# Remembering peers and reconnecting

Each node keeps an in-memory history of up to 256 peers. Use `known-peers`
for the most recently updated peers first, and `connected-peers` for a live
snapshot of authenticated connections. A known peer can be offline or have
only an unverified address supplied by the application.

```lisp
(p2p:with-node (server :listen "/ip4/127.0.0.1/tcp/0")
  (p2p:with-node (client)
    (let ((seed (p2p:remember-peer client (p2p:node-address server)
                                   :metadata "bootstrap")))
      (p2p:reconnect client (p2p:peer-id seed) :timeout 3)
      (p2p:peer-info client seed))))
```

Pass a node, peer, bare peer ID string or multiaddress ending in `/p2p/ID`
to `remember-peer`, `peer-info`, `forget-peer` or `reconnect` after the
local node argument. Use `remember-peer` to add an address or associate
up to 1,024 characters of application metadata with an ID. Omit `:metadata`
to preserve it, or pass `:metadata nil` to clear it. As with `make-peer`,
transport validation happens at dial time.

For each submitted connect or open, the node records the explicit address,
even if the operation later fails. For inbound connections only the peer ID
is known. Use `peer-info` to inspect a snapshot, or expect `nil` for an
unknown peer. The property list contains:

- `:peer`: a peer with its most recently recorded address, if any.
- `:addresses`: up to eight distinct multiaddresses, newest first.
- `:metadata`: the application string or `nil`.
- `:connections`: the count of observed transitions to connected.
- `:last-connected` and `:last-disconnected`: Common Lisp universal times,
  or `nil` for unobserved transitions. Notices may lag a dial completion or
  be lost during overflow.

Call `reconnect` explicitly to try saved addresses in order. On an invalid
address or I/O error, try the next address with the remaining time. The
default timeout is 10 seconds across all attempts. Pass `nil` for no deadline.
Expect `t` on success and a `p2p-error` with status `:unknown-address` when
there is no saved address. Use trusted configuration when selecting dial
targets. Authentication checks the peer ID at connection time.

At capacity, a new entry replaces the least recently updated peer, including
its metadata and history. Use `forget-peer` to remove one entry explicitly.
This leaves live connections alone. Future dials or connection transitions
can add the peer again.