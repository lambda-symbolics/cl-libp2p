# cl-libp2p

Write Common Lisp protocols over authenticated libp2p streams. Use TCP with
Noise and Yamux, QUIC v1 or relayed circuits. Each node has a Tokio runtime
and one Bordeaux Threads dispatcher. Identify and Ping run by default.

## Quick start

From the repository root, build the shared library and start SBCL:

```sh
nix build
nix develop -c sbcl
```

```lisp
(require :asdf)
(asdf:load-asd (truename "cl-libp2p.asd"))
(asdf:load-system "cl-libp2p")
```

For a separate installation, set `CLP2P_LIBRARY` to the absolute path of
libclp2p (development ABI 0) before creating the first node. The default is `result/lib`.

Define a one-byte echo protocol and call it over a binary Gray stream:

```lisp
(p2p:define-protocol echo-byte "/example/1" (stream peer)
  (declare (ignore peer))
  (write-byte (read-byte stream) stream))

(p2p:with-node (server :listen "/ip4/127.0.0.1/tcp/0")
  (p2p:with-node (client)
    (p2p:register-protocol server #'echo-byte)
    (p2p:with-open-stream (stream client (p2p:make-peer server) "/example/1")
      (write-byte 42 stream)
      (read-byte stream)))) ; => 42
```

## Node configuration

Omit `:identity` for a fresh key or pass a path in a private directory to
load or create an Ed25519 key. See [identity storage](docs/identity.md).
Use [the peerstore](docs/peerstore.md) to remember addresses and reconnect.

```lisp
(p2p:with-node (node :listen "/ip4/127.0.0.1/udp/0/quic-v1"
                     :services '(:kad :gossipsub))
  (p2p:subscribe node "example")
  (values (p2p:node-address node) (p2p:node-stats node)))
```

Choose services explicitly: `:mdns`, `:kad`, `:autonat`, `:dcutr`,
`:relay-server` and `:gossipsub`. See [transports](docs/network.md),
[the Lisp API](docs/client.md) and [native service commands](docs/services.md).

## Peers
Use `p2p:make-peer` with a node, a full address including `/p2p/<peer-id>`
or a bare ID. An ID alone requires an existing connection. Pass a peer,
a `p2p:multiaddress` or a full address string to `connect` or `open-stream`.
Use `p2p:peer-id` for the ID string and `p2p:addresses` for a list of known
listening multiaddresses. Convert an address with `p2p:address-string`.
Omit `:listen` for dial-only nodes.

## Serving a protocol

Register before dialing. For automatic handling, pass a defined function
or a protocol string and `:handler` accepting a stream and peer. Each
registered handler has one serial acceptor thread. The stream closes on
return or error. Pass `:on-error` a function of one condition to replace
the default warning. If the callback itself fails, expect a warning rather
than another callback. Closing the node interrupts accepts and stream I/O.
After redefining a protocol, use the new function for future registrations.
Existing acceptors keep their installed handler. After transient accept errors,
they retry with a short, interruptible delay. On external node close, wait for
the dispatcher and serial acceptors to exit before shutting down the executor.
Inline handlers should return promptly on shutdown.

For concurrent handling, pass `:executor` a function that schedules a
zero-argument thunk exactly once or signals an error on rejection. With
`cl-libp2p/jobpond`, use `(cl-libp2p.jobpond:protocol-executor pool)`.
Keep the pool running until accepted jobs finish.

For manual handling, register just the protocol string. Use
`(p2p:with-accepted-stream (stream server "/example/1") ...)` or call
`p2p:accept-stream-async` and `p2p:await`. Keep an accept pending because
excess inbound streams can be dropped.

## Requests and lifetime

Use `p2p:connect`, `p2p:open-stream` or `p2p:accept-stream` to block, or
append `-async` to obtain a request. Opening a stream also connects if needed.
Check `p2p:request-ready-p` or call `p2p:await` for the result: `t` for
connect, a `p2p:peer-stream` for open or accept. Multiple waiters share the
same result and stream.

If a blocking call unwinds before returning, cancellation is best effort.
The dispatcher releases late streams without delaying unwinding. With
`-async`, you own the request even if you interrupt a call to `await`.

- Specify timeouts in seconds or `nil` for no caller deadline. Accepts default
  to `nil`, connects, opens and octet transfers to 10 seconds. Transport
  limits still apply. A timeout on `await` limits only that wait. Catch `p2p:timeout` and
  check `p2p:error-operation` for `:await` before waiting again.
- Call `p2p:cancel` to request cancellation. If it returns true, expect
  `p2p:cancelled` on completion. If completion won, collect the result
  and close any unwanted stream. A dial or negotiation can finish remotely.
  After 60 seconds of stalled negotiation, only the affected connection closes.
- Handle `p2p:busy` by reducing concurrency. Each node supports up to
  64 uncollected native requests and one pending accept per protocol.
- Use `p2p:close-stream` when finished. Use `p2p:with-node` or explicitly
  call `p2p:close-node` to release all streams and wake pending callers
  with `p2p:closed`. Catch `p2p:p2p-error` for all shim errors.

Use Common Lisp `read-byte`, `write-byte`, `read-sequence`, `write-sequence`
and `close`. Read sequences up to the requested end or EOF. Writes are
unbuffered on the Lisp side. For partial transfers and explicit deadlines,
use `p2p:read-octets` and `p2p:write-octets`. Supply a simple octet vector
and optionally `:start` and exclusive `:end` for up to 65536 bytes per call.
Keep the buffer exclusive until return. Advance by the returned count on
partial transfers. A zero read on a nonempty span means EOF. One reader and
one writer may run concurrently. See [tests/api.lisp](tests/api.lisp).

## Peer events

```lisp
(p2p:do-events (event node)
  (typecase event
    (p2p:peer-connected (format t "Connected: ~A~%" (p2p:peer-id event)))
    (p2p:event-overflow (print (mapcar #'p2p:peer-id (p2p:connected-peers node))))))
```

Exit with `return`, node closure or an optional per-event `:timeout`.
Use `p2p:connected-peers` for a fresh snapshot independent of the queue.

Call `(p2p:next-event node)` to consume one notice, or pass `:timeout 0`
to poll. A timed wait returns `nil` on expiry. Use `p2p:peer` to obtain a peer
object from connection events, or `p2p:peer-id` for its ID string. Treat
`p2p:event-overflow` as a gap in history. Slow consumers can lose notices
from the bounded queues, independently of request completions.

For optional Jobpond integration, make `cl-jobpond` available to ASDF and
load `cl-libp2p/jobpond`. After receiving an event, choose either:

```lisp
(cl-libp2p.jobpond:submit-event event pool handler)
(cl-libp2p.jobpond:send-event event mailbox :id delivery-id
                                          :sender "network" :receiver "app")
```

Supply your own worker pool or mailbox. For mailbox retries reuse the same
delivery ID and payload. The records are `(:connected peer-id)`,
`(:disconnected peer-id)` or `(:overflow)`. See [tests/jobpond.lisp](tests/jobpond.lisp)
for delivery and acknowledgement, and [DEVELOPMENT.md](DEVELOPMENT.md) for checks.
