# cl-libp2p

Write Common Lisp protocols over authenticated libp2p streams. The current
transport is IPv4 or IPv6 TCP with Noise and Yamux. Each node has a fresh
identity, a Rust Tokio runtime and one Bordeaux Threads dispatcher.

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
libclp2p (ABI v2) before creating the first node. The default is `result/lib`.

Start an asynchronous accept, open a stream synchronously and send one byte:

```lisp
(p2p:with-node (server :listen "/ip4/127.0.0.1/tcp/0")
  (p2p:with-node (client)
    (p2p:register-protocol server "/example/1")
    (let* ((request (p2p:accept-stream-async server "/example/1"))
           (out (p2p:open-stream client (p2p:node-address server) "/example/1"))
           (in (p2p:await request))
           (byte (make-array 1 :element-type '(unsigned-byte 8) :initial-element 42)))
      (assert (= 1 (p2p:write-octets out byte)))
      (setf (aref byte 0) 0)
      (assert (= 1 (p2p:read-octets in byte)))
      (values (aref byte 0) (p2p:stream-peer in)))))
```

Use the full listening address including `/p2p/<peer-id>`. Omit `:listen`
for dial-only nodes. Register protocols before dialing. Keep an accept pending
for each active protocol because excess inbound streams can be dropped.

## Requests and lifetime

Use `p2p:connect`, `p2p:open-stream` or `p2p:accept-stream` to block, or
append `-async` to obtain a request. Opening a stream also connects if needed.
Check `p2p:request-ready-p` or call `p2p:await` for the result: `t` for
connect, a `p2p:peer-stream` for open or accept. Multiple waiters share the
same result and stream.

- Specify timeouts in seconds. Network operations default to 10 seconds.
  A timeout on `await` limits only that wait. Catch `p2p:p2p-timeout` and
  check `p2p:error-operation` for `:await` before waiting again.
- Call `p2p:cancel` to request cancellation. If it returns true, expect
  `p2p:p2p-cancelled` on completion. If completion won, collect the result
  and close any unwanted stream. A dial or negotiation can finish remotely.
- Handle `p2p:p2p-busy` by reducing concurrency. Each node supports up to
  64 uncollected native requests and one pending accept per protocol.
- Use `p2p:close-stream` when finished. Use `p2p:with-node` or explicitly
  call `p2p:close-node` to release all streams and wake pending callers
  with `p2p:p2p-closed`. Catch `p2p:p2p-error` for all shim errors.

Read and write directly on application threads. Supply a simple octet vector
and optionally `:start` and exclusive `:end` for up to 65536 bytes per call.
Keep the buffer exclusive until return. Advance by the returned count on
partial transfers. A zero read on a nonempty span means EOF. One reader and
one writer may run concurrently. See [tests/api.lisp](tests/api.lisp).

## Peer events

Call `(p2p:next-event node)` to consume one notice, or pass `:timeout 0`
to poll. A timed wait returns `nil` on expiry. Use `p2p:peer` on
`p2p:peer-connected` and `p2p:peer-disconnected` events. Treat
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
