# cl-libp2p development guide

## Architecture

- Implement the public API and application protocol handlers in Common Lisp.
  Expose negotiated streams so Lisp users can add protocols without changing
  Rust code.
- Keep the libp2p swarm, Tokio runtime and live network objects in Rust.
- Keep the versioned C ABI small enough to review in full. Isolate CFFI
  declarations from the public Lisp API.

## Safety

Treat all peer input as hostile.

### Unsafe Rust

- Forbid unsafe code in the networking core with `#![forbid(unsafe_code)]`.
  Confine unsafe operations to the FFI adapter. Prefer a copy over extending
  a borrow across the boundary.
- Deny `unsafe_op_in_unsafe_fn` and Clippy's `undocumented_unsafe_blocks`.
  Use the smallest possible unsafe block. Explain in a `SAFETY:` comment why
  each operation is valid, including which guarantees come from the caller.
- Document caller obligations under `# Safety` on unsafe functions and in
  the C header. Review each change against the Lisp call site as well as
  the Rust implementation.

### FFI boundary

- Check ABI compatibility at load time. Use fixed-width status codes and
  generational integer handles for nodes and streams. Reject stale, closed
  and wrong-kind handles. Keep objects alive for in-flight operations even
  when another thread closes the handle.
- Use caller-owned byte buffers with explicit lengths and capacities. Check
  nulls, bounds and arithmetic before accessing memory. Define zero-length
  and short-buffer behavior. Never write past capacity or free memory
  allocated by the other runtime.
- On the Lisp side, use foreign storage or pin the underlying bytes for the
  entire call. Ensure valid, non-overlapping input and output ranges. Rust
  must copy any data needed after return, including data queued for Tokio.
- Poll events from Lisp threads. Never call Lisp from Rust worker threads.
  Close resources explicitly with `unwind-protect` and make repeated cleanup
  safe. Wake blocked callers on shutdown.
- Return errors as status codes and translate them into Lisp conditions.
  Contain unwinding panics at each ABI entry point. Invalidate affected
  state rather than continuing with potentially broken invariants.
- Bound connections and streams globally and per peer. Limit message sizes
  before allocation. Bound queues by count and bytes, define backpressure
  behavior and set deadlines for network operations.

## Testing and release checks

For implementation changes, run the applicable checks in CI on supported
platforms. Record the toolchain, target and any coverage gaps. A skipped
check is not a pass.

- Run Clippy, Rust tests and end-to-end Lisp/CFFI tests. Exercise forced GC,
  stale handles, short buffers, queue saturation and shutdown during I/O.
- Run **AddressSanitizer** on the instrumented Rust adapter and a native
  harness that calls the exported ABI. Exercise repeated open, transfer,
  cancel and close cycles. Enable leak detection where supported.
- Run **ThreadSanitizer** separately on concurrent poll, send, close and
  shutdown tests. Use **Miri** for isolated Rust tests of pointer handling
  and buffer conversions without a live Lisp runtime or network.
- Fuzz peer-controlled decoding and sequences of ABI calls with valid backing
  storage. Check the dependency lockfile against RustSec with `cargo audit`.

Block release on unresolved safety findings. Add a reproducing test for
confirmed defects. Passing these checks supplements manual review of the
unsafe code and its callers.
