# cl-libp2p development guide

## Architecture

- Implement the public API and application protocol handlers in Common Lisp.
  Expose negotiated streams so Lisp users can add protocols without changing
  Rust code.
- Keep the libp2p swarm, Tokio runtime and live network objects in Rust.
- Keep the versioned C ABI small enough to review in full. Isolate CFFI
  declarations from the public Lisp API.
- Rebuild the shim and reload Lisp in a fresh process after changing the ABI.
- Submit connect, open and accept through the ABI. In [events.rs](shim/src/events.rs),
  reserve one completion slot per outstanding request. Keep the node and its
  runtime out of spawned tasks. Attach stream handles at collection time.
  Bound unfinished negotiations independently of caller deadlines. Disconnect
  only the affected connection on negotiation timeout.
- Use one Bordeaux Threads dispatcher per node in [api.lisp](src/api.lisp).
  Publish requests under the node lock before dispatching results. Release
  the lock before waiting in C, joining a thread or signalling an error.
  Keep peer notices separate from completions. Run application code on
  caller threads, serial protocol acceptors or a caller-provided executor.
  Use the native peer snapshot to recover from dropped notices. During shutdown,
  wake acceptors and snapshot threads under the registration lock before joining.
  Release abandoned stream completions outside the node lock.
- Transfer octets directly from Lisp threads through [ffi.lisp](src/ffi.lisp).
  Keep the dispatcher out of the data path.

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
See [the stream patch](shim/vendor/libp2p-stream/PATCH.md) for the sender
cleanup required under connection churn. Test new releases against the
[standalone Go and Rust peers](tests/interop/README.md) and run the
[stress harness](docs/stress.md). On a Docker host run `bash tests/linux.sh`
for the native Linux flake checks.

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

### Building and testing

Use Nix with flakes enabled. From the repository root:

```sh
nix build
nix flake check -L
```

`nix build` compiles the release shim, runs the Rust tests and installs
`result/include/clp2p.h` and `result/lib/libclp2p.so` (`libclp2p.dylib` on
macOS). Use `nix flake check` for rustfmt, Clippy, C and CFFI loopbacks and
[public API tests](tests/api.lisp), including cancellation, shutdown and
out-of-order completion. Run `nix develop` for the pinned Rust and Lisp tools.

To run the public tests interactively after `nix build`, start SBCL with
`nix develop -c sbcl` in the repository root:

```lisp
(require :asdf)
(asdf:load-asd (truename "cl-libp2p.asd"))
(asdf:test-system "cl-libp2p")
```

For the [optional adapter tests](tests/jobpond.lisp), make `cl-jobpond.asd`
visible to ASDF and run `(asdf:test-system "cl-libp2p/jobpond")` separately.

Load the shared library from `result/lib`.
Keep it loaded until process exit. See [the ABI contract](shim/include/clp2p.h)
for buffer ownership, limits and status codes, and [the CFFI test](shim/tests/cffi.lisp)
for a complete loopback exchange. Both peers use fresh identities, TCP, Noise
and Yamux. Register a protocol before opening a stream to the listening node's
full address. Handle partial transfers in both directions.

Run the RustSec audit and nightly checks from the same directory. These
commands need network access for advisories and Cargo dependencies.

```sh
nix develop -c cargo audit --file shim/Cargo.lock
nix develop .#nightly -c cargo miri test --manifest-path shim/Cargo.toml \
  --target-dir shim/target/nix-miri --locked buffer::
(cd shim && nix develop ..#nightly -c cargo fuzz run --dev abi -- -runs=1000 -max_len=512)
nix develop .#nightly -c bash shim/tests/sanitize.sh asan
nix develop .#nightly -c bash shim/tests/sanitize.sh tsan
```

Use the nightly shell's LLVM Clang for the C harness. Apple Clang can emit
calls missing from Rust's ASan runtime. Review the macOS-only
[LSan suppressions](shim/tests/lsan-macos.supp) when upgrading the toolchain
or dependencies. Without them, `ASAN_OPTIONS=detect_leaks=1 shim/target/asan`
reported 800 bytes of Darwin thread-local storage after 1, 10 and 100 cycles
on arm64. The `futures-timer` helper runs for the life of the process.

CI is configured for Linux. For macOS, run the checks locally and record
`rustc -Vv` in each shell, the C compiler and SBCL versions.
The fuzz smoke test covers ABI sequences and malformed text with valid
storage. It does not exercise libp2p's wire decoders.
