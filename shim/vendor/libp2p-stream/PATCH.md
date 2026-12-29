# Local libp2p-stream patch

Source: `libp2p-stream` 0.5.0-alpha from crates.io, [upstream revision](https://github.com/libp2p/rust-libp2p/tree/7171dce2f90c05ba7892d4ba926abb1881db27c7/protocols/stream). See [LICENSE](LICENSE) from the upstream repository root.

In `src/shared.rs`, remove each stream sender on connection close. Before creating a handler, reclaim senders for dropped handlers that never reached establishment. This bounds sender storage by concurrent connections and pending handlers instead of lifetime churn. See `src/shared/churn.rs` for the regression test.

Use `Control::open_on` to pin each negotiation to its watchdog's connection ID. During hole punching, the relay and direct connection can coexist. Random selection could disconnect the wrong one on timeout.
The local manifest uses upstream runtime dependencies and omits the upstream integration suite and its dev dependencies. When upgrading, check upstream cleanup for both normal close and rejected handlers before replacing the path dependency.
