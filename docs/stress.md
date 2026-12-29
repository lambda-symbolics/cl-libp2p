# Native loopback stress test

From the repository root on macOS or Linux:

```sh
nix build
nix develop -c bash tests/stress.sh
```

Pass a different shim installation as the first argument to `tests/stress.sh`.
For a longer run, set `CONNECTIONS` (minimum 4097) and `STRESS_TIMEOUT`
(default `5m`, for the whole executable):

```sh
nix develop -c env CONNECTIONS=12000 STRESS_TIMEOUT=15m bash tests/stress.sh
```

The C harness exercises the exported ABI in one process:

1. Fill all 16 node slots, close one and reuse it. Register 16 protocols.
   Check for `BUSY` at each limit. Fill the 64-request queue 64 times,
   cancel every request and collect each ID exactly once, in any order.
2. Close 64 servers with a pending accept, a blocked read and a blocked
   event consumer. Check for `BUSY` before close, then `CLOSED` from both
   threads and `HANDLE` on stale streams.
3. Keep one listener alive for 5120 connections. Use a fresh dial-only node
   per connection, verify a byte over each negotiated stream, close both
   ends and check for an empty peer snapshot at sampling points. Allow up
   to 70 seconds for disconnects, including the 60-second swarm idle timeout.
   Validate overflow notices separately from request completions.

Read the current process RSS in KiB from Mach task info or `/proc/self/statm`
after every 512 connections and at the end of churn. Fail on growth above
16 MiB relative to the first 512 connections. This allowance accommodates
allocator and thread caches. Review the series for slower growth too.
For allocation-level diagnostics, run the separate sanitizer checks in
[DEVELOPMENT.md](../DEVELOPMENT.md).
