# Loopback interoperability

From the repository root, build the shared library and two standalone peers:

```sh
nix build
nix shell nixpkgs#go -c go build -C tests/interop/go -mod=readonly -o ../target/go-peer .
nix develop -c cargo build --locked --manifest-path tests/interop/Cargo.toml --target-dir tests/interop/target
nix develop -c sbcl --script tests/interop/run.lisp
```

The builds may download dependencies. For repeat runs, use only the last
command. Set `CLP2P_LIBRARY` to an absolute path to test a different build.

Each peer listens on an ephemeral IPv4 loopback TCP port for up to 30 seconds.
Lisp dials the advertised peer ID and sends three binary octets over a negotiated
stream. After replying in reverse order, the peer opens a second stream back to
Lisp on the same connection and checks a one-byte exchange. Lisp checks the
remote ID on both streams and requires a successful peer exit. Expect one PASS
line each for go-libp2p and rust-libp2p. Neither peer links to the shim.
