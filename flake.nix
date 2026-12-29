{
  description = "Rust libp2p shim for Common Lisp";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = { nixpkgs, rust-overlay, ... }:
    let
      forSystems = nixpkgs.lib.genAttrs [ "aarch64-darwin" "aarch64-linux" "x86_64-linux" ];
      perSystem = forSystems (system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
          inherit (pkgs) lib stdenv rustPlatform;
          manifest = (builtins.fromTOML (builtins.readFile ./shim/Cargo.toml)).package;
          library = "libclp2p${stdenv.hostPlatform.extensions.sharedLibrary}";
          sbcl = pkgs.sbcl.withPackages (p: [ p.cffi p.bordeaux-threads p.trivial-gray-streams ]);
          lispSource = lib.fileset.toSource {
            root = ./.;
            fileset = lib.fileset.unions [ ./cl-libp2p.asd ./src ./tests ];
          };
          shim = rustPlatform.buildRustPackage {
            pname = manifest.name;
            inherit (manifest) version;
            src = lib.fileset.toSource {
              root = ./shim;
              fileset = lib.fileset.unions [
                ./shim/Cargo.toml ./shim/Cargo.lock ./shim/src ./shim/include
                ./shim/vendor
                ./shim/fuzz/Cargo.toml ./shim/fuzz/fuzz_targets
              ];
            };
            cargoLock.lockFile = ./shim/Cargo.lock;
            nativeBuildInputs = [ pkgs.pkg-config ] ++ lib.optional stdenv.hostPlatform.isDarwin pkgs.fixDarwinDylibNames;
            buildInputs = [ pkgs.aws-lc ];
            installPhase = ''
              runHook preInstall
              install -Dm755 target/${stdenv.hostPlatform.rust.rustcTarget}/release/${library} "$out/lib/${library}"
              install -Dm644 include/clp2p.h "$out/include/clp2p.h"
              runHook postInstall
            '';
          };

          nightly = (rust-overlay.lib.mkRustBin { } pkgs).nightly."2026-08-14".minimal.override {
            extensions = [ "rust-src" "miri" ];
          };
        in {
          packages.default = shim;
          checks = {
            loopback = pkgs.runCommandCC "clp2p-loopback" {
              nativeBuildInputs = [ sbcl ];
              __darwinAllowLocalNetworking = true;
            } ''
              export HOME=$TMPDIR
              sbcl --version
              $CC --version
              $CC -Wall -Wextra -Werror -pthread -I${shim}/include ${./shim/tests/abi.c} \
                -L${shim}/lib -lclp2p -Wl,-rpath,${shim}/lib -o abi
              ./abi
              sbcl --script ${./shim/tests/cffi.lisp} ${shim}/lib/${library}
              cd ${lispSource}
              export CLP2P_LIBRARY=${shim}/lib/${library}
              sbcl --non-interactive --eval '(require :asdf)' \
                --eval '(asdf:load-asd (truename "cl-libp2p.asd"))' \
                --eval '(asdf:test-system "cl-libp2p")'
              touch "$out"
            '';
            lint = stdenv.mkDerivation {
              name = "clp2p-lint";
              inherit (shim) src cargoDeps;
              nativeBuildInputs = with pkgs; [ cargo rustc rustfmt clippy rustPlatform.cargoSetupHook pkg-config ];
              buildInputs = [ pkgs.aws-lc ];
              buildPhase = ''
                rustc -Vv
                cargo fmt --all --check
                cargo clippy --frozen --workspace --all-targets -- -D warnings
              '';
              installPhase = ''touch "$out"'';
            };
          };
          devShells.default = pkgs.mkShell {
            packages = with pkgs; [ cargo rustc rustfmt clippy cargo-audit sbcl ];
          };
          devShells.nightly = pkgs.mkShell {
            packages = [ nightly pkgs.cargo-fuzz ];
            SAN_CC = "${pkgs.llvmPackages_21.clang}/bin/clang";
          };
        });
    in {
      packages = forSystems (system: perSystem.${system}.packages);
      checks = forSystems (system: perSystem.${system}.checks);
      devShells = forSystems (system: perSystem.${system}.devShells);
    };
}
