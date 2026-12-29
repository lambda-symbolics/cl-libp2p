#!/usr/bin/env bash
# Run `bash tests/linux.sh` on the local Docker context (OrbStack on macOS).
# Use `bash tests/linux.sh prepare` to cache the toolchain and vendored crates.
# After prepare and check, run `bash tests/linux.sh mdns` for offline discovery.
# Use `bash tests/linux.sh stress` for the offline native stress harness.
# Only send build inputs, without bind mounts or host credentials. Docker provides
# isolation because the Nix sandbox needs privileges unavailable in a container.
# Remove the cache with `docker volume rm clp2p-linux-nix` when finished.
set -euo pipefail
cd "$(dirname "$0")/.."

image=nixos/nix@sha256:c6d705b3a31501522d4492c4c136d785618a593ea0f30a6be1cbf3e5d8e0fc90
export COPYFILE_DISABLE=1
network=bridge
if [[ ${1:-check} == stress ]]; then network=none; fi
if [[ ${1:-check} == mdns ]]; then
    network=$(docker network create --internal --opt com.docker.network.bridge.gateway_mode_ipv4=isolated "clp2p-mdns-$$")
    trap 'docker network rm "$network" >/dev/null' EXIT
fi
tar --no-xattrs -cf - flake.nix flake.lock cl-libp2p.asd src/*.lisp tests/*.lisp tests/stress.c \
    shim/Cargo.{toml,lock} shim/{include,src,tests,vendor} \
    shim/fuzz/{Cargo.toml,fuzz_targets} |
    docker run --rm -i --network "$network" --workdir /build --volume clp2p-linux-nix:/nix \
        -e 'NIX_CONFIG=experimental-features = nix-command flakes
sandbox = false
cores = 8
max-jobs = 2' "$image" bash -euc '
        tar -xf -
        uname -sm
        nix --version
        case $1 in
            prepare)
                nix develop -c rustc -Vv
                nix build --no-link .#default.cargoDeps ;;
            check) nix flake check -L ;;
            stress)
                nix build --offline --out-link stress-result
                nix develop --offline -c cc -pthread -Wall -Wextra -Werror -Istress-result/include \
                    tests/stress.c -Lstress-result/lib -Wl,-rpath,"$PWD/stress-result/lib" -lclp2p -o stress
                ./stress ;;
            mdns)
                nix build --offline
                export CLP2P_LIBRARY=$PWD/result/lib/libclp2p.so
                nix develop --offline -c sbcl --script /dev/stdin <<"LISP"
(require :asdf)
(asdf:load-asd (truename "cl-libp2p.asd"))
(asdf:load-system "cl-libp2p")
(defun discovered (node other)
  (find (p2p:peer-id other) (p2p:mdns-peers node) :key (function p2p:peer-id) :test (function string=)))
(let* ((host (uiop:hostname))
       (ip (with-open-file (in "/etc/hosts")
             (loop for line = (read-line in nil) while line
                   for fields = (uiop:split-string line)
                   when (member host (rest fields) :test (function string=)) return (first fields))))
       (listen (format nil "/ip4/~A/tcp/0" (or ip (error "Missing container IP")))))
  (p2p:with-node (a :listen listen :services (list :mdns))
    (p2p:with-node (b :listen listen :services (list :mdns))
      (assert (string/= (p2p:peer-id a) (p2p:peer-id b)))
      (loop repeat 300
            when (and (discovered a b) (discovered b a))
              return (format t "Mutual mDNS discovery: ~A and ~A~%"
                             (p2p:node-address a) (p2p:node-address b))
            do (sleep 0.1)
            finally (error "mDNS timeout: ~S ~S" (p2p:mdns-peers a) (p2p:mdns-peers b))))))
LISP
                ;;
            *) echo "usage: $0 [prepare|check|mdns|stress]" >&2; exit 2 ;;
        esac
    ' "$0" "${1:-check}"
