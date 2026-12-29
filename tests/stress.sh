#!/usr/bin/env bash
set -euo pipefail

shim=$(realpath "${1:-result}")
bin=$(mktemp -d)
trap 'rm -rf "$bin"' EXIT
"$CC" -std=c11 -O2 -Wall -Wextra -Werror -pthread -I"$shim/include" \
    -DCONNECTIONS="${CONNECTIONS:-5120}" tests/stress.c \
    -L"$shim/lib" -lclp2p -Wl,-rpath,"$shim/lib" -o "$bin/stress"
timeout -k 5s "${STRESS_TIMEOUT:-5m}" "$bin/stress"
