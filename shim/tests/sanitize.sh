#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

case ${1:-} in
  asan) sanitizer=address; export ASAN_OPTIONS=detect_leaks=1 ;;
  tsan) sanitizer=thread ;;
  *) echo "usage: $0 asan|tsan" >&2; exit 2 ;;
esac

host=$(rustc --print host-tuple)
dir="$PWD/target/$sanitizer/$host/debug"
export RUSTFLAGS="-Zsanitizer=$sanitizer"
if [[ $host == *-apple-darwin ]]; then
  # Use one copy of the Rust nightly runtime for both C and Rust.
  rt=$(rustc --print target-libdir)
  link=(-L"$rt" "-lrustc-nightly_rt.$1" "-Wl,-rpath,$rt")
  export LSAN_OPTIONS=suppressions=tests/lsan-macos.supp
else
  RUSTFLAGS+=" -Zexternal-clangrt"
  link=("-fsanitize=$sanitizer")
fi

"$SAN_CC" --version
cargo build --locked -Zbuild-std --target "$host" --target-dir "target/$sanitizer"
"$SAN_CC" -Iinclude -Wall -Wextra -Werror -pthread -fsanitize="$sanitizer" \
  -c tests/abi.c -o "target/$1.o"
"$SAN_CC" -pthread "target/$1.o" "${link[@]}" -L"$dir" -lclp2p \
  "-Wl,-rpath,$dir" -o "target/$1"
"target/$1"
