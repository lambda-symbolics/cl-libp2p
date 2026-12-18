OS := $(shell uname -s)
EXT := $(if $(filter Darwin,$(OS)),dylib,so)
CFLAGS := -Iinclude -Wall -Wextra -Werror -pthread
SAN_CC ?= clang
HOST = $(shell rustc +nightly --print host-tuple)
RT = $(shell rustc +nightly --print target-libdir)
SAN_DIR = target/$(SAN)/$(HOST)/debug

.PHONY: build check audit miri fuzz asan tsan
build:
	cargo build --locked

check: build
	cargo fmt --all --check
	cargo clippy --locked --workspace --all-targets -- -D warnings
	cargo test --locked
	$(CC) $(CFLAGS) tests/abi.c -Ltarget/debug -lclp2p -Wl,-rpath,"$(CURDIR)/target/debug" -o target/abi
	target/abi
	sbcl --script tests/cffi.lisp target/debug/libclp2p.$(EXT)

audit:
	cargo audit

miri:
	cargo +nightly miri test --locked buffer::

fuzz:
	cargo +nightly fuzz run --dev abi -- -runs=1000 -max_len=512

asan: SAN = address
tsan: SAN = thread
asan: RUN_ENV = ASAN_OPTIONS=detect_leaks=1
ifeq ($(OS),Darwin)
# Link the harness and the shim to the same Rust nightly sanitizer runtime.
SAN_FLAGS = -isysroot "$(shell xcrun --show-sdk-path)"
SAN_LINK = -L"$(RT)" -lrustc-nightly_rt.$@ -Wl,-rpath,"$(RT)"
asan: RUN_ENV += LSAN_OPTIONS=suppressions=tests/lsan-macos.supp
else
SAN_RUSTFLAGS = -Zexternal-clangrt
SAN_LINK = -fsanitize=$(SAN)
endif

asan tsan:
	RUSTFLAGS="$(strip -Zsanitizer=$(SAN) $(SAN_RUSTFLAGS))" cargo +nightly build --locked -Zbuild-std --target $(HOST) --target-dir target/$(SAN)
	$(SAN_CC) $(SAN_FLAGS) $(CFLAGS) -fsanitize=$(SAN) -c tests/abi.c -o target/$@.o
	$(SAN_CC) $(SAN_FLAGS) -pthread target/$@.o $(SAN_LINK) -L$(SAN_DIR) -lclp2p -Wl,-rpath,"$(CURDIR)/$(SAN_DIR)" -o target/$@
	$(RUN_ENV) target/$@
