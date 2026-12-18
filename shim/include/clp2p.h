#ifndef CLP2P_H
#define CLP2P_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define CLP2P_ABI_VERSION 1u
#define CLP2P_MAX_IO 65536u
#define CLP2P_INVALID     (-1)
#define CLP2P_HANDLE      (-2)
#define CLP2P_SHORT       (-3)
#define CLP2P_TIMEOUT     (-4)
#define CLP2P_BUSY        (-5)
#define CLP2P_IO          (-6)
#define CLP2P_CLOSED      (-7)
#define CLP2P_UNSUPPORTED (-8)
#define CLP2P_PANIC       (-9)

/* Check the version before any other call. Success is nonnegative. Handles
 * are positive, opaque and local to this library instance. All spans belong
 * to the caller. Supply a single live allocation for each nonempty span,
 * initialized and stable for input, exclusively writable for output, with
 * no overlap, until return. NULL is allowed for length zero. No terminators.
 * Addresses are UTF-8 (<=512 bytes). Protocols start with '/' and contain
 * 2..128 printable, non-space ASCII bytes. No callbacks or retained pointers.
 *
 * Call on application threads. A timeout is in milliseconds (0 polls).
 * BUSY indicates a resource limit or concurrent use of the same direction
 * or accept queue. A timed-out open can finish negotiation in the background
 * but returns no handle. A stuck negotiation (60 seconds) stops the node.
 * Keep the library loaded until process exit: libp2p uses a process-wide
 * futures-timer thread even after the last node closes. */
uint32_t clp2p_abi_version(void);

/* Create a node with a fresh identity. Supply /ip4/127.0.0.1/tcp/0 or
 * another concrete IPv4/IPv6 TCP address, or zero bytes for dial-only.
 * Up to 16 live nodes. Per node: 16 protocols, 32 simultaneous connections
 * (one per peer), 64 stream slots including outstanding requests, 8 Yamux
 * streams per connection. After 4096 lifetime connections the next one
 * shuts down the node (CLOSED). Close its handle and create a fresh node. */
int64_t clp2p_node_new(const uint8_t *addr, size_t len);

/* Return the bound address with /p2p/<peer-id> (just /p2p/<peer-id> when
 * dial-only), or the authenticated remote peer ID of a stream, respectively.
 * Return byte count. Query with cap=0. SHORT leaves the entire buffer alone. */
int64_t clp2p_node_address(int64_t node, uint8_t *dst, size_t cap);
int64_t clp2p_stream_peer(int64_t stream, uint8_t *dst, size_t cap);

/* Register before dialing. Registration is idempotent and lasts until node
 * close. Poll accept regularly: excess inbound streams can be dropped.
 * Open dials an address including /p2p/<peer-id> or reuses its connection.
 * Accept and open return stream handles. */
int64_t clp2p_register(int64_t node, const uint8_t *name, size_t len);
int64_t clp2p_accept(int64_t node, const uint8_t *name, size_t len, uint32_t ms);
int64_t clp2p_open(int64_t node, const uint8_t *addr, size_t alen,
                   const uint8_t *name, size_t len, uint32_t ms);

/* Transfer up to CLP2P_MAX_IO bytes. Return count, possibly partial. Zero
 * length is a no-op. A zero read with nonzero capacity means EOF. A write
 * acknowledges local acceptance only. One reader and one writer may overlap. */
int64_t clp2p_read(int64_t stream, uint8_t *dst, size_t cap, uint32_t ms);
int64_t clp2p_write(int64_t stream, const uint8_t *src, size_t len, uint32_t ms);

/* Invalidate a stream or a node and all its streams. Wake blocked callers.
 * Return 0, or HANDLE for an unknown or already closed handle. */
int64_t clp2p_close(int64_t handle);

#ifdef __cplusplus
}
#endif
#endif
