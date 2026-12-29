#ifndef CLP2P_H
#define CLP2P_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define CLP2P_ABI_VERSION 0u
#define CLP2P_MAX_TEXT 512u
#define CLP2P_FOREVER UINT32_MAX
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
#define CLP2P_CANCELLED  (-10)

/* Check the version before any other call. Success is nonnegative. Handles
 * are positive, opaque and local to this library instance. All spans belong
 * to the caller. Supply a single live allocation for each nonempty span,
 * initialized and stable for input, exclusively writable for output, with
 * no overlap, until return. NULL is allowed for length zero. No terminators.
 * Addresses are UTF-8 (<=512 bytes). Protocols start with '/' and contain
 * 2..128 printable, non-space ASCII bytes. No callbacks or retained pointers.
 *
 * Call on application threads. Timeouts use ms (0 polls, FOREVER waits
 * without a caller deadline, transport and negotiation limits still apply).
 * BUSY indicates a resource limit or concurrent use of the same direction
 * or accept queue. A timed-out open can finish negotiation in the background
 * but returns no handle. If negotiation stalls for 60 seconds, the watchdog
 * disconnects only the affected connection.
 * Keep the library loaded until process exit: libp2p uses a process-wide
 * futures-timer thread even after the last node closes. */
uint32_t clp2p_abi_version(void);

/* Create a node with a fresh identity. Supply /ip4/127.0.0.1/tcp/0 or
 * another concrete IP TCP or UDP/quic-v1 address, or zero bytes for dial-only.
 * Up to 16 live nodes. Per node: 16 application protocols, 32 simultaneous
 * connections, 64 stream slots including outstanding requests. */
int64_t clp2p_node_new(const uint8_t *addr, size_t len);
#define CLP2P_MDNS 1u
#define CLP2P_KAD 2u
#define CLP2P_AUTONAT 4u
#define CLP2P_DCUTR 8u
#define CLP2P_RELAY_SERVER 16u
#define CLP2P_GOSSIPSUB 32u
/* Absolute UTF-8 paths up to MAX_TEXT bytes. Configured opens or creates
 * the identity (empty for ephemeral). Generate/copy require a new target. */
int64_t clp2p_node_configured(const uint8_t *addr, size_t len, const uint8_t *path, size_t plen, uint32_t flags);
int64_t clp2p_identity_generate(const uint8_t *path, size_t len);
int64_t clp2p_identity_copy(const uint8_t *src, size_t len, const uint8_t *dst, size_t dlen);
/* See docs/services.md. Op and arg: UTF-8 <= MAX_TEXT. Binary data <= MAX_IO.
 * Supply exactly MAX_IO bytes of output even for commands returning no data.
 * Returns response length. Command timeout does not roll back side effects. */
int64_t clp2p_service(int64_t node, const uint8_t *op, size_t olen, const uint8_t *arg,
                      size_t alen, const uint8_t *data, size_t len, uint8_t *dst, size_t cap);

/* Return the bound address with /p2p/<peer-id> (just /p2p/<peer-id> when
 * dial-only), or the authenticated remote peer ID of a stream, respectively.
 * Return byte count. Query with cap=0. SHORT leaves the entire buffer alone. */
int64_t clp2p_node_address(int64_t node, uint8_t *dst, size_t cap);
int64_t clp2p_stream_peer(int64_t stream, uint8_t *dst, size_t cap);
/* Snapshot of ASCII peer IDs separated by LF, at most 32 * 129 bytes.
 * Same size/SHORT contract as node_address. Empty means no connections. */
int64_t clp2p_connected_peers(int64_t node, uint8_t *dst, size_t cap);

/* Register before dialing. Registration is idempotent and lasts until node
 * close. Submit accepts regularly: excess inbound streams can be dropped. */
int64_t clp2p_register(int64_t node, const uint8_t *name, size_t len);

/* Submit a command without blocking. CONNECT takes an address, OPEN an
 * address and protocol, ACCEPT a registered protocol. Pass length zero for
 * unused spans. Supply a full address including /p2p/<peer-id>, or just
 * /p2p/<peer-id> to reuse an established connection (IO if absent).
 * Return a positive node-local request ID or a status. At most
 * 64 uncollected requests. Each gets one completion unless the node closes.
 * Cancel marks an uncollected request CANCELLED (even if already queued).
 * It cannot undo network traffic. HANDLE means collection won the race. */
#define CLP2P_CONNECT 1u
#define CLP2P_OPEN    2u
#define CLP2P_ACCEPT  3u
int64_t clp2p_submit(int64_t node, uint32_t op, const uint8_t *addr, size_t alen,
                     const uint8_t *name, size_t len, uint32_t ms);
int64_t clp2p_cancel(int64_t node, int64_t request);

/* Single consumer. Supply at least EVENT_SIZE bytes, else SHORT without
 * consuming. Returns byte count: three native-endian int64_t fields (kind,
 * request, result; use memcpy), followed by an optional ASCII peer ID.
 * COMPLETE: result is zero for CONNECT, a stream handle for OPEN/ACCEPT,
 * or a negative status. Peer notices have request=result=0. Their separate
 * bounded queue reports gaps with OVERFLOW. Closing wakes the consumer. */
#define CLP2P_EVENT_SIZE   152u
#define CLP2P_COMPLETE       1
#define CLP2P_CONNECTED      2
#define CLP2P_DISCONNECTED   3
#define CLP2P_OVERFLOW       4
int64_t clp2p_next_event(int64_t node, uint8_t *dst, size_t cap, uint32_t ms);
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
