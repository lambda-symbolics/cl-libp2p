#include "clp2p.h"
#include <assert.h>
#include <pthread.h>
#include <stdio.h>
#include <string.h>
#include <time.h>

#define SPAN(s) (const uint8_t *)(s), sizeof(s) - 1
#define PROTO SPAN("/clp2p/test/1")
#define WAIT 5000
#ifndef CYCLES
#define CYCLES 10
#endif

struct waiter { int64_t id, result; };

static void *blocked_read(void *arg) {
    struct waiter *w = arg;
    uint8_t byte;
    do {
        w->result = clp2p_read(w->id, &byte, 1, WAIT);
    } while (w->result == CLP2P_BUSY);
    return NULL;
}

static void *blocked_accept(void *arg) {
    struct waiter *w = arg;
    do {
        w->result = clp2p_accept(w->id, PROTO, WAIT);
    } while (w->result == CLP2P_BUSY);
    return NULL;
}

struct event_waiter {
    int64_t node, result;
    uint8_t bytes[CLP2P_EVENT_SIZE];
};

static void *blocked_event(void *arg) {
    struct event_waiter *w = arg;
    do {
        w->result = clp2p_next_event(w->node, w->bytes, sizeof(w->bytes), WAIT);
    } while (w->result == CLP2P_BUSY);
    return NULL;
}

static pthread_t start_event_wait(struct event_waiter *w) {
    pthread_t thread;
    uint8_t probe[CLP2P_EVENT_SIZE];
    assert(!pthread_create(&thread, NULL, blocked_event, w));
    // BUSY proves the worker holds the inbox lock. No peers can send notices.
    for (unsigned i = 0; i < 1000; ++i) {
        nanosleep(&(struct timespec){0, 1000000}, NULL);
        int64_t n = clp2p_next_event(w->node, probe, sizeof(probe), 0);
        if (n == CLP2P_BUSY) return thread;
        assert(n == CLP2P_TIMEOUT);
    }
    assert(0);
    return thread;
}

static void event_wakeups(void) {
    struct event_waiter w = {.node = clp2p_node_new(NULL, 0)};
    assert(w.node > 0);
    assert(clp2p_register(w.node, PROTO) == 0);
    int64_t request = clp2p_submit(w.node, CLP2P_ACCEPT, NULL, 0, PROTO, CLP2P_FOREVER);
    assert(request > 0);
    pthread_t thread = start_event_wait(&w);
    assert(clp2p_cancel(w.node, request) == 0);
    assert(!pthread_join(thread, NULL));
    int64_t fields[3];
    assert(w.result == (int64_t)sizeof(fields));
    memcpy(fields, w.bytes, sizeof(fields));
    assert(fields[0] == CLP2P_COMPLETE && fields[1] == request && fields[2] == CLP2P_CANCELLED);

    thread = start_event_wait(&w);
    assert(clp2p_close(w.node) == 0);
    assert(!pthread_join(thread, NULL));
    assert(w.result == CLP2P_CLOSED);
}
static int64_t completion(int64_t node, int64_t request) {
    uint8_t bytes[CLP2P_EVENT_SIZE];
    int64_t fields[3];
    assert(request > 0);
    assert(clp2p_next_event(node, NULL, sizeof(bytes), 0) == CLP2P_INVALID);
    assert(clp2p_next_event(node, bytes, sizeof(bytes)-1, 0) == CLP2P_SHORT);
    for (int i = 0; i < 4; ++i) {
        int64_t n = clp2p_next_event(node, bytes, sizeof(bytes), WAIT);
        assert(n >= 24);
        memcpy(fields, bytes, sizeof(fields));
        if (fields[0] == CLP2P_COMPLETE) {
            assert(n == 24 && fields[1] == request);
            assert(clp2p_cancel(node, request) == CLP2P_HANDLE);
            return fields[2];
        }
        assert(n > 24 && (fields[0] == CLP2P_CONNECTED || fields[0] == CLP2P_DISCONNECTED));
    }
    assert(0);
    return -1;
}
static void exchange(void) {
    int64_t server = clp2p_node_new(SPAN("/ip4/127.0.0.1/tcp/0"));
    int64_t client = clp2p_node_new(NULL, 0);
    assert(server > 0 && client > 0 && server != client);
    uint8_t addr[512] = {42}, peer[128], data[8];
    int64_t n = clp2p_node_address(server, NULL, 0);
    assert(n > 0 && n <= (int64_t)sizeof(addr));
    assert(clp2p_node_address(server, addr, n - 1) == CLP2P_SHORT && addr[0] == 42);
    assert(clp2p_node_address(server, addr, sizeof(addr)) == n);
    assert(clp2p_register(server, PROTO) == 0);
    assert(clp2p_accept(server, PROTO, 0) == CLP2P_TIMEOUT);
    int64_t pending = clp2p_submit(server, CLP2P_ACCEPT, NULL, 0, PROTO, WAIT);
    assert(pending > 0 && clp2p_cancel(server, pending) == 0);
    assert(completion(server, pending) == CLP2P_CANCELLED);
    // A valid but unrelated identity must fail before stream negotiation.
    int64_t other = clp2p_node_new(NULL, 0);
    uint8_t wrong[512];
    int64_t suffix = clp2p_node_address(other, peer, sizeof(peer));
    assert(other > 0 && suffix > 5 && suffix < n);
    memcpy(wrong, addr, n - suffix);
    memcpy(wrong + n - suffix, peer, suffix);
    assert(clp2p_open(client, wrong, n, PROTO, WAIT) == CLP2P_IO);
    assert(clp2p_close(other) == 0);
    assert(clp2p_open(client, addr, n, SPAN("/unsupported"), WAIT) == CLP2P_UNSUPPORTED);
    int64_t a = clp2p_submit(server, CLP2P_ACCEPT, NULL, 0, PROTO, WAIT);
    int64_t b = clp2p_submit(client, CLP2P_OPEN, addr, n, PROTO, WAIT);
    memset(addr, 0, sizeof(addr)); // submission must copy inputs
    int64_t out = completion(client, b);
    int64_t in = completion(server, a);
    assert(out > 0 && in > 0);
    assert(clp2p_node_address(out, NULL, 0) == CLP2P_HANDLE);
    assert(clp2p_read(client, data, 1, 0) == CLP2P_HANDLE);
    n = clp2p_stream_peer(in, peer, sizeof(peer));
    assert(n > 0 && clp2p_node_address(client, addr, sizeof(addr)) == n + 5);
    assert(!memcmp(peer, addr + 5, n));
    assert(clp2p_connected_peers(server, NULL, 0) == n);
    assert(clp2p_connected_peers(server, addr, 1) == CLP2P_SHORT);
    assert(clp2p_connected_peers(server, addr, sizeof(addr)) == n);
    assert(!memcmp(peer, addr, n));
    assert(clp2p_write(out, NULL, 0, 0) == 0);
    assert(clp2p_write(out, NULL, 1, 0) == CLP2P_INVALID);
    assert(clp2p_write(out, SPAN("a\0b"), WAIT) == 3);
    assert(clp2p_read(in, NULL, 1, 0) == CLP2P_INVALID);
    assert(clp2p_read(in, data, 1, WAIT) == 1 && data[0] == 'a');
    assert(clp2p_read(in, data, sizeof(data), WAIT) == 2 && !memcmp(data, "\0b", 2));

    struct waiter reader = {in, 0}, poller = {server, 0};
    pthread_t r, p;
    assert(!pthread_create(&r, NULL, blocked_read, &reader));
    assert(!pthread_create(&p, NULL, blocked_accept, &poller));
    // Observe both locks held before exercising concurrent write and shutdown.
    for (unsigned i = 0; ; ++i) {
        assert(i < 1000);
        nanosleep(&(struct timespec){0, 1000000}, NULL);
        if (clp2p_read(in, data, 1, 0) == CLP2P_BUSY &&
            clp2p_accept(server, PROTO, 0) == CLP2P_BUSY) break;
    }
    assert(clp2p_write(in, SPAN("z"), WAIT) == 1);
    assert(clp2p_read(out, data, sizeof(data), WAIT) == 1 && data[0] == 'z');
    assert(clp2p_close(server) == 0);
    assert(!pthread_join(r, NULL) && !pthread_join(p, NULL));
    assert(reader.result == CLP2P_CLOSED && poller.result == CLP2P_CLOSED);
    assert(clp2p_close(in) == CLP2P_HANDLE);
    assert(clp2p_close(out) == 0);
    assert(clp2p_close(client) == 0);
    assert(clp2p_close(client) == CLP2P_HANDLE);
}

int main(void) {
    assert(clp2p_abi_version() == CLP2P_ABI_VERSION);
    assert(clp2p_node_new(NULL, 1) == CLP2P_INVALID);
    for (int i = 0; i < CYCLES; ++i) {
        event_wakeups();
        exchange();
    }
    printf("C ABI: %d loopback cycles passed\n", CYCLES);
}
