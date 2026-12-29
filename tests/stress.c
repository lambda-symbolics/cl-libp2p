#define _POSIX_C_SOURCE 200809L
#ifdef __APPLE__
#define _DARWIN_C_SOURCE
#include <mach/mach.h>
#endif
#include "clp2p.h"
#include <assert.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdio.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#ifdef NDEBUG
#error Stress checks require assertions
#endif
#define SPAN(s) (const uint8_t *)(s), sizeof(s) - 1
#define PROTO SPAN("/stress/1")
#define WAIT 5000
#define HEADER_BYTES (3 * sizeof(int64_t))
#ifndef CONNECTIONS
#define CONNECTIONS 5120
#endif
_Static_assert(CONNECTIONS > 4096, "exercise the former lifetime limit");

static uint64_t rss_kib(void) {
#ifdef __APPLE__
    mach_task_basic_info_data_t info;
    mach_msg_type_number_t count = MACH_TASK_BASIC_INFO_COUNT;
    assert(task_info(mach_task_self(), MACH_TASK_BASIC_INFO,
                     (task_info_t)&info, &count) == KERN_SUCCESS);
    return info.resident_size / 1024;
#else
    FILE *f = fopen("/proc/self/statm", "r");
    uint64_t total, resident;
    assert(f && fscanf(f, "%" SCNu64 " %" SCNu64, &total, &resident) == 2);
    assert(fclose(f) == 0);
    long page = sysconf(_SC_PAGESIZE);
    assert(page > 0);
    return resident * page / 1024;
#endif
}

static void completion(int64_t node, int64_t fields[3]) {
    for (;;) {
        uint8_t buf[CLP2P_EVENT_SIZE];
        int64_t n = clp2p_next_event(node, buf, sizeof(buf), WAIT);
        assert(n >= (int64_t)HEADER_BYTES);
        memcpy(fields, buf, HEADER_BYTES);
        if (fields[0] == CLP2P_COMPLETE) return;
        assert(fields[1] == 0 && fields[2] == 0);
        if (fields[0] == CLP2P_OVERFLOW) {
            assert(n == (int64_t)HEADER_BYTES);
        } else {
            assert(fields[0] == CLP2P_CONNECTED || fields[0] == CLP2P_DISCONNECTED);
            assert(n > (int64_t)HEADER_BYTES && n <= CLP2P_EVENT_SIZE);
        }
    }
}

static int64_t stream_result(int64_t node, int64_t request) {
    int64_t fields[3];
    assert(request > 0);
    completion(node, fields);
    assert(fields[1] == request);
    if (fields[2] <= 0) fprintf(stderr, "stream status: %" PRId64 "\n", fields[2]);
    assert(fields[2] > 0);
    return fields[2];
}

static void exhaust(void) {
    int64_t nodes[16];
    for (int i = 0; i < 16; ++i) {
        nodes[i] = clp2p_node_new(NULL, 0);
        assert(nodes[i] > 0);
    }
    assert(clp2p_node_new(NULL, 0) == CLP2P_BUSY);
    assert(clp2p_close(nodes[0]) == 0);
    int64_t node = nodes[0] = clp2p_node_new(NULL, 0);
    assert(node > 0);
    for (int i = 0; i < 16; ++i) {
        uint8_t name[] = {'/', (uint8_t)('a' + i)};
        assert(clp2p_register(node, name, sizeof(name)) == 0);
    }
    assert(clp2p_register(node, PROTO) == CLP2P_BUSY);
    assert(clp2p_register(node, SPAN("/a")) == 0);

    // Peer-only address: exercise request capacity independently of stream slots.
    uint8_t addr[CLP2P_MAX_TEXT];
    int64_t len = clp2p_node_address(nodes[1], addr, sizeof(addr));
    assert(len > 0);
    for (int round = 0; round < 64; ++round) {
        int64_t ids[64];
        for (int i = 0; i < 64; ++i) {
            ids[i] = clp2p_submit(node, CLP2P_CONNECT, addr, len, NULL, 0, WAIT);
            assert(ids[i] > 0);
        }
        assert(clp2p_submit(node, CLP2P_CONNECT, addr, len, NULL, 0, WAIT) == CLP2P_BUSY);
        for (int i = 0; i < 64; ++i) assert(clp2p_cancel(node, ids[i]) == 0);
        for (int i = 0; i < 64; ++i) {
            int64_t fields[3];
            completion(node, fields);
            assert(fields[2] == CLP2P_CANCELLED);
            int j = 0;
            while (j < 64 && ids[j] != fields[1]) ++j;
            assert(j < 64 && fields[1] > 0);
            ids[j] = 0;
        }
    }
    for (int i = 0; i < 16; ++i) assert(clp2p_close(nodes[i]) == 0);
}

struct waiter { int64_t handle; int poll; };

static int64_t wait_for_input(struct waiter *w, uint32_t ms) {
    uint8_t buf[CLP2P_EVENT_SIZE];
    return w->poll ? clp2p_next_event(w->handle, buf, sizeof(buf), ms)
                   : clp2p_read(w->handle, buf, 1, ms);
}

static void *blocked(void *arg) {
    int64_t result;
    do result = wait_for_input(arg, WAIT); while (result == CLP2P_BUSY);
    assert(result == CLP2P_CLOSED);
    return NULL;
}

static pthread_t start(struct waiter *w) {
    pthread_t thread;
    assert(pthread_create(&thread, NULL, blocked, w) == 0);
    // Observe the lock instead of assuming the worker has been scheduled.
    for (int i = 0; ; ++i) {
        assert(i < 1000);
        nanosleep(&(struct timespec){0, 1000000}, NULL);
        int64_t status = wait_for_input(w, 0);
        if (status == CLP2P_BUSY) return thread;
        assert(status == CLP2P_TIMEOUT);
    }
}

static int64_t listener(void) {
    int64_t node = clp2p_node_new(SPAN("/ip4/127.0.0.1/tcp/0"));
    assert(node > 0 && clp2p_register(node, PROTO) == 0);
    return node;
}

static void exchange(int64_t server, uint8_t byte, int shutdown) {
    uint8_t addr[CLP2P_MAX_TEXT], received;
    int64_t len = clp2p_node_address(server, addr, sizeof(addr));
    int64_t client = clp2p_node_new(NULL, 0);
    assert(len > 0 && client > 0);
    int64_t a = clp2p_submit(server, CLP2P_ACCEPT, NULL, 0, PROTO, WAIT);
    int64_t b = clp2p_submit(client, CLP2P_OPEN, addr, len, PROTO, WAIT);
    int64_t out = stream_result(client, b);
    int64_t in = stream_result(server, a);
    assert(clp2p_write(out, &byte, 1, WAIT) == 1);
    assert(clp2p_read(in, &received, 1, WAIT) == 1 && received == byte);
    if (shutdown) {
        uint8_t buf[CLP2P_EVENT_SIZE];
        int64_t n = clp2p_next_event(server, buf, sizeof(buf), 0);
        assert(n == CLP2P_TIMEOUT || n >= (int64_t)HEADER_BYTES); // possible queued CONNECTED
        assert(clp2p_submit(server, CLP2P_ACCEPT, NULL, 0, PROTO, CLP2P_FOREVER) > 0);
        struct waiter reader = {in, 0}, poller = {server, 1};
        pthread_t r = start(&reader), p = start(&poller);
        assert(clp2p_close(server) == 0);
        assert(pthread_join(r, NULL) == 0 && pthread_join(p, NULL) == 0);
    } else {
        assert(clp2p_close(in) == 0);
    }
    assert(clp2p_close(in) == CLP2P_HANDLE);
    assert(clp2p_close(client) == 0);
    assert(clp2p_close(out) == CLP2P_HANDLE);
}

int main(void) {
    setbuf(stdout, NULL);
    assert(clp2p_abi_version() == CLP2P_ABI_VERSION);
    exhaust();
    printf("capacity checks passed, rss=%" PRIu64 " KiB\n", rss_kib());
    for (int i = 0; i < 64; ++i) exchange(listener(), i, 1);
    printf("64 concurrent shutdown cycles passed, rss=%" PRIu64 " KiB\n", rss_kib());
    int64_t server = listener();
    uint64_t baseline = 0;
    for (int i = 1; i <= CONNECTIONS; ++i) {
        exchange(server, i, 0);
        if (i % 512 == 0 || i == CONNECTIONS) {
            // Allow the swarm's 60 s idle timeout plus scheduling slack.
            struct timespec start, now;
            assert(clock_gettime(CLOCK_MONOTONIC, &start) == 0);
            for (;;) {
                int64_t bytes = clp2p_connected_peers(server, NULL, 0);
                if (bytes == 0) break;
                assert(bytes > 0);
                assert(clock_gettime(CLOCK_MONOTONIC, &now) == 0);
                if (now.tv_sec - start.tv_sec >= 70) {
                    fprintf(stderr, "connections=%d pending snapshot=%" PRId64 " bytes\n", i, bytes);
                    return 1;
                }
                nanosleep(&(struct timespec){0, 10000000}, NULL);
            }
            uint64_t rss = rss_kib();
            printf("connections=%d rss=%" PRIu64 " KiB\n", i, rss);
            if (i == 512) baseline = rss;
            assert(rss <= baseline + 16 * 1024);
        }
    }
    assert(clp2p_close(server) == 0);
    printf("stress passed, rss=%" PRIu64 " KiB\n", rss_kib());
}
