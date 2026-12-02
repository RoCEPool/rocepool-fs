/* ga_map_check: drives rpga_map (roce/native/rocepool_ga_map.c) for
 * tests/test_ga_map.py.
 *
 *   ga_map_check OSTS MODE SIZE_MIB CACHE_MIB [THREADS]
 *
 * MODE
 *   fill    every thread writes its share of the mapping (a pattern of the
 *           byte offset), then every byte is read back and checked -- more
 *           pages than the cache holds, so pages are dropped, written back
 *           and read again from the OSTs
 *   sparse  writes a few pages, reads untouched ones (must be zero, and
 *           need no read from an OST)
 *   reread  reads the whole mapping twice without writing: clean pages are
 *           never written back
 *   random  every thread updates random words of the whole mapping (all
 *           threads share every page: word w belongs to thread w % T) for
 *           a few rounds, keeping its own copy; then every word is checked
 * Prints one JSON line of the stats, "ok": true/false. */
#define _GNU_SOURCE
#include <errno.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "rocepool_ga.h"

static uint8_t *g_base;
static uint64_t g_size;
static int g_threads;
static volatile int g_bad;

static uint64_t word_at(uint64_t off) { return off * 0x9e3779b97f4a7c15ull ^ 0x5bd1e995; }

static void *writer(void *arg) {
    long t = (long)arg;
    uint64_t share = g_size / (uint64_t)g_threads / 8 * 8;
    uint64_t from = share * (uint64_t)t, to = t == g_threads - 1 ? g_size : from + share;
    for (uint64_t o = from; o + 8 <= to; o += 8) *(uint64_t *)(g_base + o) = word_at(o);
    return NULL;
}

static void *checker(void *arg) {
    long t = (long)arg;
    uint64_t share = g_size / (uint64_t)g_threads / 8 * 8;
    uint64_t from = share * (uint64_t)t, to = t == g_threads - 1 ? g_size : from + share;
    for (uint64_t o = from; o + 8 <= to; o += 8)
        if (*(uint64_t *)(g_base + o) != word_at(o)) { g_bad = 1; break; }
    return NULL;
}

#define UPDATES 40000   /* per thread */
static uint64_t g_words;

static void *randomer(void *arg) {
    long t = (long)arg;
    uint64_t rnd = 0x9e3779b97f4a7c15ull * (uint64_t)(t + 1), mine = 0, cnt = g_words / (uint64_t)g_threads;
    for (uint64_t i = 0; i < UPDATES; i++) {
        rnd ^= rnd << 13; rnd ^= rnd >> 7; rnd ^= rnd << 17;
        uint64_t w = (rnd % cnt) * (uint64_t)g_threads + (uint64_t)t;   /* one of this thread's words */
        uint64_t *q = (uint64_t *)g_base + w;
        *q = *q * 31 + w + 1;                                            /* depends on what was there */
        mine++;
    }
    (void)mine;
    return NULL;
}

/* the same updates, on plain memory: the expected words */
static uint64_t *g_expect;
static void *expecter(void *arg) {
    long t = (long)arg;
    uint64_t rnd = 0x9e3779b97f4a7c15ull * (uint64_t)(t + 1), cnt = g_words / (uint64_t)g_threads;
    for (uint64_t i = 0; i < UPDATES; i++) {
        rnd ^= rnd << 13; rnd ^= rnd >> 7; rnd ^= rnd << 17;
        uint64_t w = (rnd % cnt) * (uint64_t)g_threads + (uint64_t)t;
        g_expect[w] = g_expect[w] * 31 + w + 1;
    }
    return NULL;
}

static void run(void *(*fn)(void *)) {
    pthread_t th[64];
    for (long t = 0; t < g_threads; t++) pthread_create(&th[t], NULL, fn, (void *)t);
    for (int t = 0; t < g_threads; t++) pthread_join(th[t], NULL);
}

static double now(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec + ts.tv_nsec / 1e9;
}

int main(int argc, char **argv) {
    if (argc < 5) { fprintf(stderr, "usage: %s OSTS MODE SIZE_MIB CACHE_MIB [THREADS]\n", argv[0]); return 2; }
    const char *mode = argv[2];
    g_size = (uint64_t)atoll(argv[3]) << 20;
    size_t cache = (size_t)atoll(argv[4]) << 20;
    g_threads = argc > 5 ? atoi(argv[5]) : 4;
    if (g_threads < 1 || g_threads > 64) return 2;
    rpga_t *ga = rpga_open(argv[1]);
    if (!ga) { printf("{\"ok\": false, \"why\": \"rpga_open\"}\n"); return 1; }
    char name[64];
    snprintf(name, sizeof name, "mapchk-%s-%d", mode, (int)getpid());
    void *b = NULL;
    rpga_map_t *m = rpga_map(ga, name, g_size, 0, cache, &b);
    if (!m) { printf("{\"ok\": false, \"why\": \"rpga_map: %s\"}\n", strerror(errno)); return 1; }
    g_base = b;
    int ok = 1;
    double t0 = now(), t_write = 0, t_check = 0;
    if (!strcmp(mode, "fill")) {
        run(writer);
        t_write = now() - t0;
        double t1 = now();
        run(checker);
        t_check = now() - t1;
        ok = !g_bad;
        if (ok && rpga_map_sync(m)) ok = 0;
    } else if (!strcmp(mode, "random")) {
        g_words = g_size / 8 / (uint64_t)g_threads * (uint64_t)g_threads;
        g_expect = calloc(g_words, 8);
        run(randomer);
        t_write = now() - t0;
        run(expecter);
        double t1 = now();
        for (uint64_t w = 0; w < g_words; w++) if (((uint64_t *)g_base)[w] != g_expect[w]) { ok = 0; break; }
        t_check = now() - t1;
        if (ok && rpga_map_sync(m)) ok = 0;
        free(g_expect);
    } else if (!strcmp(mode, "sparse")) {
        uint64_t step = g_size / 8;
        for (uint64_t o = 0; o < g_size; o += step) *(uint64_t *)(g_base + o) = word_at(o);
        for (uint64_t o = 0; o < g_size; o += step) if (*(uint64_t *)(g_base + o) != word_at(o)) ok = 0;
        for (uint64_t o = step / 2; o < g_size; o += step) if (*(uint64_t *)(g_base + o + 4096 * 3)) ok = 0;
    } else if (!strcmp(mode, "reread")) {
        volatile uint64_t sum = 0;
        for (int round = 0; round < 2; round++)
            for (uint64_t o = 0; o < g_size; o += 4096) sum += *(uint64_t *)(g_base + o);
        ok = sum == 0;
    } else {
        ok = 0;
    }
    rpga_map_stats_t s;
    rpga_map_stats(m, &s);
    if (s.error) ok = 0;
    printf("{\"ok\": %s, \"faults\": %llu, \"wp_faults\": %llu, \"reads\": %llu, \"zero_fills\": %llu, "
           "\"writebacks\": %llu, \"evictions\": %llu, \"resident\": %llu, \"cache_pages\": %llu, \"page\": %llu, "
           "\"write_protect\": %d, \"error\": %d, \"write_s\": %.3f, \"check_s\": %.3f, \"threads\": %llu, "
           "\"waits\": %llu, \"fault_us_avg\": %.1f}\n",
           ok ? "true" : "false", (unsigned long long)s.faults, (unsigned long long)s.wp_faults,
           (unsigned long long)s.reads, (unsigned long long)s.zero_fills, (unsigned long long)s.writebacks,
           (unsigned long long)s.evictions, (unsigned long long)s.resident, (unsigned long long)s.cache_pages,
           (unsigned long long)s.page, s.write_protect, s.error, t_write, t_check, (unsigned long long)s.threads,
           (unsigned long long)s.waits, s.faults ? (double)s.fault_ns_total / (double)s.faults / 1000.0 : 0.0);
    rpga_unmap(m, 1);
    rpga_close(ga);
    return ok ? 0 : 1;
}
