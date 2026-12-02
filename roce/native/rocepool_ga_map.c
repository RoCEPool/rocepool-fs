/* rocepool_ga_map.c -- a mapped region of global memory (rpga_map in
 * rocepool_ga.h): ordinary virtual addresses whose pages live in the OSTs'
 * global address regions, with this host's memory as a bounded cache.
 *
 * An application that keeps pointers into one big shared-memory region
 * (RapidsSE's buffer pool) gets that region from rpga_map instead of
 * shm_open + mmap, and runs unchanged.
 *
 * How:
 *  - the range is anonymous private memory (MAP_NORESERVE) registered with
 *    userfaultfd for missing pages and, where the kernel has it, write
 *    protection;
 *  - page p (`page` bytes, a multiple of 4 KiB) lives on OST p % n, as page
 *    p / n of that OST's share; the share is cut into chunks of
 *    ROCEPOOL_GA_MAP_CHUNK_MIB (default 1024), one region each
 *    ("<name>.<ost>.<chunk>"), allocated when a page of it is first written
 *    back -- a page never written back is zero and needs none. (One region
 *    per OST, all at once, made the OST populate and register 371 GiB inside
 *    one request: the client timed out -- gh-46887865773.)
 *  - a missing page is read from its OST (one rpga_read into the fault
 *    thread's registered bounce buffer) -- or zero-filled if it was never
 *    written back -- and placed write-protected (UFFDIO_COPY_MODE_WP); a
 *    write fault places it writable and dirty;
 *  - the first write to a resident page is a write-protect fault: the page
 *    is marked dirty and unprotected;
 *  - past `cache` bytes resident, the oldest page (clock) is write-protected
 *    (a write to it waits), written back if dirty and dropped
 *    (MADV_DONTNEED); whoever faulted on it meanwhile is woken afterwards
 *    and faults again, as a missing page;
 *  - rpga_map_sync writes every dirty page back.
 * Without userfaultfd write protection every page placed is treated as
 * dirty (written back when dropped).
 *
 * Fault threads: ROCEPOOL_GA_MAP_THREADS (default 8), all reading the one
 * userfaultfd; a page's state changes under one lock, its transfers
 * (read, write-back) happen outside it, so faults on different pages
 * overlap. A page being placed or dropped is BUSY: a fault on it waits for
 * the wake that ends that.
 *
 * ROCEPOOL_GA_MAP_STATS_SEC=N: one line "rpga_map <name> stats {...}" on
 * stderr every N seconds and at unmap (faults, reads, write-backs,
 * evictions, bytes, fault latency).
 *
 * Not durable: the OST regions are. */
#define _GNU_SOURCE
#include "rocepool_ga.h"

#include <errno.h>
#include <fcntl.h>
#include <linux/userfaultfd.h>
#include <poll.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#define MAX_THREADS 64

struct rpga_map {
    rpga_t *ga;
    char name[96];
    uint8_t *base;
    uint64_t size, npages;
    size_t page, cache_pages;
    int n;                       /* OSTs */
    rpga_addr_t *region;         /* per OST and chunk: its region's first byte (0: not yet) */
    uint64_t chunk_pages, nchunks;   /* pages per chunk; chunks per OST */
    pthread_mutex_t alloc_mu;
    int uffd, wp;                /* wp: the kernel write-protects for us */
    int stop_pipe[2];
    int nthreads;
    pthread_t thr[MAX_THREADS];
    uint8_t *bounce[MAX_THREADS];
    rpga_mem_t *mem[MAX_THREADS];
    pthread_t stats_thr;
    int stats_sec, stats_running;
    pthread_mutex_t mu;
    pthread_cond_t stats_cv;
    uint8_t *state;              /* per page: RESIDENT | DIRTY | BACKED | BUSY */
    uint64_t *clock;             /* resident pages, oldest first (a ring) */
    size_t c_head, c_len, busy;  /* busy: pages being placed (they count against the cache) */
    uint64_t faults, wp_faults, reads, zero_fills, writebacks, evictions, waits, fault_ns, fault_ns_max;
    int err;                     /* first error of a fault thread (negative errno) */
};

enum { RESIDENT = 1, DIRTY = 2, BACKED = 4, BUSY = 8 };

static uint64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static size_t chunk_of(const rpga_map_t *m, uint64_t p) {
    uint64_t li = p / (uint64_t)m->n;           /* the page's place in its OST's share */
    return (size_t)(p % (uint64_t)m->n) * m->nchunks + li / m->chunk_pages;
}

static rpga_addr_t page_addr(const rpga_map_t *m, uint64_t p) {
    uint64_t li = p / (uint64_t)m->n;
    return m->region[chunk_of(m, p)] + (li % m->chunk_pages) * m->page;
}

/* the region page p lives in, allocated on first need (any thread) */
static int ensure_region(rpga_map_t *m, uint64_t p) {
    size_t c = chunk_of(m, p);
    pthread_mutex_lock(&m->alloc_mu);
    int rc = 0;
    if (!m->region[c]) {
        char rn[160];
        snprintf(rn, sizeof rn, "%s.%d.%zu", m->name, (int)(p % (uint64_t)m->n), c % m->nchunks);
        rpga_addr_t a = 0;
        rc = rpga_alloc(m->ga, (int)(p % (uint64_t)m->n), rn, m->chunk_pages * m->page, 0, &a);
        if (!rc) m->region[c] = a;
    }
    pthread_mutex_unlock(&m->alloc_mu);
    return rc;
}

static uint8_t *page_ptr(const rpga_map_t *m, uint64_t p) { return m->base + p * m->page; }

static int wp_range(rpga_map_t *m, uint64_t p, int on) {
    if (!m->wp) return 0;
    struct uffdio_writeprotect w = {.range = {.start = (uint64_t)(uintptr_t)page_ptr(m, p), .len = m->page},
                                    .mode = on ? UFFDIO_WRITEPROTECT_MODE_WP : 0};
    return ioctl(m->uffd, UFFDIO_WRITEPROTECT, &w) ? -errno : 0;
}

static void wake(rpga_map_t *m, uint64_t p) {
    struct uffdio_range r = {.start = (uint64_t)(uintptr_t)page_ptr(m, p), .len = m->page};
    ioctl(m->uffd, UFFDIO_WAKE, &r);
}

static void note_err(rpga_map_t *m, int rc, uint64_t p) {
    if (rc && !m->err) {
        m->err = rc;
        fprintf(stderr, "rpga_map %s: page %llu: %s\n", m->name, (unsigned long long)p, strerror(-rc));
    }
}

/* page p is resident and write-protected (no write can change it): copy it
 * out and write it to its OST (no lock held) */
static int write_back(rpga_map_t *m, int t, uint64_t p) {
    int rc = ensure_region(m, p);
    if (rc) return rc;
    memcpy(m->bounce[t], page_ptr(m, p), m->page);
    return rpga_write(m->ga, page_addr(m, p), m->mem[t], 0, m->page);
}

/* take the oldest resident page out of the cache (mu held on entry and on
 * return; released while it is written back) */
static int evict_one(rpga_map_t *m, int t) {
    while (m->c_len) {
        uint64_t p = m->clock[m->c_head];
        m->c_head = (m->c_head + 1) % m->cache_pages;
        m->c_len--;
        if ((m->state[p] & (RESIDENT | BUSY)) != RESIDENT) continue;
        m->state[p] |= BUSY;                     /* faults on it wait for the wake below */
        int rc = wp_range(m, p, 1);              /* a write from now on waits */
        int dirty = (m->state[p] & DIRTY) || !m->wp;
        pthread_mutex_unlock(&m->mu);
        if (!rc && dirty) rc = write_back(m, t, p);
        if (!rc && madvise(page_ptr(m, p), m->page, MADV_DONTNEED)) rc = -errno;
        pthread_mutex_lock(&m->mu);
        if (rc) {                                /* keep it: resident, still dirty if it was */
            m->state[p] &= (uint8_t)~BUSY;
            m->clock[(m->c_head + m->c_len) % m->cache_pages] = p;
            m->c_len++;
            return rc;
        }
        m->state[p] = (uint8_t)((m->state[p] & ~(RESIDENT | DIRTY | BUSY)) | (dirty ? BACKED : 0));
        if (dirty) m->writebacks++;
        m->evictions++;
        pthread_mutex_unlock(&m->mu);
        wake(m, p);                              /* whoever faulted on it faults again: missing */
        pthread_mutex_lock(&m->mu);
        return 0;
    }
    return 0;
}

/* a missing page: place it (no lock held on entry) */
static int place(rpga_map_t *m, int t, uint64_t p, int write) {
    pthread_mutex_lock(&m->mu);
    if (m->state[p] & (RESIDENT | BUSY)) {       /* placed, or being placed / dropped: its wake comes */
        m->waits++;
        int resident = (m->state[p] & (RESIDENT | BUSY)) == RESIDENT;
        pthread_mutex_unlock(&m->mu);
        if (resident) wake(m, p);
        return 0;
    }
    m->state[p] |= BUSY;
    m->busy++;
    int rc = 0;
    while (!rc && m->c_len && m->c_len + m->busy > m->cache_pages) rc = evict_one(m, t);
    int backed = !!(m->state[p] & BACKED);
    pthread_mutex_unlock(&m->mu);
    if (!rc) {
        if (backed) rc = rpga_read(m->ga, page_addr(m, p), m->mem[t], 0, m->page);
        else memset(m->bounce[t], 0, m->page);   /* never written back: zero */
    }
    /* a read fault: placed protected, so the first write is seen; a write
     * fault: placed writable and dirty */
    int protect = m->wp && !write;
    if (!rc) {
        struct uffdio_copy c = {.dst = (uint64_t)(uintptr_t)page_ptr(m, p), .src = (uint64_t)(uintptr_t)m->bounce[t],
                                .len = m->page, .mode = protect ? UFFDIO_COPY_MODE_WP : 0};
        if (ioctl(m->uffd, UFFDIO_COPY, &c) && errno != EEXIST) rc = -errno;
    }
    pthread_mutex_lock(&m->mu);
    m->busy--;
    m->state[p] &= (uint8_t)~BUSY;
    if (!rc) {
        m->state[p] |= RESIDENT | (protect ? 0 : DIRTY);
        if (backed) m->reads++; else m->zero_fills++;
        m->clock[(m->c_head + m->c_len) % m->cache_pages] = p;
        m->c_len++;
    }
    pthread_mutex_unlock(&m->mu);
    /* a write-protect fault on it that another fault thread saw while it was
     * still BUSY (after the copy, before RESIDENT) waits for a wake: this one */
    if (!rc) wake(m, p);
    return rc;
}

struct targ { rpga_map_t *m; int t; };

static void *fault_thread(void *arg) {
    rpga_map_t *m = ((struct targ *)arg)->m;
    int t = ((struct targ *)arg)->t;
    free(arg);
    struct pollfd pf[2] = {{.fd = m->uffd, .events = POLLIN}, {.fd = m->stop_pipe[0], .events = POLLIN}};
    for (;;) {
        if (poll(pf, 2, -1) < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (pf[1].revents) break;
        struct uffd_msg msg;
        ssize_t got = read(m->uffd, &msg, sizeof msg);
        if (got != (ssize_t)sizeof msg) continue;       /* another thread took it (EAGAIN) */
        if (msg.event != UFFD_EVENT_PAGEFAULT) continue;
        uint64_t t0 = now_ns();
        uint64_t p = (msg.arg.pagefault.address - (uint64_t)(uintptr_t)m->base) / m->page;
        int rc = 0;
        if (msg.arg.pagefault.flags & UFFD_PAGEFAULT_FLAG_WP) {
            pthread_mutex_lock(&m->mu);
            m->wp_faults++;
            if ((m->state[p] & (RESIDENT | BUSY)) == RESIDENT) {
                m->state[p] |= DIRTY;
                rc = wp_range(m, p, 0);                 /* unprotects and wakes */
            }                                           /* else: being dropped -- its wake comes */
            pthread_mutex_unlock(&m->mu);
        } else {
            rc = place(m, t, p, !!(msg.arg.pagefault.flags & UFFD_PAGEFAULT_FLAG_WRITE));
        }
        uint64_t dt = now_ns() - t0;
        pthread_mutex_lock(&m->mu);
        if (!(msg.arg.pagefault.flags & UFFD_PAGEFAULT_FLAG_WP)) {
            m->faults++;
            m->fault_ns += dt;
            if (dt > m->fault_ns_max) m->fault_ns_max = dt;
        }
        note_err(m, rc, p);
        pthread_mutex_unlock(&m->mu);
        if (rc) wake(m, p);   /* the faulting thread retries (and faults again): never leave it asleep */
    }
    return NULL;
}

void rpga_map_stats(rpga_map_t *m, rpga_map_stats_t *s) {
    if (!m || !s) return;
    pthread_mutex_lock(&m->mu);
    *s = (rpga_map_stats_t){.faults = m->faults, .wp_faults = m->wp_faults, .reads = m->reads,
                            .zero_fills = m->zero_fills, .writebacks = m->writebacks, .evictions = m->evictions,
                            .resident = m->c_len, .cache_pages = m->cache_pages, .page = m->page,
                            .write_protect = m->wp, .error = m->err, .threads = (uint64_t)m->nthreads,
                            .waits = m->waits, .fault_ns_total = m->fault_ns, .fault_ns_max = m->fault_ns_max};
    pthread_mutex_unlock(&m->mu);
}

static void print_stats(rpga_map_t *m, const char *when) {
    rpga_map_stats_t s;
    rpga_map_stats(m, &s);
    fprintf(stderr, "rpga_map %s stats {\"when\": \"%s\", \"faults\": %llu, \"wp_faults\": %llu, \"reads\": %llu, "
            "\"zero_fills\": %llu, \"writebacks\": %llu, \"evictions\": %llu, \"waits\": %llu, \"resident_mib\": %llu, "
            "\"cache_mib\": %llu, \"read_mib\": %llu, \"written_mib\": %llu, \"fault_us_avg\": %.1f, "
            "\"fault_us_max\": %.1f, \"threads\": %llu, \"write_protect\": %d, \"error\": %d}\n",
            m->name, when, (unsigned long long)s.faults, (unsigned long long)s.wp_faults, (unsigned long long)s.reads,
            (unsigned long long)s.zero_fills, (unsigned long long)s.writebacks, (unsigned long long)s.evictions,
            (unsigned long long)s.waits, (unsigned long long)(s.resident * s.page >> 20),
            (unsigned long long)(s.cache_pages * s.page >> 20), (unsigned long long)(s.reads * s.page >> 20),
            (unsigned long long)(s.writebacks * s.page >> 20),
            s.faults ? (double)s.fault_ns_total / (double)s.faults / 1000.0 : 0.0, (double)s.fault_ns_max / 1000.0,
            (unsigned long long)s.threads, s.write_protect, s.error);
}

static void *stats_thread(void *arg) {
    rpga_map_t *m = arg;
    pthread_mutex_lock(&m->mu);
    while (m->stats_running) {
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_sec += m->stats_sec;
        pthread_cond_timedwait(&m->stats_cv, &m->mu, &ts);
        if (!m->stats_running) break;
        pthread_mutex_unlock(&m->mu);
        print_stats(m, "periodic");
        pthread_mutex_lock(&m->mu);
    }
    pthread_mutex_unlock(&m->mu);
    return NULL;
}

static void release(rpga_map_t *m, int free_regions) {
    if (m->uffd >= 0) close(m->uffd);
    if (m->stop_pipe[0] >= 0) { close(m->stop_pipe[0]); close(m->stop_pipe[1]); }
    if (m->base) munmap(m->base, m->size);
    for (size_t c = 0; m->region && free_regions && c < (size_t)m->n * m->nchunks; c++)
        if (m->region[c]) rpga_free(m->ga, m->region[c]);
    for (int t = 0; t < MAX_THREADS; t++) {
        if (m->mem[t]) rpga_deregister(m->mem[t]);
        free(m->bounce[t]);
    }
    free(m->clock); free(m->state); free(m->region);
    pthread_mutex_destroy(&m->mu);
    pthread_mutex_destroy(&m->alloc_mu);
    pthread_cond_destroy(&m->stats_cv);
    free(m);
}

rpga_map_t *rpga_map(rpga_t *ga, const char *name, uint64_t size, size_t page, size_t cache, void **base) {
    if (!ga || !name || !base || !size) { errno = EINVAL; return NULL; }
    if (!page) page = 64 << 10;
    if (page % 4096) { errno = EINVAL; return NULL; }
    rpga_map_t *m = calloc(1, sizeof *m);
    if (!m) return NULL;
    m->ga = ga;
    snprintf(m->name, sizeof m->name, "%s", name);
    m->page = page;
    m->npages = (size + page - 1) / page;
    m->size = m->npages * page;
    const char *th = getenv("ROCEPOOL_GA_MAP_THREADS");
    m->nthreads = th && *th ? atoi(th) : 8;
    if (m->nthreads < 1) m->nthreads = 1;
    if (m->nthreads > MAX_THREADS - 1) m->nthreads = MAX_THREADS - 1;   /* one bounce more: rpga_map_sync's */
    m->cache_pages = cache ? (cache + page - 1) / page : m->npages;
    if (m->cache_pages < (size_t)m->nthreads + 2) m->cache_pages = (size_t)m->nthreads + 2;
    if (m->cache_pages > m->npages) m->cache_pages = m->npages;
    m->n = rpga_osts(ga);
    m->uffd = -1;
    m->stop_pipe[0] = m->stop_pipe[1] = -1;
    pthread_mutex_init(&m->mu, NULL);
    pthread_cond_init(&m->stats_cv, NULL);
    int err = 0;
    pthread_mutex_init(&m->alloc_mu, NULL);
    const char *ch = getenv("ROCEPOOL_GA_MAP_CHUNK_MIB");
    uint64_t chunk = (ch && *ch ? strtoull(ch, NULL, 10) : 1024) << 20;
    m->chunk_pages = chunk / page ? chunk / page : 1;
    uint64_t share = (m->npages + (uint64_t)m->n - 1) / (uint64_t)m->n;   /* pages per OST */
    if (m->chunk_pages > share) m->chunk_pages = share;
    m->nchunks = (share + m->chunk_pages - 1) / m->chunk_pages;
    m->region = calloc((size_t)m->n * m->nchunks, sizeof *m->region);
    m->state = calloc(m->npages, 1);
    m->clock = calloc(m->cache_pages, sizeof *m->clock);
    if (!m->region || !m->state || !m->clock) { err = ENOMEM; goto fail; }
    for (int t = 0; t <= m->nthreads; t++) {
        m->bounce[t] = aligned_alloc(4096, page);
        if (!m->bounce[t]) { err = ENOMEM; goto fail; }
        m->mem[t] = rpga_register_host(ga, m->bounce[t], page);
        if (!m->mem[t]) { err = EIO; goto fail; }
    }
    /* the OSTs answer before any page is placed: one small chunk now (the regions
     * of the rest come with their first write-back) */
    {
        int rc = ensure_region(m, 0);
        if (rc) { err = -rc; goto fail; }
    }
    /* *base given: there (an application whose pointers assume a fixed address) */
    m->base = mmap(*base, m->size, PROT_READ | PROT_WRITE,
                   MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE | (*base ? MAP_FIXED_NOREPLACE : 0), -1, 0);
    if (m->base == MAP_FAILED) { m->base = NULL; err = errno; goto fail; }
    if (*base && m->base != *base) { munmap(m->base, m->size); m->base = NULL; err = EEXIST; goto fail; }
    m->uffd = (int)syscall(SYS_userfaultfd, O_CLOEXEC | O_NONBLOCK);
    if (m->uffd < 0) { err = errno; goto fail; }
    struct uffdio_api api = {.api = UFFD_API, .features = UFFD_FEATURE_PAGEFAULT_FLAG_WP};
    if (ioctl(m->uffd, UFFDIO_API, &api)) {
        /* an older kernel: no write protection, every placed page counts as dirty */
        close(m->uffd);
        m->uffd = (int)syscall(SYS_userfaultfd, O_CLOEXEC | O_NONBLOCK);
        struct uffdio_api api0 = {.api = UFFD_API};
        if (m->uffd < 0 || ioctl(m->uffd, UFFDIO_API, &api0)) { err = errno; goto fail; }
    } else {
        m->wp = !!(api.features & UFFD_FEATURE_PAGEFAULT_FLAG_WP);
    }
    struct uffdio_register reg = {.range = {.start = (uint64_t)(uintptr_t)m->base, .len = m->size},
                                  .mode = UFFDIO_REGISTER_MODE_MISSING | (m->wp ? UFFDIO_REGISTER_MODE_WP : 0)};
    if (ioctl(m->uffd, UFFDIO_REGISTER, &reg)) {
        if (!m->wp) { err = errno; goto fail; }
        m->wp = 0;                               /* WP refused for this memory: missing pages only */
        reg.mode = UFFDIO_REGISTER_MODE_MISSING;
        if (ioctl(m->uffd, UFFDIO_REGISTER, &reg)) { err = errno; goto fail; }
    }
    if (pipe2(m->stop_pipe, O_CLOEXEC)) { err = errno; goto fail; }
    for (int t = 0; t < m->nthreads; t++) {
        struct targ *a = malloc(sizeof *a);
        if (!a) { err = ENOMEM; goto fail_threads; }
        a->m = m;
        a->t = t;
        if (pthread_create(&m->thr[t], NULL, fault_thread, a)) { free(a); err = EAGAIN; m->nthreads = t; goto fail_threads; }
    }
    const char *ss = getenv("ROCEPOOL_GA_MAP_STATS_SEC");
    m->stats_sec = ss && *ss ? atoi(ss) : 0;
    if (m->stats_sec > 0) {
        m->stats_running = 1;
        if (pthread_create(&m->stats_thr, NULL, stats_thread, m)) m->stats_running = 0;
    }
    *base = m->base;
    return m;
fail_threads:
    if (write(m->stop_pipe[1], "x", 1) != 1) { /* the threads see the pipe close below */ }
    for (int t = 0; t < m->nthreads; t++) pthread_join(m->thr[t], NULL);
fail:
    release(m, 1);
    errno = err;
    return NULL;
}

int rpga_map_sync(rpga_map_t *m) {
    if (!m) return -EINVAL;
    pthread_mutex_lock(&m->mu);
    int rc = m->err;
    for (uint64_t p = 0; !rc && p < m->npages; p++) {
        if ((m->state[p] & (RESIDENT | BUSY)) != RESIDENT || (m->wp && !(m->state[p] & DIRTY))) continue;
        rc = wp_range(m, p, 1);                  /* a concurrent write waits until it is back */
        if (!rc) rc = write_back(m, m->nthreads, p);   /* sync's own bounce buffer */
        if (!rc) {
            m->state[p] = (uint8_t)((m->state[p] & ~DIRTY) | BACKED);
            m->writebacks++;
        }
    }
    pthread_mutex_unlock(&m->mu);
    return rc;
}

int rpga_unmap(rpga_map_t *m, int free_regions) {
    if (!m) return -EINVAL;
    int rc = free_regions ? 0 : rpga_map_sync(m);
    if (m->stats_running) {
        pthread_mutex_lock(&m->mu);
        m->stats_running = 0;
        pthread_cond_signal(&m->stats_cv);
        pthread_mutex_unlock(&m->mu);
        pthread_join(m->stats_thr, NULL);
    }
    if (m->stats_sec > 0) print_stats(m, "unmap");
    if (write(m->stop_pipe[1], "x", 1) != 1) rc = rc ? rc : -EIO;
    for (int t = 0; t < m->nthreads; t++) pthread_join(m->thr[t], NULL);
    struct uffdio_range r = {.start = (uint64_t)(uintptr_t)m->base, .len = m->size};
    ioctl(m->uffd, UFFDIO_UNREGISTER, &r);
    release(m, free_regions);
    return rc;
}
