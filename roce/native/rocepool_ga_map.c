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
 *  - page p (`page` bytes, a multiple of 4 KiB) lives on OST p % n at offset
 *    (p / n) * page of one region per OST ("<name>.<ost>");
 *  - a missing page is read from its OST (one rpga_read into a registered
 *    bounce buffer) -- or zero-filled if it was never written back -- and
 *    placed write-protected (UFFDIO_COPY_MODE_WP);
 *  - the first write to a resident page is a write-protect fault: the page
 *    is marked dirty and unprotected;
 *  - past `cache` bytes resident, the oldest page (clock) is written back
 *    if dirty -- write-protected first, so a concurrent write waits -- and
 *    dropped (MADV_DONTNEED): its next access is a missing page again;
 *  - rpga_map_sync writes every dirty page back.
 * Without userfaultfd write protection every page placed is treated as
 * dirty (written back when dropped).
 *
 * One fault thread serves all faults (a prototype: the throughput limit is
 * one read per fault, in sequence). Not durable: the OST regions are. */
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
#include <unistd.h>

struct rpga_map {
    rpga_t *ga;
    char name[96];
    uint8_t *base;
    uint64_t size, npages;
    size_t page, cache_pages;
    int n;                       /* OSTs */
    rpga_addr_t *region;         /* per OST: its region's first byte */
    int uffd, wp;                /* wp: the kernel write-protects for us */
    int stop_pipe[2];
    pthread_t thr;
    pthread_mutex_t mu;
    uint8_t *state;              /* per page: RESIDENT | DIRTY | BACKED */
    uint64_t *clock;             /* resident pages, oldest first (a ring) */
    size_t c_head, c_len;
    uint8_t *bounce;
    rpga_mem_t *mem;
    uint64_t faults, wp_faults, reads, zero_fills, writebacks, evictions;
    int err;                     /* first error of the fault thread (negative errno) */
};

enum { RESIDENT = 1, DIRTY = 2, BACKED = 4 };

static rpga_addr_t page_addr(const rpga_map_t *m, uint64_t p) {
    return m->region[p % (uint64_t)m->n] + (p / (uint64_t)m->n) * m->page;
}

static int wp_range(rpga_map_t *m, uint64_t p, int on) {
    if (!m->wp) return 0;
    struct uffdio_writeprotect w = {.range = {.start = (uint64_t)(uintptr_t)(m->base + p * m->page), .len = m->page},
                                    .mode = on ? UFFDIO_WRITEPROTECT_MODE_WP : 0};
    return ioctl(m->uffd, UFFDIO_WRITEPROTECT, &w) ? -errno : 0;
}

/* write page p back to its OST (the caller holds mu; the page is resident) */
static int write_back(rpga_map_t *m, uint64_t p) {
    memcpy(m->bounce, m->base + p * m->page, m->page);
    int rc = rpga_write(m->ga, page_addr(m, p), m->mem, 0, m->page);
    if (rc) return rc;
    m->state[p] = (uint8_t)((m->state[p] & ~DIRTY) | BACKED);
    m->writebacks++;
    return 0;
}

/* drop the oldest resident page (the caller holds mu) */
static int evict_one(rpga_map_t *m) {
    while (m->c_len) {
        uint64_t p = m->clock[m->c_head];
        m->c_head = (m->c_head + 1) % m->cache_pages;
        m->c_len--;
        if (!(m->state[p] & RESIDENT)) continue;
        int rc = wp_range(m, p, 1);              /* a write from now on waits for this thread */
        if (rc) return rc;
        if ((m->state[p] & DIRTY) || !m->wp) {
            rc = write_back(m, p);
            if (rc) return rc;
        }
        if (madvise(m->base + p * m->page, m->page, MADV_DONTNEED)) return -errno;
        m->state[p] &= (uint8_t)~(RESIDENT | DIRTY);
        m->evictions++;
        return 0;
    }
    return 0;
}

static void wake(rpga_map_t *m, uint64_t p) {
    struct uffdio_range r = {.start = (uint64_t)(uintptr_t)(m->base + p * m->page), .len = m->page};
    ioctl(m->uffd, UFFDIO_WAKE, &r);
}

static int place(rpga_map_t *m, uint64_t p, int write) {
    if (m->c_len == m->cache_pages) {
        int rc = evict_one(m);
        if (rc) return rc;
    }
    if (m->state[p] & BACKED) {
        int rc = rpga_read(m->ga, page_addr(m, p), m->mem, 0, m->page);
        if (rc) return rc;
        m->reads++;
    } else {
        memset(m->bounce, 0, m->page);       /* never written back: zero */
        m->zero_fills++;
    }
    /* a write fault: placed writable and dirty; a read: placed protected, so
     * the first write is seen */
    int protect = m->wp && !write;
    struct uffdio_copy c = {.dst = (uint64_t)(uintptr_t)(m->base + p * m->page),
                            .src = (uint64_t)(uintptr_t)m->bounce, .len = m->page,
                            .mode = protect ? UFFDIO_COPY_MODE_WP : 0};
    if (ioctl(m->uffd, UFFDIO_COPY, &c)) {
        if (errno == EEXIST) { wake(m, p); return 0; }   /* placed meanwhile */
        return -errno;
    }
    m->state[p] |= RESIDENT;
    if (!protect) m->state[p] |= DIRTY;
    m->clock[(m->c_head + m->c_len) % m->cache_pages] = p;
    m->c_len++;
    return 0;
}

static void *fault_thread(void *arg) {
    rpga_map_t *m = arg;
    struct pollfd pf[2] = {{.fd = m->uffd, .events = POLLIN}, {.fd = m->stop_pipe[0], .events = POLLIN}};
    for (;;) {
        if (poll(pf, 2, -1) < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (pf[1].revents) break;
        struct uffd_msg msg;
        ssize_t got = read(m->uffd, &msg, sizeof msg);
        if (got != (ssize_t)sizeof msg) continue;
        if (msg.event != UFFD_EVENT_PAGEFAULT) continue;
        uint64_t a = msg.arg.pagefault.address;
        uint64_t p = (a - (uint64_t)(uintptr_t)m->base) / m->page;
        int rc = 0;
        pthread_mutex_lock(&m->mu);
        if (msg.arg.pagefault.flags & UFFD_PAGEFAULT_FLAG_WP) {
            m->wp_faults++;
            if (m->state[p] & RESIDENT) {
                m->state[p] |= DIRTY;
                rc = wp_range(m, p, 0);          /* unprotects and wakes */
            } else {
                wake(m, p);                      /* dropped meanwhile: it faults again as missing */
            }
        } else {
            m->faults++;
            rc = place(m, p, !!(msg.arg.pagefault.flags & UFFD_PAGEFAULT_FLAG_WRITE));
        }
        if (rc && !m->err) {
            m->err = rc;
            fprintf(stderr, "rpga_map %s: page %llu: %s\n", m->name, (unsigned long long)p, strerror(-rc));
        }
        pthread_mutex_unlock(&m->mu);
        if (rc) wake(m, p);   /* the faulting thread retries (and faults again): never leave it asleep */
    }
    return NULL;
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
    m->cache_pages = cache ? (cache + page - 1) / page : m->npages;
    if (m->cache_pages < 2) m->cache_pages = 2;
    if (m->cache_pages > m->npages) m->cache_pages = m->npages;
    m->n = rpga_osts(ga);
    m->uffd = -1;
    m->stop_pipe[0] = m->stop_pipe[1] = -1;
    pthread_mutex_init(&m->mu, NULL);
    int err = 0;
    m->region = calloc((size_t)m->n, sizeof *m->region);
    m->state = calloc(m->npages, 1);
    m->clock = calloc(m->cache_pages, sizeof *m->clock);
    m->bounce = aligned_alloc(4096, page);
    if (!m->region || !m->state || !m->clock || !m->bounce) { err = ENOMEM; goto fail; }
    m->mem = rpga_register_host(ga, m->bounce, page);
    if (!m->mem) { err = EIO; goto fail; }
    uint64_t per_ost = ((m->npages + (uint64_t)m->n - 1) / (uint64_t)m->n) * page;
    for (int o = 0; o < m->n; o++) {
        char rn[128];
        snprintf(rn, sizeof rn, "%s.%d", name, o);
        int rc = rpga_alloc(ga, o, rn, per_ost, 0, &m->region[o]);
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
    if (pthread_create(&m->thr, NULL, fault_thread, m)) { err = EAGAIN; goto fail; }
    *base = m->base;
    return m;
fail:
    if (m->uffd >= 0) close(m->uffd);
    if (m->stop_pipe[0] >= 0) { close(m->stop_pipe[0]); close(m->stop_pipe[1]); }
    if (m->base) munmap(m->base, m->size);
    for (int o = 0; m->region && o < m->n; o++)
        if (m->region[o]) rpga_free(ga, m->region[o]);
    if (m->mem) rpga_deregister(m->mem);
    free(m->bounce); free(m->clock); free(m->state); free(m->region);
    free(m);
    errno = err;
    return NULL;
}

int rpga_map_sync(rpga_map_t *m) {
    if (!m) return -EINVAL;
    pthread_mutex_lock(&m->mu);
    int rc = m->err;
    for (uint64_t p = 0; !rc && p < m->npages; p++) {
        if (!(m->state[p] & RESIDENT) || (m->wp && !(m->state[p] & DIRTY))) continue;
        rc = wp_range(m, p, 1);                  /* a concurrent write waits until it is back */
        if (!rc) rc = write_back(m, p);
    }
    pthread_mutex_unlock(&m->mu);
    return rc;
}

void rpga_map_stats(rpga_map_t *m, rpga_map_stats_t *s) {
    if (!m || !s) return;
    pthread_mutex_lock(&m->mu);
    *s = (rpga_map_stats_t){.faults = m->faults, .wp_faults = m->wp_faults, .reads = m->reads,
                            .zero_fills = m->zero_fills, .writebacks = m->writebacks, .evictions = m->evictions,
                            .resident = m->c_len, .cache_pages = m->cache_pages, .page = m->page,
                            .write_protect = m->wp, .error = m->err};
    pthread_mutex_unlock(&m->mu);
}

int rpga_unmap(rpga_map_t *m, int free_regions) {
    if (!m) return -EINVAL;
    int rc = free_regions ? 0 : rpga_map_sync(m);
    if (write(m->stop_pipe[1], "x", 1) != 1) rc = rc ? rc : -EIO;
    pthread_join(m->thr, NULL);
    struct uffdio_range r = {.start = (uint64_t)(uintptr_t)m->base, .len = m->size};
    ioctl(m->uffd, UFFDIO_UNREGISTER, &r);
    close(m->uffd);
    close(m->stop_pipe[0]);
    close(m->stop_pipe[1]);
    munmap(m->base, m->size);
    for (int o = 0; free_regions && o < m->n; o++) rpga_free(m->ga, m->region[o]);
    rpga_deregister(m->mem);
    free(m->bounce); free(m->clock); free(m->state); free(m->region);
    pthread_mutex_destroy(&m->mu);
    free(m);
    return rc;
}
