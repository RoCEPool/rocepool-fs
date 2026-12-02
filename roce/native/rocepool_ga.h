/* rocepool_ga.h -- the global address client library: the memory of all
 * the OSTs as one address space, read and written by address, straight
 * into and out of GPU memory.
 *
 * A region is memory an OST sets aside on request (rpga_alloc): it never
 * moves, is never evicted or written to the tier, and stays until freed or
 * its OST process ends -- it is NOT durable. Its bytes have global
 * addresses:
 *
 *     bits 63..56  OST (its place in the OST list given to rpga_open)
 *     bits 55..40  region (the OST's number for it)
 *     bits 39..0   byte offset in the region (regions up to 1 TiB)
 *
 * so 256 OSTs (128 nodes x 2) and 65535 regions each. Any process given the
 * same OST list, in the same order, reaches the same bytes by the same
 * address; a name (rpga_lookup) is how another process finds a region.
 *
 * rpga_read: one RDMA READ by this host's NIC from the OST's memory into
 * the registered buffer -- GPU memory (GPUDirect: dma-buf or
 * nvidia-peermem) or host memory -- with no lookup, no check and no CPU
 * on the OST. Region descriptors are cached per handle after first use.
 * rpga_write: one request whose data the OST pulls (RDMA READ) out of the
 * buffer and copies into the region. Where the NIC cannot reach the buffer,
 * or the transport cannot publish a region, both go through host memory
 * and RPCs instead (rpga_mem_direct, rpga_stats say which).
 *
 * Consistency is the caller's: there is no lock and no version. A read
 * racing a write to the same bytes may see a mix; ordering between
 * processes is by signalling: a counter the writer bumps after its write
 * (rpga_write_notify) and the reader waits for (rpga_wait), below. A freed region is
 * deregistered first: a read of it fails (-ENOENT), it does not return
 * another region's bytes -- until its region number is handed out again,
 * after 65535 more allocations on that OST: an address must not be kept
 * past its region's free.
 *
 * exiom memory servers. An entry of the list may be an exiom memory server
 * pair instead of an OST: "exiom://tenant@host:port|host:port" -- the
 * control ports of its paths, primary first (rocepool_ga_exiom.c). There
 * a region is the value of a key in the tenant's space: rpga_alloc places
 * it (a name that exists is opened, or -EEXIST when exclusive), rpga_read
 * and rpga_write are one RDMA READ / WRITE by this host's NIC with no CPU
 * on the server; offsets and lengths are multiples of 4 bytes (-EINVAL).
 * Values are durable (the memory server keeps them on NVMe) and versioned:
 * rpga_stage places a new value of a key that is not visible until
 * rpga_commit, which makes it the key's value in one step; an address from
 * rpga_lookup holds for the lease the server gave and is checked again
 * after it -- a key that got another value since reads -ENOENT, never the
 * other value's bytes. A failed request or transfer moves to the next
 * path (rpga_path tells which one is in use and how many moves there
 * were). Verbs backend only (RoCE NICs, softverbs).
 *
 * Return values: 0, or a negative errno: -ENOENT (no such region), -EEXIST
 * (rpga_alloc exclusive, the name exists), -ERANGE (past the region's end,
 * or a size out of range), -ENOSPC (the OST's ROCEPOOL_OST_GA_MIB is used
 * up), -EINVAL, -EIO (transport/server failure). Thread-safe. */
#ifndef ROCEPOOL_GA_H
#define ROCEPOOL_GA_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef uint64_t rpga_addr_t;
#define RPGA_OFFSET_BITS 40
#define RPGA_MAKE(ost, region, off) \
    (((uint64_t)(ost) << 56) | ((uint64_t)((region) & 0xffff) << RPGA_OFFSET_BITS) | ((uint64_t)(off) & ((1ull << RPGA_OFFSET_BITS) - 1)))
#define RPGA_OST(a) ((int)((a) >> 56))
#define RPGA_REGION(a) ((uint32_t)(((a) >> RPGA_OFFSET_BITS) & 0xffff))
#define RPGA_OFFSET(a) ((uint64_t)(a) & ((1ull << RPGA_OFFSET_BITS) - 1))

typedef struct rpga rpga_t;
typedef struct rpga_mem rpga_mem_t;

/* osts: "host:port,host:port,..." (at most 256) */
rpga_t *rpga_open(const char *osts);
void rpga_close(rpga_t *ga);
int rpga_osts(const rpga_t *ga);

/* a region of `size` bytes (zeroed) on OST `ost` (< 0: the OST its name
 * hashes to, or round robin when unnamed). name may be NULL; a named region
 * that exists is opened instead (-EEXIST with exclusive, -ERANGE if it is
 * smaller). *addr: its first byte. */
int rpga_alloc(rpga_t *ga, int ost, const char *name, uint64_t size, int exclusive, rpga_addr_t *addr);
/* the named region (ost < 0: where its name hashes to); size may be NULL */
int rpga_lookup(rpga_t *ga, int ost, const char *name, rpga_addr_t *addr, uint64_t *size);
/* the region containing addr; its address dies with it */
int rpga_free(rpga_t *ga, rpga_addr_t addr);
int rpga_region_size(rpga_t *ga, rpga_addr_t addr, uint64_t *size);

/* buffers: GPU memory (the device runtime of rocepool_devmem.h: CUDA, or
 * the emulator under ROCEPOOL_DEV_EMU=1) or host memory, registered with the
 * NIC once; NULL if base is not device memory / no runtime */
rpga_mem_t *rpga_register_dev(rpga_t *ga, void *base, size_t len);
rpga_mem_t *rpga_register_host(rpga_t *ga, void *base, size_t len);
void rpga_deregister(rpga_mem_t *m);
int rpga_mem_direct(const rpga_mem_t *m);   /* 1: the NIC reaches it; 0: transfers bounce */

/* len bytes between the global address and the buffer at byte offset off */
int rpga_read(rpga_t *ga, rpga_addr_t src, rpga_mem_t *m, size_t off, size_t len);
int rpga_write(rpga_t *ga, rpga_addr_t dst, rpga_mem_t *m, size_t off, size_t len);
/* many at once, every OST in parallel; status[i] per transfer. Returns 0,
 * or the first failure */
int rpga_mread(rpga_t *ga, size_t n, const rpga_addr_t *src, rpga_mem_t *m, const size_t *offs, const size_t *lens,
               int *status);
int rpga_mwrite(rpga_t *ga, size_t n, const rpga_addr_t *dst, rpga_mem_t *m, const size_t *offs, const size_t *lens,
                int *status);

/* ------------------------------------------------ signalling: counters
 * A counter is an 8-byte word (8-byte aligned) in any region, starting at 0
 * (regions are zeroed). The pattern that replaces "write a flag, poll it":
 * the writer rpga_write_notify()s its data and the counter; the reader
 * rpga_wait()s for the count it expects, then reads the data.
 *
 * rpga_add: atomically adds delta to the counter; *value (may be NULL) gets
 * the new count. One round trip to the OST (it does the add: the
 * transports have no RDMA atomics, EFA has none in hardware).
 * rpga_load: the counter's value, one-sided (one 8-byte RDMA READ, no CPU
 * on the OST).
 * rpga_wait: polls the counter one-sided until it is >= at_least (counts
 * only grow), backing off from back-to-back reads to a read every
 * ROCEPOOL_GA_POLL_MAX_US (default 100) microseconds; timeout_ms < 0 waits
 * for ever. -ETIMEDOUT when it does not get there; *value: the last count.
 * rpga_write_notify: rpga_write, then rpga_add(counter, delta) once the
 * bytes are in the region -- a reader that sees the new count reads the new
 * bytes. Nothing is added when the write fails.
 * OSTs only (-EOPNOTSUPP on an exiom entry for add / write_notify). */
int rpga_add(rpga_t *ga, rpga_addr_t counter, uint64_t delta, uint64_t *value);
int rpga_load(rpga_t *ga, rpga_addr_t counter, uint64_t *value);
int rpga_wait(rpga_t *ga, rpga_addr_t counter, uint64_t at_least, int timeout_ms, uint64_t *value);
int rpga_write_notify(rpga_t *ga, rpga_addr_t dst, rpga_mem_t *m, size_t off, size_t len, rpga_addr_t counter,
                      uint64_t delta);

/* ------------------------------------------------ asynchronous transfers
 * Issue now, wait later -- compute while the bytes move. Each call returns
 * a request at once (NULL only when out of memory; bad arguments show in
 * its status); its transfers run on the handle's transfer threads
 * (ROCEPOOL_GA_ASYNC_THREADS, default 8, started on first use), those of
 * different OSTs in parallel. The arrays are copied; the buffer must stay
 * registered until the request completes.
 * *_notify: once every transfer of the request succeeded, rpga_add(counter,
 * delta) -- one notification for the whole batch.
 * rpga_test: 1 when complete, 0 while running. rpga_req_wait: blocks until
 * complete, fills status[i] per transfer (status may be NULL), frees the
 * request and returns 0 or the first failure (or the notification's).
 * Every request must be waited for exactly once; rpga_close waits for the
 * transfers still running, but does not free their requests. */
typedef struct rpga_req rpga_req_t;
rpga_req_t *rpga_iread(rpga_t *ga, rpga_addr_t src, rpga_mem_t *m, size_t off, size_t len);
rpga_req_t *rpga_iwrite(rpga_t *ga, rpga_addr_t dst, rpga_mem_t *m, size_t off, size_t len);
rpga_req_t *rpga_iwrite_notify(rpga_t *ga, rpga_addr_t dst, rpga_mem_t *m, size_t off, size_t len,
                               rpga_addr_t counter, uint64_t delta);
rpga_req_t *rpga_imread(rpga_t *ga, size_t n, const rpga_addr_t *src, rpga_mem_t *m, const size_t *offs,
                        const size_t *lens);
rpga_req_t *rpga_imwrite(rpga_t *ga, size_t n, const rpga_addr_t *dst, rpga_mem_t *m, const size_t *offs,
                         const size_t *lens);
rpga_req_t *rpga_imwrite_notify(rpga_t *ga, size_t n, const rpga_addr_t *dst, rpga_mem_t *m, const size_t *offs,
                                const size_t *lens, rpga_addr_t counter, uint64_t delta);
int rpga_test(rpga_req_t *req);
int rpga_req_wait(rpga_req_t *req, int *status);

/* bytes read one-sided / through RPCs, bytes written pulled by the OST /
 * through host memory, round trips */
void rpga_stats(rpga_t *ga, uint64_t *read_direct, uint64_t *read_rpc, uint64_t *write_direct, uint64_t *write_bounced,
                uint64_t *rpcs);

/* exiom memory servers only (-EOPNOTSUPP on an OST): a new value of key
 * `name`, placed but not visible (rpga_lookup still finds the old one)
 * until rpga_commit; write it with rpga_write first. */
int rpga_stage(rpga_t *ga, int ost, const char *name, uint64_t size, rpga_addr_t *addr);
int rpga_commit(rpga_t *ga, rpga_addr_t addr);
/* the path in use (index of its endpoint, -1: none) and the moves so far */
int rpga_path(rpga_t *ga, int ost, int *endpoint, uint64_t *failovers);

/* Mapped regions (rocepool_ga_map.c): `size` bytes of global memory at
 * ordinary addresses (*base; if *base is not NULL on entry the mapping is
 * placed there, or fails with EEXIST), for code that keeps pointers into one big
 * region (an in-memory engine's buffer pool) and should run unchanged.
 * Page p (`page` bytes, a multiple of 4 KiB; 0: 64 KiB) lives on OST p % n
 * in the region "<name>.<ost>"; this host keeps at most `cache` bytes of
 * pages (0: all), reading a missing page from its OST on first access
 * (userfaultfd), writing a dirty page back before dropping it. A fresh
 * mapping starts zeroed. Not shared between processes (private memory);
 * rpga_map_sync writes every dirty page back; rpga_unmap(m, 1) also frees
 * the OST regions. NULL + errno if userfaultfd or the regions are not
 * available. ROCEPOOL_GA_MAP_THREADS: fault threads (default 8);
 * ROCEPOOL_GA_MAP_STATS_SEC=N: a stats line on stderr every N s. */
typedef struct rpga_map rpga_map_t;
typedef struct {
    uint64_t faults, wp_faults, reads, zero_fills, writebacks, evictions, resident, cache_pages, page;
    uint64_t threads, waits, fault_ns_total, fault_ns_max;   /* fault threads; faults that waited for another */
    int write_protect;   /* 1: first writes are seen (clean pages are not written back) */
    int error;           /* the fault thread's first error (negative errno), 0 if none */
} rpga_map_stats_t;
rpga_map_t *rpga_map(rpga_t *ga, const char *name, uint64_t size, size_t page, size_t cache, void **base);
int rpga_map_sync(rpga_map_t *m);
void rpga_map_stats(rpga_map_t *m, rpga_map_stats_t *s);
int rpga_unmap(rpga_map_t *m, int free_regions);

#ifdef __cplusplus
}
#endif
#endif
