#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
/* ofi_transport.c -- the transport API of roce_transport.h on libfabric
 * (OFI) reliable-datagram endpoints, for fabrics without RoCE: AWS EFA
 * (provider "efa": SRD, hardware RDMA read on Nitro v4+) above all, and
 * any other libfabric provider with FI_EP_RDM + FI_MSG + FI_RMA (the
 * "tcp" provider is how this file is tested without an EFA).
 *
 * The servers, clients, interception library and tools are unchanged:
 * this file replaces roce_transport.c at build time (build.sh picks it
 * when the host has an EFA device, or ROCE_BACKEND=ofi).
 *
 * Shape (why it differs from the RC transport):
 *  - RDM endpoints are connectionless and EFA has few queue pairs per
 *    device, so endpoints are pooled, not per connection: a server owns K
 *    endpoints (ROCE_OFI_SERVER_EPS, default one per 4 cores, 2..16), each
 *    served by one pinned worker thread -- thread-per-core; a client
 *    process owns E endpoints per domain (ROCE_OFI_CLIENT_EPS, default 2)
 *    that its threads check out per request. A "connection" is a TCP
 *    socket to the server's port (the bootstrap: endpoint names are
 *    exchanged on it, and its EOF is the liveness signal rdma_cm events
 *    gave the RC transport) plus the addresses learnt on it.
 *  - Requests: a small SEND carries a header (reply-to address, a tag,
 *    up to 4 source descriptors) and the inline bytes; the server RDMA
 *    READs the sources (the client's registered memory) into a pool
 *    buffer -- the same envelope protocol as the RC transport.
 *  - Replies: the client posts a receive into a registered pool buffer
 *    before sending; the server SENDs the reply from the registered buffer
 *    its handler built it in (roce_reply_alloc) -- the provider moves
 *    large messages zero-copy (EFA: device RDMA read of the sender's
 *    buffer). Each reply echoes the request's tag, so a reply that
 *    arrives after its request timed out is recognised and dropped.
 *  - RDM does not order operations: roce_client_rdma_read issues its
 *    ranges concurrently, and roce_transport_reads_ordered() returns 0 so
 *    callers validate one-sided reads accordingly (rocepool_client.c).
 *  - Addresses in descriptors are virtual addresses when the provider
 *    has FI_MR_VIRT_ADDR (EFA), offsets into the region otherwise (tcp);
 *    roce_server_mem_addr() gives servers the right one. Keys must fit
 *    32 bits (EFA's do).
 *
 * Environment: ROCE_OFI_PROVIDER (default "efa" when an EFA device exists,
 * else "tcp"), ROCE_OFI_FABRIC (default "efa" on EFA: see ofi_fabric),
 * ROCE_OFI_RAILS / ROCE_OFI_RAIL (several devices: see
 * dom_get), ROCE_OFI_SERVER_EPS, ROCE_OFI_CLIENT_EPS, ROCE_POLL_SPIN_US,
 * ROCE_BUFPOOL_MAX, ROCE_PIN_THREADS, ROCE_SERVER_DRAIN_MS.
 */
#include "roce_transport.h"

#include <arpa/inet.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <linux/futex.h>
#include <sys/syscall.h>
#include <pthread.h>
#include <sched.h>
#include <sys/prctl.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include <rdma/fabric.h>
#include <rdma/fi_cm.h>
#include <rdma/fi_domain.h>
#include <rdma/fi_endpoint.h>
#include <rdma/fi_eq.h>
#include <rdma/fi_errno.h>
#include <rdma/fi_rma.h>

#define OFI_API FI_VERSION(1, 18)
#define RT_MAX_SRC 4
/* request header + inline bytes, and small replies. 64 KiB (was 16): a
 * request up to it carries its payload, so the server does not pull it --
 * on EFA without RDMA read in hardware (i3en) a pull moves only while the
 * client polls, and ior-hard-write's 47008-byte pieces each cost the OST
 * ~0.4 ms of transport for 30 us of work (run 40309495341). 64 KiB is EFA's
 * medium-message size (FI_EFA_INTER_MAX_MEDIUM_MESSAGE_SIZE): sent at once,
 * no handshake. */
#define SMALL_FRAME (64 * 1024)
#define HEADROOM 64                  /* before a pooled reply: room for the reply header */
#define RX_DEPTH_DEFAULT 64          /* posted request buffers per server endpoint */
#define MAX_DOMS 40
#define SRV_DOMS_MAX 16
#define MAX_CEPS 64

#define REQ_MAGIC 0x3151464fu  /* "OFQ1" */
#define REP_MAGIC 0x3152464fu  /* "OFR1" */
#define HS_MAGIC 0x3148464fu   /* "OFH1": bootstrap */

struct ofi_src { uint64_t addr; uint32_t key; uint32_t len; };
struct req_hdr {
    uint32_t magic, inline_len, total_len, nsrc;
    uint64_t reply_to, tag;
    struct ofi_src src[RT_MAX_SRC];
};
struct rep_hdr { uint32_t magic, status; uint64_t tag; };
#define REQ_HDR ((uint32_t)sizeof(struct req_hdr))
#define REP_HDR ((uint32_t)sizeof(struct rep_hdr))

/* ------------------------------------------------------------- errors */
static __thread char g_last_error[512];
const char *roce_last_error(void) { return g_last_error; }
static void set_error(const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(g_last_error, sizeof(g_last_error), fmt, ap);
    va_end(ap);
}
static void set_fi_error(const char *what, ssize_t rc) {
    set_error("%s: %s (%zd)", what, fi_strerror((int)(rc < 0 ? -rc : rc)), rc);
}
static uint32_t env_u32(const char *name, uint32_t dflt) {
    const char *e = getenv(name);
    long v = (e && *e) ? strtol(e, NULL, 10) : 0;
    return v > 0 ? (uint32_t)v : dflt;
}

/* Up to which size a request or a reply travels as one message, copied
 * into (and out of) a small frame, rather than from a registered buffer: a
 * larger request's payload is pulled by the server (an RMA read: no copy,
 * one more exchange), a larger reply is sent from its pool buffer and
 * tracked until it completes. ROCE_OFI_SMALL_KIB = 16, 32 or 64 for both
 * (64 is the default and the size of the frames themselves, SMALL_FRAME:
 * receivers take any of them, so processes with different values work
 * together); ROCE_OFI_SMALL_REPLY_KIB for replies alone -- the two are
 * different mechanisms and need not cross over at the same size.
 *
 * Where they cross over is the NIC's and the provider's doing, not the
 * storage's: EFA carries a message above its ~8.9 KiB MTU as several
 * packets under one of its own protocols, and reads remote memory in
 * hardware only on some generations. So it is measured on site
 * (tools/roce_onsite.py calibrate_small_frame) and kept per EFA generation
 * (tools/efa_profiles.json). */
static size_t small_kib(const char *name, size_t dflt) {
    uint32_t k = env_u32(name, 0);
    return (k == 16 || k == 32 || k == 64) ? (size_t)k * 1024 : dflt;
}
static size_t small_req(void) {
    static size_t v;
    if (!v) v = small_kib("ROCE_OFI_SMALL_KIB", SMALL_FRAME);
    return v;
}
static size_t small_rep(void) {
    static size_t v;
    if (!v) v = small_kib("ROCE_OFI_SMALL_REPLY_KIB", small_req());
    return v;
}
static uint64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}
static long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000L + ts.tv_nsec / 1000000L;
}
static long now_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000000L + ts.tv_nsec / 1000L;
}

/* ------------------------------------------------ client-side wait counters
 * Where a client's time per request goes, which no server counter shows: on
 * 2 x hpc6id the MDTs accounted for ~25 us of a metadata operation's ~85 us
 * and their threads were 20-30% busy; the ranks were 100% busy, most of it
 * in the wait loop's system calls. ROCEPOOL_CLIENT_STATS=1: the counters
 * live in /dev/shm/rocepool-client-<pid>.stats (uint64 each, in this order;
 * tools/procstat.py reads them at every phase boundary):
 *   magic, small requests, their ns from entry to the request posted, their
 *   ns from there to the reply, bulk requests, the same two for them, wait
 *   loop turns, sleeps in it (poll / fi_cq_sread / nanosleep over 2 us),
 *   their ns, ns of busy polling before the first sleep */
enum { CL_MAGIC, CL_SMALL, CL_SMALL_PREP, CL_SMALL_WAIT, CL_BULK, CL_BULK_PREP, CL_BULK_WAIT, CL_LOOPS, CL_SLEEPS,
       CL_SLEEP_NS, CL_SPIN_NS, CL_N };
#define CL_STATS_MAGIC 0x726f6365636c7331ull   /* "rocecls1" */
static uint64_t cl_local[CL_N];
static uint64_t *cl_stats = cl_local;
static char cl_path[64];
static pthread_once_t cl_once = PTHREAD_ONCE_INIT;
static void cl_unlink(void) { if (cl_path[0] && cl_stats != cl_local) unlink(cl_path); }
static void cl_child(void) { cl_stats = cl_local; cl_path[0] = 0; }  /* a fork: not the parent's counters */
static void cl_init(void) {
    const char *on = getenv("ROCEPOOL_CLIENT_STATS");
    if (!on || strcmp(on, "1")) return;
    snprintf(cl_path, sizeof(cl_path), "/dev/shm/rocepool-client-%d.stats", (int)getpid());
    int fd = open(cl_path, O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) return;
    void *m = ftruncate(fd, sizeof(cl_local)) ? MAP_FAILED : mmap(NULL, sizeof(cl_local), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (m == MAP_FAILED) { unlink(cl_path); return; }
    cl_stats = m;
    cl_stats[CL_MAGIC] = CL_STATS_MAGIC;
    atexit(cl_unlink);
    pthread_atfork(NULL, NULL, cl_child);
}
static inline void cl_add(int k, uint64_t v) { __atomic_fetch_add(&cl_stats[k], v, __ATOMIC_RELAXED); }
int roce_transport_reads_ordered(void) { return 0; }

/* ------------------------------------------------------------ domains */
struct bufpool;
struct ofi_ep;

struct ofi_dom {
    char prov[32], name[128];
    int rail;                     /* index among the rails (ROCE_OFI_RAILS) */
    int inst;                     /* a server's further domains on the same rail (ROCE_OFI_SERVER_DOMAINS); 0: the shared one */
    struct fi_info *info;
    struct fid_fabric *fabric;
    struct fid_domain *domain;
    struct fid_av *av;            /* clients' AV (server endpoints) */
    pthread_mutex_t av_lk;
    /* client endpoint pool */
    pthread_mutex_t lk;
    pthread_cond_t cv;
    int virt;                     /* FI_MR_VIRT_ADDR: remote addresses are virtual, else offsets */
    struct ofi_ep *ceps[MAX_CEPS];
    int nceps;
    int ceps_cap;                 /* endpoint creation failed at this count (device out of QPs); 0 = none yet */
    struct ofi_ep *cfree;
    struct bufpool *onepool;      /* lanes: the pool last received into, how often that changed */
    int pools;
    atomic_ullong gen;
};
static struct ofi_dom *g_doms[MAX_DOMS];
static int g_ndoms;
static pthread_mutex_t g_doms_lk = PTHREAD_MUTEX_INITIALIZER;

static const char *ofi_provider(void) {
    const char *p = getenv("ROCE_OFI_PROVIDER");
    if (p && *p) return p;
    DIR *d = opendir("/sys/class/infiniband");
    int efa = 0;
    if (d) {
        struct dirent *e;
        /* named efa* on older kernels, rdmap<bus>s<slot> on newer ones: the
         * PCI driver tells */
        while ((e = readdir(d))) {
            if (!strncmp(e->d_name, "efa", 3)) efa = 1;
            if (e->d_name[0] == '.') continue;
            char path[512], tgt[512];
            snprintf(path, sizeof(path), "/sys/class/infiniband/%s/device/driver", e->d_name);
            ssize_t n = readlink(path, tgt, sizeof(tgt) - 1);
            if (n > 0) {
                tgt[n] = 0;
                const char *b = strrchr(tgt, '/');
                if (!strcmp(b ? b + 1 : tgt, "efa")) efa = 1;
            }
        }
        closedir(d);
    }
    return efa ? "efa" : "tcp";
}
static int ip_provider(const char *prov) { return strcmp(prov, "efa") != 0; }

/* The fabric to take when the provider offers several (ROCE_OFI_FABRIC; "any":
 * the provider's first). EFA: "efa", the RDM path with libfabric's own
 * protocols -- message segmentation, unexpected-message buffering, RNR
 * handling. libfabric 2.x also offers "efa-direct", and lists it FIRST, on
 * devices with RDMA read, write and unsolicited write receive (newer EFA
 * generations); it has none of those protocols: messages up to the MTU only,
 * no buffering of a message whose receive is not posted yet, and its queue
 * pairs retry RNR forever -- so a frame of ours (up to SMALL_FRAME) or a send
 * that finds no posted receive does not fail, it never completes. A pool on
 * 2 x g6e.8xlarge hung at its first write across the machines, every process
 * busy, nothing logged; i3en / hpc6id, whose EFA lacks one of the three,
 * never offered efa-direct for MSG+RMA. */
static const char *ofi_fabric(const char *prov) {
    const char *f = getenv("ROCE_OFI_FABRIC");
    if (f && *f) return strcmp(f, "any") ? f : NULL;
    return strcmp(prov, "efa") ? NULL : "efa";
}

/* the local IPv4 address the kernel would use to reach host (for IP-based providers) */
static int local_ip_for(const char *host, char *out, size_t n) {
    struct addrinfo hints = {.ai_family = AF_INET, .ai_socktype = SOCK_DGRAM}, *ai = NULL;
    if (getaddrinfo(host, "9", &hints, &ai) || !ai) return -1;
    int s = socket(AF_INET, SOCK_DGRAM, 0);
    int rc = -1;
    if (s >= 0 && connect(s, ai->ai_addr, ai->ai_addrlen) == 0) {
        struct sockaddr_in sa;
        socklen_t sl = sizeof(sa);
        if (getsockname(s, (struct sockaddr *)&sa, &sl) == 0 && inet_ntop(AF_INET, &sa.sin_addr, out, (socklen_t)n)) rc = 0;
    }
    if (s >= 0) close(s);
    freeaddrinfo(ai);
    return rc;
}

/* Rails: one fabric domain per network device. A host with several EFA
 * devices (hpc6id.32xlarge: one per network card, 200 Gb/s only with both)
 * gets one rail per device: clients spread their connections over the rails
 * (next_rail), each server serves on one (ROCE_OFI_RAIL, default 0) and
 * tools/io500_run.py spreads the servers of a host over them.
 * ROCE_OFI_RAILS=n overrides the count; more rails than devices opens
 * further, independent domains on the same devices (their own AVs and
 * memory keys -- how the multi-rail paths are tested on one device). */
static int g_rails;            /* 0: not known yet */
static int rails_of(int ndev) {
    int r = (int)env_u32("ROCE_OFI_RAILS", (uint32_t)(ndev > 0 ? ndev : 1));
    return r > MAX_DOMS ? MAX_DOMS : r;
}
int roce_transport_rails(void) { return g_rails > 0 ? g_rails : 1; }
int roce_transport_domains_open(void) { return g_ndoms; }
static int next_rail(void) {  /* round robin; dom_get takes it modulo the rail count */
    static atomic_uint rr;
    return (int)(atomic_fetch_add(&rr, 1) & 0xffff);
}
/* ROCE_OFI_RAIL: a rail index, or "numa": the device on this server's NUMA
 * node (ROCEPOOL_NUMA_NODE, the node io500_run pins it to) -- its DMA stays
 * local -- else rail 0 */
#define RAIL_NUMA (-1)
static int server_rail(void) {
    const char *e = getenv("ROCE_OFI_RAIL");
    if (e && !strcmp(e, "numa")) return RAIL_NUMA;
    return (int)env_u32("ROCE_OFI_RAIL", 0);
}
/* the NUMA node of a device's PCI function (-1: unknown) */
static int dev_numa(const struct fi_info *i) {
    if (!i->nic || !i->nic->bus_attr || i->nic->bus_attr->bus_type != FI_BUS_PCI) return -1;
    const struct fi_pci_attr *p = &i->nic->bus_attr->attr.pci;
    char path[128];
    snprintf(path, sizeof(path), "/sys/bus/pci/devices/%04x:%02x:%02x.%x/numa_node", p->domain_id, p->bus_id,
             p->device_id, p->function_id);
    FILE *f = fopen(path, "r");
    int n = -1;
    if (f) {
        if (fscanf(f, "%d", &n) != 1) n = -1;
        fclose(f);
    }
    return n;
}

/* Huge pages for libfabric's EFA buffers, or ordinary memory when too few
 * are free. efa takes its packet pools from huge pages by default
 * (FI_EFA_USE_HUGE_PAGE); a process that faults one in with none left gets
 * SIGBUS -- on 3 x i3en.12xlarge (gh-47729897524) dozens of `sync`
 * processes died so inside libfabric and IOR aborted. Before libfabric
 * first reads its settings: with fewer than ROCEPOOL_HUGEPAGE_MIN_FREE_MIB
 * (default 1024) MiB of huge pages free, FI_EFA_USE_HUGE_PAGE=0 -- slower
 * to set up, nothing else changes. A value the user set is left alone.
 * The transport's stats show what was chosen (huge_pages). */
static int g_huge_state = -1;          /* -1 not looked at, 0 off (ordinary memory), 1 on */
static long long g_huge_free_mib = -1;
/* from a meminfo file: 1 huge pages for libfabric, 0 ordinary memory (fewer
 * than need_mib free), -2 none configured, -1 unknown (no huge page lines);
 * *free_mib what is
 * free. Exported for tests/test_ofi_huge_pages.py. */
int roce_ofi_huge_decide(const char *meminfo, long long need_mib, long long *free_mib) {
    long long total = -1, freep = -1, kib = -1;
    FILE *f = fopen(meminfo, "r");
    if (f) {
        char line[256];
        while (fgets(line, sizeof(line), f)) {
            long long v;
            if (sscanf(line, "HugePages_Total: %lld", &v) == 1) total = v;
            else if (sscanf(line, "HugePages_Free: %lld", &v) == 1) freep = v;
            else if (sscanf(line, "Hugepagesize: %lld kB", &v) == 1) kib = v;
        }
        fclose(f);
    }
    if (total < 0 || freep < 0 || kib <= 0) return -1;
    if (free_mib) *free_mib = freep * kib / 1024;
    if (total == 0) return -2;                     /* none configured: ordinary memory anyway */
    return freep * kib / 1024 < need_mib ? 0 : 1;
}
static void efa_huge_page_guard(void) {
    if (g_huge_state != -1) return;
    const char *set = getenv("FI_EFA_USE_HUGE_PAGE");
    if (set && *set) { g_huge_state = strcmp(set, "0") ? 1 : 0; return; }
    const char *mn = getenv("ROCEPOOL_HUGEPAGE_MIN_FREE_MIB");
    long long need = mn && *mn ? atoll(mn) : 1024;
    int d = roce_ofi_huge_decide("/proc/meminfo", need, &g_huge_free_mib);
    if (d == -2) { g_huge_state = 0; return; }     /* none configured */
    if (d < 0) { g_huge_state = 1; return; }       /* unknown: libfabric decides */
    g_huge_state = d;
    if (!d && g_huge_free_mib >= 0) {
        setenv("FI_EFA_USE_HUGE_PAGE", "0", 1);
        fprintf(stderr, "ofi: huge pages off for this process: %lld MiB free < %lld MiB (FI_EFA_USE_HUGE_PAGE=0)\n",
                g_huge_free_mib, need);
    }
}

/* the domain of `rail` for local address `src_ip` (NULL: the provider's) */
static struct ofi_dom *dom_get_inst(const char *src_ip, int rail, int inst) {
    const char *prov = ofi_provider();
    /* EFA hands same-host peers to libfabric's shm provider, whose large
     * messages and RMA reads stalled with our MR mode on c5n (2026-10-23:
     * "unidentified operation type", requests timing out at 1 MiB). The
     * EFA device serves same-host peers itself: use it unless asked not to.
     * Read by libfabric when it first initialises the providers. */
    if (!strcmp(prov, "efa")) setenv("FI_EFA_ENABLE_SHM_TRANSFER", "0", 0);
    if (!strcmp(prov, "efa")) efa_huge_page_guard();
    struct fi_info *hints = fi_allocinfo();
    if (!hints) { set_error("fi_allocinfo failed"); return NULL; }
    hints->ep_attr->type = FI_EP_RDM;
    hints->caps = FI_MSG | FI_RMA | FI_READ | FI_REMOTE_READ | FI_SEND | FI_RECV;
    /* device (GPU) memory in RDMA: requested only where asked for
     * (tools/roce_preflight.py sets it on EFA hosts with GPUs), since a
     * provider without it would otherwise not be offered at all */
    const char *hm = getenv("ROCE_OFI_HMEM");
    int want_hmem = hm && !strcmp(hm, "1");
    if (want_hmem) hints->caps |= FI_HMEM;
    hints->mode = FI_CONTEXT | FI_CONTEXT2;
    hints->domain_attr->mr_mode = FI_MR_LOCAL | FI_MR_VIRT_ADDR | FI_MR_ALLOCATED | FI_MR_PROV_KEY;
    /* FI_HMEM needs FI_MR_HMEM: the provider takes device buffers only with
     * their registrations' descriptors (ours always carry one: FI_MR_LOCAL).
     * Without it efa answers FI_HMEM with -FI_ENODATA ("FI_HMEM capability
     * requires device registrations"), so no endpoint opens and every GPU
     * read falls back to host memory: no GPUDirect over EFA. */
    if (want_hmem) hints->domain_attr->mr_mode |= FI_MR_HMEM;
    hints->domain_attr->threading = FI_THREAD_SAFE;
    hints->fabric_attr->prov_name = strdup(prov);
    const char *fab = ofi_fabric(prov);
    if (fab) hints->fabric_attr->name = strdup(fab);
    struct fi_info *list = NULL;
    const char *node = (src_ip && ip_provider(prov)) ? src_ip : NULL;
    int rc = fi_getinfo(OFI_API, node, NULL, node ? FI_SOURCE : 0, hints, &list);
    fi_freeinfo(hints);
    if (rc || !list) {
        set_error("fi_getinfo(provider %s%s%s%s%s, RDM, MSG+RMA): %s -- is libfabric's %s provider usable here?", prov,
                  fab ? ", fabric " : "", fab ? fab : "", node ? ", source " : "", node ? node : "", fi_strerror(-rc),
                  prov);
        return NULL;
    }
    /* the devices, in the provider's order, each once (a device can be
     * offered under several fabrics, e.g. efa and efa-direct) */
    struct fi_info *dev[MAX_DOMS];
    int ndev = 0;
    for (struct fi_info *i = list; i && ndev < MAX_DOMS; i = i->next) {
        if (fab && strcasecmp(i->fabric_attr->name, fab)) continue;   /* libfabric filters; take no other even so */
        int seen = 0;
        for (int j = 0; j < ndev; j++)
            if (!strcmp(dev[j]->domain_attr->name, i->domain_attr->name)) seen = 1;
        if (!seen) dev[ndev++] = i;
    }
    if (!ndev) {
        set_error("provider %s offers no fabric named %s (first: %s)", prov, fab, list->fabric_attr->name);
        fi_freeinfo(list);
        return NULL;
    }
    pthread_mutex_lock(&g_doms_lk);
    if (!g_rails) g_rails = rails_of(ndev);
    pthread_mutex_unlock(&g_doms_lk);
    if (rail == RAIL_NUMA) {
        const char *nn = getenv("ROCEPOOL_NUMA_NODE");
        int want = nn && *nn ? atoi(nn) : -2, hit = -1;
        for (int j = 0; j < ndev && hit < 0; j++)
            if (dev_numa(dev[j]) == want) hit = j;
        /* No device says it is on this node (EC2 instances whose PCI
         * functions all show one node, or none): the nodes in turn. All to
         * rail 0 put every server of 2 x hpc6id.32xlarge on one of its two
         * 100 Gb/s NICs (gh-51867326195: ior-hard-read 11.7 GiB/s per host,
         * that NIC's line rate). */
        rail = hit >= 0 ? hit : want > 0 ? want : 0;
    }
    rail = rail % roce_transport_rails();
    struct fi_info *info = dev[rail % ndev];
    pthread_mutex_lock(&g_doms_lk);
    for (int i = 0; i < g_ndoms; i++)
        if (!strcmp(g_doms[i]->prov, prov) && !strcmp(g_doms[i]->name, info->domain_attr->name) &&
            g_doms[i]->rail == rail && g_doms[i]->inst == inst) {
            struct ofi_dom *d = g_doms[i];
            pthread_mutex_unlock(&g_doms_lk);
            fi_freeinfo(list);
            return d;
        }
    struct ofi_dom *d = NULL;
    if (g_ndoms == MAX_DOMS) { set_error("too many fabric domains"); goto out; }
    d = calloc(1, sizeof(*d));
    if (!d) { set_error("out of memory"); goto out; }
    snprintf(d->prov, sizeof(d->prov), "%s", prov);
    snprintf(d->name, sizeof(d->name), "%s", info->domain_attr->name);
    d->rail = rail;
    d->inst = inst;
    d->virt = (info->domain_attr->mr_mode & FI_MR_VIRT_ADDR) != 0;
    d->info = fi_dupinfo(info);
    pthread_mutex_init(&d->lk, NULL);
    pthread_mutex_init(&d->av_lk, NULL);
    pthread_cond_init(&d->cv, NULL);
    if ((rc = fi_fabric(d->info->fabric_attr, &d->fabric, NULL))) { set_fi_error("fi_fabric", rc); goto fail; }
    if ((rc = fi_domain(d->fabric, d->info, &d->domain, NULL))) { set_fi_error("fi_domain", rc); goto fail; }
    struct fi_av_attr av_attr = {.type = FI_AV_TABLE};
    if ((rc = fi_av_open(d->domain, &av_attr, &d->av, NULL))) { set_fi_error("fi_av_open", rc); goto fail; }
    g_doms[g_ndoms++] = d;
    /* in every server's and client's log: which path the data takes */
    fprintf(stderr, "ofi: provider %s fabric %s domain %s rail %d\n", prov, d->info->fabric_attr->name, d->name, rail);
    goto out;
fail:
    if (d->av) fi_close(&d->av->fid);
    if (d->domain) fi_close(&d->domain->fid);
    if (d->fabric) fi_close(&d->fabric->fid);
    fi_freeinfo(d->info);
    free(d);
    d = NULL;
out:
    pthread_mutex_unlock(&g_doms_lk);
    fi_freeinfo(list);
    return d;
}
static struct ofi_dom *dom_get(const char *src_ip, int rail) { return dom_get_inst(src_ip, rail, 0); }

/* --------------------------------------------- registered memory (MRs) */
static atomic_ullong g_req_key = 1;

/* What a run on real hardware has to show about its large transfers, in the
 * servers' STATS: memory registrations made (a number that grows during a
 * phase means registering in the data path), replies by size class -- EFA
 * moves a message by the device's RDMA read only from
 * FI_EFA_INTER_MIN_READ_MESSAGE_SIZE (1 MiB by default) up; between its
 * medium size (64 KiB) and that, it sends packet by packet and the receiver
 * copies each -- and whether the provider emulates reads at all. */
static atomic_ullong g_mr_regs, g_rep_n[3], g_rep_bytes[3], g_rep_copied;  /* g_rep_copied: bytes of large replies not built in registered memory */
static atomic_int g_emulated_read = -1;  /* 0: the device reads, 1: emulated, -1: the provider does not say */
static inline void rep_count(size_t len) {
    int k = len <= SMALL_FRAME ? 0 : len < (1u << 20) ? 1 : 2;
    atomic_fetch_add_explicit(&g_rep_n[k], 1, memory_order_relaxed);
    atomic_fetch_add_explicit(&g_rep_bytes[k], len, memory_order_relaxed);
}
static int mr_reg(struct ofi_dom *d, void *addr, size_t len, struct fid_mr **mr, void **desc, uint64_t *key) {
    uint64_t access = FI_SEND | FI_RECV | FI_READ | FI_WRITE | FI_REMOTE_READ | FI_REMOTE_WRITE;
    int rc = fi_mr_reg(d->domain, addr, len, access, 0, atomic_fetch_add(&g_req_key, 1), 0, mr, NULL);
    if (rc) { set_fi_error("fi_mr_reg", rc); return -1; }
    atomic_fetch_add(&g_mr_regs, 1);
    *desc = fi_mr_desc(*mr);
    *key = fi_mr_key(*mr);
    if (*key == FI_KEY_NOTAVAIL || *key > UINT32_MAX) {
        set_error("memory key %llu does not fit 32 bits", (unsigned long long)*key);
        fi_close(&(*mr)->fid);
        return -1;
    }
    return 0;
}

#define ROCE_MEM_DOMS MAX_DOMS
struct roce_mem {
    void *addr;
    size_t len;
    pthread_mutex_t lock;
    int n;
    int dev, dmabuf_fd, cuda_device;   /* device memory (roce_mem_register_device) */
    uint64_t dmabuf_off;
    struct { struct ofi_dom *d; struct fid_mr *mr; void *desc; uint64_t key; } e[ROCE_MEM_DOMS];
};

/* device memory: FI_HMEM_CUDA, as a dma-buf when there is one */
static int mr_reg_dev(struct ofi_dom *d, const struct roce_mem *m, struct fid_mr **mr, void **desc, uint64_t *key) {
    struct iovec iov = {m->addr, m->len};
    struct fi_mr_attr attr;
    memset(&attr, 0, sizeof(attr));
    attr.mr_iov = &iov;
    attr.iov_count = 1;
    attr.access = FI_SEND | FI_RECV | FI_READ | FI_WRITE | FI_REMOTE_READ | FI_REMOTE_WRITE;
    attr.requested_key = atomic_fetch_add(&g_req_key, 1);
    attr.iface = FI_HMEM_CUDA;
    attr.device.cuda = m->cuda_device;
    uint64_t flags = 0;
#ifdef FI_MR_DMABUF
    struct fi_mr_dmabuf dmabuf = {.fd = m->dmabuf_fd, .offset = m->dmabuf_off, .len = m->len, .base_addr = m->addr};
    if (m->dmabuf_fd >= 0) { attr.dmabuf = &dmabuf; flags |= FI_MR_DMABUF; }
#endif
    int rc = fi_mr_regattr(d->domain, &attr, flags, mr);
    if (rc) { set_fi_error("fi_mr_regattr (device memory; ROCE_OFI_HMEM=1 needed)", rc); return -1; }
    *desc = fi_mr_desc(*mr);
    *key = fi_mr_key(*mr);
    if (*key == FI_KEY_NOTAVAIL || *key > UINT32_MAX) {
        set_error("memory key %llu does not fit 32 bits", (unsigned long long)*key);
        fi_close(&(*mr)->fid);
        return -1;
    }
    return 0;
}

roce_mem_t *roce_mem_register(void *addr, size_t len) {
    struct roce_mem *m = calloc(1, sizeof(*m));
    if (!m) { set_error("out of memory"); return NULL; }
    m->addr = addr;
    m->len = len;
    m->dmabuf_fd = -1;
    pthread_mutex_init(&m->lock, NULL);
    return m;
}
roce_mem_t *roce_mem_register_device(void *addr, size_t len, int dmabuf_fd, uint64_t dmabuf_offset, int cuda_device) {
    /* the endpoints were opened with FI_HMEM only under ROCE_OFI_HMEM=1 (EFA
     * with GPUs); without it no provider registers device memory */
    const char *hm = getenv("ROCE_OFI_HMEM");
    if (!hm || strcmp(hm, "1")) { set_error("device memory needs ROCE_OFI_HMEM=1 (a provider with FI_HMEM)"); return NULL; }
    struct roce_mem *m = roce_mem_register(addr, len);
    if (!m) return NULL;
    m->dev = 1;
    m->dmabuf_fd = dmabuf_fd;
    m->dmabuf_off = dmabuf_offset;
    m->cuda_device = cuda_device;
    return m;
}
int roce_mem_is_device(const roce_mem_t *m) { return m && m->dev; }
void roce_mem_release(roce_mem_t *m) {
    if (!m) return;
    for (int i = 0; i < m->n; i++) fi_close(&m->e[i].mr->fid);
    pthread_mutex_destroy(&m->lock);
    free(m);
}
static int mem_keys(struct roce_mem *m, struct ofi_dom *d, void **desc, uint32_t *key) {
    int rc = -1;
    pthread_mutex_lock(&m->lock);
    for (int i = 0; i < m->n; i++)
        if (m->e[i].d == d) { *desc = m->e[i].desc; *key = (uint32_t)m->e[i].key; rc = 0; break; }
    if (rc && m->n < ROCE_MEM_DOMS) {
        uint64_t k;
        if (!(m->dev ? mr_reg_dev(d, m, &m->e[m->n].mr, &m->e[m->n].desc, &k)
                     : mr_reg(d, m->addr, m->len, &m->e[m->n].mr, &m->e[m->n].desc, &k))) {
            m->e[m->n].d = d;
            m->e[m->n].key = k;
            *desc = m->e[m->n].desc;
            *key = (uint32_t)k;
            m->n++;
            rc = 0;
        }
    }
    pthread_mutex_unlock(&m->lock);
    return rc;
}

/* ------------------------------------------------- registered buffer pools
 * Per (domain, frame, role): buffers of `frame` bytes registered in chunks,
 * borrowed for one request. Server pools capped (2 per worker + 8). */
static roce_chunk_alloc_fn g_chunk_alloc;
static roce_chunk_free_fn g_chunk_free;
static roce_chunk_notify_fn g_chunk_notify;
static void *g_chunk_user;
void roce_set_chunk_hooks(roce_chunk_alloc_fn alloc, roce_chunk_free_fn free_fn, roce_chunk_notify_fn notify, void *user) {
    g_chunk_alloc = alloc;
    g_chunk_free = free_fn;
    g_chunk_notify = notify;
    g_chunk_user = user;
}

struct rbuf { uint8_t *addr; uint8_t *mr_base; void *desc; uint32_t key; uint32_t idx; struct rbuf *next; };
struct pchunk { uint8_t *base; size_t len; struct fid_mr *mr; void *desc; uint32_t first; };
#define POOL_CLIENT 0
#define POOL_SERVER 1
struct bufpool {
    struct bufpool *next;
    struct ofi_dom *d;
    size_t frame;
    int role;
    pthread_mutex_t lock;
    pthread_cond_t cond;
    struct rbuf **all;
    uint32_t n, max, nfree;
    struct rbuf *free_list;
    uint64_t registered_bytes;
    struct pchunk *chunks;
    uint32_t nchunks;
    int capped;   /* the NIC refused more registered memory: the pool stays at n */
};
static _Atomic unsigned long long g_pool_refusals;   /* registrations refused, all pools */

/* the NIC refused this pool's next registration (EFA: REG_MR -ENOMEM when
 * a host's registered memory runs out -- 2+4 on i3en.12xlarge with 6
 * servers a host, gh-46337858054): the pool keeps what it has. Retrying
 * every 50 ms (pool_get's wait) only filled the kernel log, and the threads
 * waiting for a buffer the pool's sizing had promised them waited 30 s */
static void pool_cap(struct bufpool *p, const char *why) {  /* caller holds p->lock */
    atomic_fetch_add(&g_pool_refusals, 1);
    if (p->capped || !p->n) return;
    p->capped = 1;
    p->max = p->n;
    fprintf(stderr, "ofi_transport: %s at %u buffers (%llu MiB registered): this pool stays at that size\n", why, p->n,
            (unsigned long long)(p->registered_bytes >> 20));
}
static int pool_low(struct bufpool *p) {
    return p && p->capped && __atomic_load_n(&p->nfree, __ATOMIC_RELAXED) < 2;
}
static struct bufpool *g_pools;
static pthread_mutex_t g_pools_lk = PTHREAD_MUTEX_INITIALIZER;

static struct bufpool *pool_for(struct ofi_dom *d, size_t frame, int role, uint32_t max_dflt) {
    pthread_mutex_lock(&g_pools_lk);
    struct bufpool *p;
    for (p = g_pools; p; p = p->next)
        if (p->d == d && p->frame == frame && p->role == role) break;
    if (!p && (p = calloc(1, sizeof(*p)))) {
        p->d = d;
        p->frame = frame;
        p->role = role;
        p->max = env_u32("ROCE_BUFPOOL_MAX", max_dflt);
        p->all = calloc(p->max, sizeof(*p->all));
        if (!p->all) { free(p); p = NULL; }
        else {
            pthread_mutex_init(&p->lock, NULL);
            pthread_cond_init(&p->cond, NULL);
            p->next = g_pools;
            g_pools = p;
        }
    }
    pthread_mutex_unlock(&g_pools_lk);
    if (!p) set_error("out of memory");
    return p;
}

static int pool_grow(struct bufpool *p) {  /* caller holds p->lock */
    uint32_t k = p->max - p->n;
    if (k > 4) k = 4;
    if (!k) return -1;
    /* ROCE_TEST_POOL_REG_LIMIT=N: a server pool's registrations fail past N
     * frames -- the NIC refusing memory (EFA: REG_MR -ENOMEM, 2+4 on
     * i3en.12xlarge, gh-46337858054), for tests */
    static long reg_limit = -2;
    if (reg_limit == -2) { const char *e = getenv("ROCE_TEST_POOL_REG_LIMIT"); reg_limit = e && *e ? atol(e) : -1; }
    if (reg_limit >= 0 && p->role == POOL_SERVER && p->n + k > (uint32_t)reg_limit) {
        set_error("fi_mr_reg: Cannot allocate memory (ROCE_TEST_POOL_REG_LIMIT)");
        pool_cap(p, "the NIC refused more memory (ROCE_TEST_POOL_REG_LIMIT)");
        return -1;
    }
    size_t len = p->frame * k;
    void *base = NULL;
    if (p->role == POOL_SERVER && g_chunk_alloc) base = g_chunk_alloc(len, g_chunk_user);
    struct pchunk c = {0};
    uint64_t key;
    if (base && mr_reg(p->d, base, len, &c.mr, &c.desc, &key)) {
        fprintf(stderr, "ofi_transport: the provider refused the supplied (P2P) chunk memory: using host memory\n");
        g_chunk_free(base, len, g_chunk_user);
        base = NULL;
    }
    if (!base) {
        base = mmap(NULL, len, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (base == MAP_FAILED) { set_error("mmap %zu: %s", len, strerror(errno)); return -1; }
        if (mr_reg(p->d, base, len, &c.mr, &c.desc, &key)) {
            munmap(base, len);
            pool_cap(p, "the NIC refused more registered memory");
            return -1;
        }
    }
    if (p->role == POOL_SERVER && g_chunk_notify) g_chunk_notify(base, len, g_chunk_user);
    c.base = base;
    c.len = len;
    c.first = p->n;
    struct pchunk *nc = realloc(p->chunks, (p->nchunks + 1) * sizeof(*nc));
    if (!nc) { fi_close(&c.mr->fid); munmap(base, len); return -1; }
    p->chunks = nc;
    p->chunks[p->nchunks++] = c;
    for (uint32_t i = 0; i < k; i++) {
        struct rbuf *b = calloc(1, sizeof(*b));
        if (!b) break;
        b->addr = (uint8_t *)base + (size_t)i * p->frame;
        b->mr_base = base;
        b->desc = c.desc;
        b->key = (uint32_t)key;
        b->idx = p->n;
        p->all[p->n++] = b;
        b->next = p->free_list;
        p->free_list = b;
        p->nfree++;
    }
    p->registered_bytes += len;
    return 0;
}

static struct rbuf *pool_get(struct bufpool *p, int timeout_ms) {
    pthread_mutex_lock(&p->lock);
    long deadline = now_ms() + timeout_ms;
    while (!p->free_list) {
        if (p->n < p->max) { if (pool_grow(p) == 0) continue; }
        if (p->n == 0) { pthread_mutex_unlock(&p->lock); return NULL; }
        long left = deadline - now_ms();
        if (left <= 0) { pthread_mutex_unlock(&p->lock); set_error("buffer pool exhausted"); return NULL; }
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        long ms = left > 50 ? 50 : left;
        ts.tv_nsec += ms * 1000000L;
        ts.tv_sec += ts.tv_nsec / 1000000000L;
        ts.tv_nsec %= 1000000000L;
        pthread_cond_timedwait(&p->cond, &p->lock, &ts);
    }
    struct rbuf *b = p->free_list;
    p->free_list = b->next;
    p->nfree--;
    pthread_mutex_unlock(&p->lock);
    return b;
}
/* n buffers at once: callers that need two must never hold one while
 * waiting for the other (at the cap, concurrent callers would each hold one
 * and wait forever) */
static int pool_get_n(struct bufpool *p, int n, struct rbuf **out, int timeout_ms) {
    if (n == 1) return (out[0] = pool_get(p, timeout_ms)) ? 0 : -1;
    pthread_mutex_lock(&p->lock);
    long deadline = now_ms() + timeout_ms;
    while (p->nfree < (uint32_t)n) {
        if (p->n < p->max) { if (pool_grow(p) == 0) continue; }
        if (p->max < (uint32_t)n) { pthread_mutex_unlock(&p->lock); set_error("buffer pool cap below %d", n); return -1; }
        long left = deadline - now_ms();
        if (left <= 0) { pthread_mutex_unlock(&p->lock); set_error("buffer pool exhausted"); return -1; }
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        long ms = left > 50 ? 50 : left;
        ts.tv_nsec += ms * 1000000L;
        ts.tv_sec += ts.tv_nsec / 1000000000L;
        ts.tv_nsec %= 1000000000L;
        pthread_cond_timedwait(&p->cond, &p->lock, &ts);
    }
    for (int i = 0; i < n; i++) {
        out[i] = p->free_list;
        p->free_list = out[i]->next;
        p->nfree--;
    }
    pthread_mutex_unlock(&p->lock);
    return 0;
}
static void pool_put(struct bufpool *p, struct rbuf *b) {
    if (!b) return;
    pthread_mutex_lock(&p->lock);
    b->next = p->free_list;
    p->free_list = b;
    p->nfree++;
    pthread_cond_broadcast(&p->cond);
    pthread_mutex_unlock(&p->lock);
}
/* the buffer of p that contains addr (interior pointers too) */
static struct rbuf *pool_find(struct bufpool *p, const void *addr) {
    struct rbuf *hit = NULL;
    const uint8_t *a = addr;
    pthread_mutex_lock(&p->lock);
    for (uint32_t c = 0; c < p->nchunks; c++) {
        struct pchunk *ch = &p->chunks[c];
        if (a >= ch->base && a < ch->base + ch->len) {
            uint32_t k = ch->first + (uint32_t)((size_t)(a - ch->base) / p->frame);
            if (k < p->n) hit = p->all[k];
            break;
        }
    }
    pthread_mutex_unlock(&p->lock);
    return hit;
}

void roce_bufpool_stats(uint64_t *registered_bytes, uint32_t *buffers, uint32_t *in_use) {
    uint64_t rb = 0;
    uint32_t n = 0, used = 0;
    pthread_mutex_lock(&g_pools_lk);
    for (struct bufpool *p = g_pools; p; p = p->next) {
        pthread_mutex_lock(&p->lock);
        rb += p->registered_bytes;
        n += p->n;
        used += p->n - p->nfree;
        pthread_mutex_unlock(&p->lock);
    }
    pthread_mutex_unlock(&g_pools_lk);
    if (registered_bytes) *registered_bytes = rb;
    if (buffers) *buffers = n;
    if (in_use) *in_use = used;
}

static __thread struct bufpool *tl_reply_pool;
struct worker;
static __thread int tl_hdl_defer;            /* a handler thread that may leave its reply to be held */
static __thread struct worker *tl_defer_ok;  /* this thread's worker: it can hold replies */
static struct rbuf *worker_pool_get(struct worker *w, struct bufpool *p, int timeout_ms);
void *roce_reply_alloc(size_t len) {
    struct bufpool *p = tl_reply_pool;
    if (p && len > small_rep() - REP_HDR && len + HEADROOM <= p->frame) {
        struct rbuf *b = worker_pool_get(tl_defer_ok, p, 30000);
        if (b) return b->addr + HEADROOM;
    }
    return malloc(len ? len : 1);
}
/* The same, with the byte at `off` on a page boundary where the buffer is a
 * pooled one: a tier read with O_DIRECT then lands in the reply itself and
 * not in an aligned buffer it is copied from (14% of a host's samples in
 * ior-easy-read, perf 2026-12-28). The reply's header goes in front of the
 * pointer wherever that is in the buffer (send_reply). */
void *roce_reply_alloc_at(size_t len, size_t off) {
    struct bufpool *p = tl_reply_pool;
    static int on = -1;  /* ROCE_REPLY_ALIGN=0: as roce_reply_alloc, to measure what the alignment is worth */
    if (on < 0) { const char *e = getenv("ROCE_REPLY_ALIGN"); on = !(e && !strcmp(e, "0")); }
    if (on && p && len > small_rep() - REP_HDR && len + HEADROOM + 4096 <= p->frame) {
        struct rbuf *b = worker_pool_get(tl_defer_ok, p, 30000);
        if (b) return b->addr + HEADROOM + ((0 - ((uintptr_t)b->addr + HEADROOM + off)) & 4095);
    }
    return roce_reply_alloc(len);
}
static struct rbuf *pool_find_any(const void *ptr, struct bufpool **pp) {
    pthread_mutex_lock(&g_pools_lk);
    struct bufpool *p = g_pools;
    pthread_mutex_unlock(&g_pools_lk);
    for (; p; p = p->next) {
        struct rbuf *b = pool_find(p, ptr);
        if (b) { *pp = p; return b; }
    }
    return NULL;
}
void roce_reply_free(void *ptr) {
    if (!ptr) return;
    struct bufpool *p;
    struct rbuf *b = pool_find_any(ptr, &p);
    if (b) pool_put(p, b);
    else free(ptr);
}

/* the address a peer uses for va in a region registered at base */
static uint64_t raddr_of(const struct ofi_dom *d, const void *base, const void *va) {
    return d->virt ? (uint64_t)(uintptr_t)va : (uint64_t)((const uint8_t *)va - (const uint8_t *)base);
}

/* ------------------------------------------------------------ endpoints */
struct op {
    struct fi_context2 ctx;    /* first: the context pointer is the op */
    int kind;                  /* 1 tx, 2 rx (client reply), 3 rma, 4 server request slot */
    volatile int done;
    int err;
    size_t len;
    uint64_t seq;              /* server request slots: arrival order */
    uint64_t t_ns;             /* server request slots: when it arrived */
    struct ofi_ep *lane;       /* a client lane's: whom to wake */
};
#define OP_TX 1
#define OP_RX 2
#define OP_RMA 3
#define OP_SLOT 4
#define OP_RXL 5               /* a reply on an endpoint with lanes: whose is in its tag */

/* ---- lanes ----
 * A client endpoint is a queue pair, of which EFA has a few hundred per
 * device for all of a host's ranks: two per rank. With one request at a time
 * on each, a rank had two requests in flight whatever its readahead and
 * write-behind asked for; the rest waited for an endpoint -- 12.6 of the
 * 25.4 ms a 1 MiB write took on 2 x hpc6id (gh-51867326195). With lanes
 * (ROCE_OFI_CLIENT_LANES > 1) an endpoint carries that many requests. A lane
 * is what the endpoint was to its one request: a request buffer, an order of
 * its own at the server (tag's top byte, busy_key). Receives are the
 * endpoint's: any reply may land in any of them, its tag says whose it is.
 * One waiting thread reads the completion queue, the others sleep on their
 * lane's futex: without a wait object (EFA) each of them polled on its own. */
#define MAX_LANES 16
struct rxp { struct op op; struct ofi_ep *base; struct rbuf *rb; struct bufpool *pool; int used; };

struct ofi_ep {
    int counted;                  /* in g_live_eps */
    struct ofi_dom *d;
    struct fid_ep *ep;
    struct fid_cq *cq;
    struct fid *wait_fid;      /* the CQ if it has an fd */
    int waitfd;
    int hot;                   /* test: a wait object that returns at once */
    int sread;                 /* the CQ supports fi_cq_sread */
    int intr;                  /* ... and is how to wait on it (efa) */
    uint8_t name[256];
    size_t namelen;
    uint64_t gen;              /* client pool endpoints: identity, bumped on replace */
    int index;                 /* client pool slot, -1 private */
    struct ofi_ep *next;
    uint64_t next_tag;
    /* small registered buffer: client requests / server replies */
    uint8_t *small;
    struct fid_mr *small_mr;
    void *small_desc;
    /* server: posted request buffers */
    uint8_t *slab;
    struct fid_mr *slab_mr;
    void *slab_desc;
    struct op *slots;
    int nslots;
    uint64_t arrivals;
    /* a lane */
    struct ofi_ep *base;       /* the endpoint it is on; NULL: no lane */
    int ix, taken;
    uint64_t want;             /* the tag whose reply it waits for */
    struct rxp *got;
    size_t got_len;
    int got_done;
    struct op ltx;
    struct rbuf *held;         /* a failed request's payload, until the endpoint is closed */
    uint32_t wake;             /* futex */
    int asleep;
    /* an endpoint with lanes */
    struct ofi_ep *lanes[MAX_LANES];
    int nout, nrx;             /* lanes taken, those with a reply to come (d->lk) */
    struct bufpool *rxpool;    /* whose buffers are posted */
    int retire;                /* no new requests; closed when the last is out (d->lk) */
    int broken, leader, stale;
    pthread_mutex_t rx_lk;
    struct rxp rx[3 * MAX_LANES];
};
static void pool_put(struct bufpool *p, struct rbuf *b);
static void lane_signal(struct ofi_ep *l);
static void lane_rx(struct rxp *r, size_t len, int err);

/* ROCE_OFI_TEST_EP_LIMIT=n: this process gets at most n endpoints, the next
 * fails as an EFA device out of queue pairs does (CREATE_QP -ENOMEM; 2 x
 * hpc6id.32xlarge, gh-50476519402) -- how running out is rehearsed on
 * libfabric's tcp provider (tests/test_ofi_qp_budget.py) */
static atomic_int g_live_eps;
static int test_ep_limit(void) {
    static int v = -1;
    if (v < 0) v = (int)env_u32("ROCE_OFI_TEST_EP_LIMIT", 0);
    return v;
}
static void ep_destroy(struct ofi_ep *e) {
    if (!e) return;
    if (e->base) e = e->base;
    if (e->counted) atomic_fetch_sub(&g_live_eps, 1);
    if (e->ep) { int r = fi_close(&e->ep->fid); if (r && getenv("ROCE_OFI_DEBUG")) fprintf(stderr, "fi_close(ep) %d\n", r); }
    if (e->cq) { int r = fi_close(&e->cq->fid); if (r && getenv("ROCE_OFI_DEBUG")) fprintf(stderr, "fi_close(cq) %d\n", r); }
    for (int i = 0; i < MAX_LANES; i++) {
        struct ofi_ep *l = e->lanes[i];
        struct bufpool *bp;
        if (!l) continue;
        if (l->small_mr) fi_close(&l->small_mr->fid);
        if (l->held && pool_find_any(l->held->addr, &bp)) pool_put(bp, l->held);
        free(l->small);
        free(l);
    }
    if (e->rxpool)
        for (int i = 0; i < 3 * MAX_LANES; i++)
            if (e->rx[i].used && e->rx[i].rb) pool_put(e->rx[i].pool, e->rx[i].rb);  /* posted, never filled */
    if (e->small_mr) fi_close(&e->small_mr->fid);
    if (e->slab_mr) fi_close(&e->slab_mr->fid);
    free(e->small);
    if (e->slab) munmap(e->slab, (size_t)e->nslots * SMALL_FRAME);
    free(e->slots);
    free(e);
}

static struct ofi_ep *ep_create(struct ofi_dom *d, struct fid_av *av) {
    struct ofi_ep *e = calloc(1, sizeof(*e));
    if (!e) { set_error("out of memory"); return NULL; }
    e->d = d;
    e->index = -1;
    e->waitfd = -1;
    int rc;
    if (test_ep_limit() > 0 && atomic_load(&g_live_eps) >= test_ep_limit()) {
        set_error("fi_enable: Cannot allocate memory (-12)");
        free(e);
        return NULL;
    }
    /* a CQ we can sleep on: an fd (polled with the bootstrap socket), else
     * fi_cq_sread, else plain polling */
    static const enum fi_wait_obj objs[] = {FI_WAIT_FD, FI_WAIT_UNSPEC, FI_WAIT_NONE};
    /* ROCE_OFI_CQ_WAIT=none: no wait object, as on EFA ("wait objects are
     * not currently supported", fi_efa(7)) -- reproduces EFA's waiting on
     * the tcp provider. "hot": one whose fi_cq_sread returns at once with
     * nothing, as on hpc6id (see ep_wait). "sread": fi_cq_sread as it is
     * used on EFA */
    const char *cw = getenv("ROCE_OFI_CQ_WAIT");
    int hot = cw && !strcmp(cw, "hot");
    /* The efa fabric (libfabric 2.6.0, efa_rdm_cq.c) takes the device's event
     * off the channel and arms the next one in fi_cq_sread only; fi_trywait
     * does neither. With poll() on the descriptor the first event stayed
     * there for good and every later wait returned at once with nothing:
     * what hpc6id was seen to do (gh-51867326195), with whole cores spent on
     * waiting. */
    int by_sread = (cw && !strcmp(cw, "sread")) ||
                   (d->info->fabric_attr->prov_name && strstr(d->info->fabric_attr->prov_name, "efa") && !(cw && !strcmp(cw, "fd")));
    for (int i = cw && (hot || !strcmp(cw, "none")) ? 2 : 0; i < 3; i++) {
        struct fi_cq_attr ca = {.size = 1024, .format = FI_CQ_FORMAT_DATA, .wait_obj = objs[i]};
        if (fi_cq_open(d->domain, &ca, &e->cq, e) == 0) {
            if (objs[i] == FI_WAIT_FD && fi_control(&e->cq->fid, FI_GETWAIT, &e->waitfd) == 0) e->wait_fid = &e->cq->fid;
            else e->waitfd = -1;
            e->sread = objs[i] != FI_WAIT_NONE || hot;
            e->hot = hot;
            if (by_sread && e->sread && !hot) {
                e->wait_fid = NULL;
                e->waitfd = -1;
                e->intr = 1;
            }
            break;
        }
    }
    if (!e->cq) { set_error("fi_cq_open failed"); goto fail; }
    if ((rc = fi_endpoint(d->domain, d->info, &e->ep, NULL))) { set_fi_error("fi_endpoint", rc); goto fail; }
    if ((rc = fi_ep_bind(e->ep, &e->cq->fid, FI_TRANSMIT | FI_RECV))) { set_fi_error("fi_ep_bind(cq)", rc); goto fail; }
    if ((rc = fi_ep_bind(e->ep, &av->fid, 0))) { set_fi_error("fi_ep_bind(av)", rc); goto fail; }
    if ((rc = fi_enable(e->ep))) { set_fi_error("fi_enable", rc); goto fail; }
#ifdef FI_OPT_EFA_EMULATED_READ
    if (atomic_load(&g_emulated_read) < 0) {
        bool emu = false;
        size_t el = sizeof(emu);
        if (fi_getopt(&e->ep->fid, FI_OPT_ENDPOINT, FI_OPT_EFA_EMULATED_READ, &emu, &el) == 0) atomic_store(&g_emulated_read, emu ? 1 : 0);
    }
#endif
    e->counted = 1;
    atomic_fetch_add(&g_live_eps, 1);
    e->namelen = sizeof(e->name);
    if ((rc = fi_getname(&e->ep->fid, e->name, &e->namelen))) { set_fi_error("fi_getname", rc); goto fail; }
    e->small = aligned_alloc(4096, SMALL_FRAME);
    uint64_t key;
    if (!e->small || mr_reg(d, e->small, SMALL_FRAME, &e->small_mr, &e->small_desc, &key)) goto fail;
    return e;
fail:
    ep_destroy(e);
    return NULL;
}

/* how long this thread's recent waits lasted past the spin (EWMA, us):
 * decides whether it yields or sleeps (ep_wait) */
static __thread long tl_wait_ewma_us;
/* a server endpoint's worker: the waits that yield (a client's waits
 * spin, then sleep: its program's threads need the cores) */
static __thread int tl_server_thread;
static void wait_note(long us) { tl_wait_ewma_us = (7 * tl_wait_ewma_us + us) / 8; }

/* after the busy-poll, how long a thread with no CQ wait object (EFA)
 * yields its core between polls before it sleeps (ROCE_POLL_YIELD_US) */
static long yield_us(void) {
    static long v = -1;
    if (v < 0) { const char *s = getenv("ROCE_POLL_YIELD_US"); v = s && *s ? atol(s) : 2000; if (v < 0) v = 0; }
    return v;
}

/* A wait for a request that moves bulk data -- a write whose payload the
 * server pulls, a read whose reply is long -- busy-polls this long
 * (ROCE_POLL_BULK_SPIN_US) instead of ROCE_POLL_SPIN_US. Without RDMA read
 * in hardware (EFA on i3en and older), libfabric moves that data by
 * messages that progress only while this side polls: a client asleep in
 * 55 us steps stretched a 1 MiB PUT to 2-5 ms on the OST (run 40195061844:
 * handler 0.35 ms, transport busy 2.3-4.6 ms), and the calibration, which
 * measures 64-byte gets, had lowered the spin from 100 to 50 us between
 * runs A and C (ior-easy-write 5.63 -> 4.86 GiB/s). */
static long bulk_spin_us(void) {
    static long v = -1;
    /* off by default: in IOR (32 ranks a host, run 40309495341) a 2 ms
     * bulk spin kept the waiting threads on the CPUs -- host 80% busy,
     * ior-hard-write 2.18 -> 1.66 and ior-easy-write 5.60 -> 5.03 GiB/s
     * against the previous quick run -- though 4 threads of 1 MiB puts on
     * one host gained 17%. Without RDMA read in hardware the payload pull
     * is bounded by the clients' progress either way (EFA families with it:
     * tools/roce_preflight.py EFA_RDMA_READ_FAMILIES, e.g. i4i, i7ie). */
    if (v < 0) { const char *s = getenv("ROCE_POLL_BULK_SPIN_US"); v = s && *s ? atol(s) : 0; if (v < 0) v = 0; }
    return v;
}
static __thread int tl_bulk_wait;       /* the thread is waiting on a bulk transfer */
static __thread int tl_last_reply_large;  /* its previous reply was longer than a small frame */

/* A sched_yield that took longer than this gave the core to somebody who
 * needed it (ROCE_POLL_YIELD_LOST_US) */
static long yield_lost_us(void) {
    static long v = -1;
    if (v < 0) { const char *s = getenv("ROCE_POLL_YIELD_LOST_US"); v = s && *s ? atol(s) : 100; if (v < 1) v = 1; }
    return v;
}

static int spin_us(void) {
    static int v = -1;
    if (v < 0) { const char *s = getenv("ROCE_POLL_SPIN_US"); v = s && *s ? atoi(s) : 20; if (v < 0) v = 0; }
    return v;
}

static void dispatch(struct ofi_ep *e, const struct fi_cq_data_entry *ent) {
    struct op *o = ent->op_context;
    if (!o) return;
    if (o->kind == OP_RXL) { lane_rx((struct rxp *)o, ent->len, 0); return; }
    struct ofi_ep *lane = o->lane;  /* the op may be gone once it is done */
    o->len = ent->len;
    o->err = 0;
    if (o->kind == OP_SLOT) { o->seq = __atomic_add_fetch(&e->arrivals, 1, __ATOMIC_RELAXED); o->t_ns = now_ns(); }
    __atomic_store_n(&o->done, 1, __ATOMIC_RELEASE);  /* several threads may drain one CQ */
    if (lane) lane_signal(lane);
}

/* Read and dispatch completions. Returns the number handled, or -1 on a
 * CQ failure. */
static int ep_drain(struct ofi_ep *e) {
    struct fi_cq_data_entry ent[16];
    int handled = 0;
    for (;;) {
        ssize_t n = fi_cq_read(e->cq, ent, 16);
        if (n == -FI_EAGAIN) return handled;
        if (n == -FI_EAVAIL) {
            struct fi_cq_err_entry err = {0};
            if (fi_cq_readerr(e->cq, &err, 0) > 0 && err.op_context) {
                struct op *o = err.op_context;
                if (o->kind == OP_RXL) { lane_rx((struct rxp *)o, 0, err.err ? err.err : FI_EIO); handled++; continue; }
                struct ofi_ep *lane = o->lane;
                int oerr = err.err ? err.err : FI_EIO;
                o->err = oerr;
                o->len = err.len;
                if (o->kind == OP_SLOT) { o->seq = __atomic_add_fetch(&e->arrivals, 1, __ATOMIC_RELAXED); o->t_ns = now_ns(); }
                __atomic_store_n(&o->done, 1, __ATOMIC_RELEASE);
                if (lane) lane_signal(lane);
                /* a receive we cancelled ourselves: keep the error that made us cancel it */
                if (oerr != FI_ECANCELED)
                    set_error("completion error: %s (prov %d%s%s)", fi_strerror(oerr), err.prov_errno,
                              err.err_data_size ? ": " : "",
                              err.err_data_size ? fi_cq_strerror(e->cq, err.prov_errno, err.err_data, NULL, 0) : "");
                handled++;
            }
            continue;
        }
        if (n < 0) { set_fi_error("fi_cq_read", n); return -1; }
        for (ssize_t i = 0; i < n; i++) { dispatch(e, &ent[i]); handled++; }
    }
}

/* Wait up to ms for completions on e (progressing it), watching `sock`
 * for EOF (the peer gone). 1 = something completed, 0 = timeout, -1 =
 * failure, -2 = the peer's socket closed. */
/* why sock_dead() said so, for the error message */
static __thread char tl_dead_why[96];
static int sock_dead(int sock) {
    if (sock < 0) return 0;
    struct pollfd p = {.fd = sock, .events = POLLIN};
    if (poll(&p, 1, 0) <= 0) return 0;
    int soerr = 0;
    socklen_t sl = sizeof(soerr);
    if (p.revents & (POLLHUP | POLLERR | POLLNVAL)) {
        getsockopt(sock, SOL_SOCKET, SO_ERROR, &soerr, &sl);
        snprintf(tl_dead_why, sizeof(tl_dead_why), "socket %s%s%s%s%s", p.revents & POLLHUP ? "hangup" : "",
                 p.revents & POLLERR ? " error" : "", p.revents & POLLNVAL ? " invalid" : "",
                 soerr ? ": " : "", soerr ? strerror(soerr) : "");
        return 1;
    }
    char c;
    ssize_t r = recv(sock, &c, 1, MSG_PEEK | MSG_DONTWAIT);
    if (r == 0) { snprintf(tl_dead_why, sizeof(tl_dead_why), "EOF from the server"); return 1; }
    if (r < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
        snprintf(tl_dead_why, sizeof(tl_dead_why), "recv: %s", strerror(errno));
        return 1;
    }
    return 0;
}
/* How long to sleep between two looks at a queue nothing wakes us for, after
 * t us of waiting: an eighth of that (what a sleep may add to the wait),
 * 50 us at least. A look costs ~5-10 us of a core whatever the wait: 50 us
 * sleeps through waits of milliseconds kept 7 of a hpc6id's 64 cores in MDTs
 * with nothing to do, and here (2 cores, 0.28 GiB/s) half of both. */
static long nap_max_us(void) {
    static long v = -1;
    if (v < 0) { const char *s = getenv("ROCE_POLL_NAP_MAX_US"); v = s && *s ? atol(s) : 200; if (v < 50) v = 50; }
    return v;
}
static struct timespec nap_ts(long waited_us) {
    long us = waited_us / 8, top = nap_max_us();
    us = us < 50 ? 50 : us > top ? top : us;
    return (struct timespec){0, us * 1000};
}
static int ep_wait(struct ofi_ep *e, int ms, int sock) {
    static __thread int slack_set, idle;  /* idle: this server thread's last wait ended with nothing */
    if (!slack_set && !e->wait_fid && !e->sread) {
        /* the sleep below is 50 us; the default 50 us timer slack made it ~100 */
        prctl(PR_SET_TIMERSLACK, 1000UL, 0, 0, 0);
        slack_set = 1;
    }
    int h = ep_drain(e);
    if (h) return h > 0 ? 1 : -1;
    long sp = spin_us();
    if (tl_bulk_wait && bulk_spin_us() > sp) sp = bulk_spin_us();
    long until = now_us() + sp;
    uint64_t cl_s0 = tl_server_thread ? 0 : now_ns();
    if (idle) until = 0;
    while (now_us() < until) {
        h = ep_drain(e);
        if (h) { if (cl_s0) cl_add(CL_SPIN_NS, now_ns() - cl_s0); return h > 0 ? 1 : -1; }
    }
    if (cl_s0) cl_add(CL_SPIN_NS, now_ns() - cl_s0);
    /* Yield only when this thread's waits have been short: a server
     * thread between metadata requests, a client waiting for a lookup.
     * A thread whose waits are long (bulk I/O: milliseconds) sleeps --
     * yielding there kept every waiting thread on a CPU: on 2 x i3en the
     * hosts went from 16% to 83% busy in ior-hard-write and every IOR
     * phase lost 12-23% (here, 2 cores: ior-hard write 192 -> 62 MiB/s). */
    long t_wait = now_us();
    long win = 0;
    if (!e->wait_fid && !e->sread && tl_server_thread && tl_wait_ewma_us < yield_us() / 4) {
        win = 4 * tl_wait_ewma_us + 20;
        if (win > yield_us()) win = yield_us();
    }
    long yield_until = win ? t_wait + win : 0;
    long end = now_ms() + ms;
    /* A wait object that does not wait: on hpc6id.32xlarge the CQ opens
     * with one and every wait on it returns at once with nothing. This
     * loop then never slept -- 8000-9600 rounds per 1 MiB request, each
     * with a poll() of the socket: 40 of a host's 64 cores in clients
     * waiting for bulk transfers, 3 in the OSTs those were waiting for
     * (gh-51867326195). After a few such returns this wait sleeps by
     * itself: at once for bulk (milliseconds), after yield_us() for a small
     * request (tens of microseconds: a sleep would double them). */
    int empty = 0;
    long dead_at = 0;
    /* A wake-up through the device's interrupt costs a small request more
     * than looking again does. While this thread's core is free it looks,
     * and gives the core away in between (up to yield_us()); once somebody
     * else ran meanwhile, looking would take the core from the very server
     * it waits for: 16 clients on 2 cores created 3.0 thousand files a
     * second that way, 2 clients 5.5. Then it sleeps, for a while. */
    static __thread long busy_until;
    for (;;) {
        long t_loop = now_us();
        int looked = 0;
        if (t_loop >= dead_at) {   /* two system calls: not every round */
            if (sock_dead(sock)) return -2;
            dead_at = t_loop + 100;
        }
        long left = end - now_ms();
        if (left <= 0) { idle = tl_server_thread && ms >= 50; return 0; }
        int chunk = left > 20 ? 20 : (int)left;
        uint64_t cl_b0 = tl_server_thread ? 0 : now_ns();
        if (empty >= 8 && (tl_bulk_wait || idle || t_loop - t_wait > yield_us())) {
            struct timespec ts = nap_ts(idle ? nap_max_us() * 8 : t_loop - t_wait);
            if (!slack_set) { prctl(PR_SET_TIMERSLACK, 1000UL, 0, 0, 0); slack_set = 1; }
            nanosleep(&ts, NULL);
        } else if (empty >= 8) {
            sched_yield();
        } else if (e->intr && !tl_bulk_wait && !idle && t_loop - t_wait < yield_us() && t_loop >= busy_until) {
            sched_yield();
            looked = 1;
            long t = now_us();
            /* another's time slice, not a virtual machine's jitter: 10 us
             * here sent waiters to sleep on a 12-thread PC with idle cores,
             * and creates went from 15.3 to 14.0 thousand/s (12 ranks), 11.9
             * to 7.7 (4) */
            if (t - t_loop > yield_lost_us()) busy_until = t + 5000;
        } else if (e->wait_fid) {
            struct fid *f = e->wait_fid;
            if (fi_trywait(e->d->fabric, &f, 1) == FI_SUCCESS) {
                struct pollfd p[2] = {{.fd = e->waitfd, .events = POLLIN}, {.fd = sock, .events = POLLIN}};
                poll(p, sock >= 0 ? 2 : 1, chunk);
            }
        } else if (e->sread) {
            struct fi_cq_data_entry ent;
            ssize_t n = e->hot ? -FI_EAGAIN : fi_cq_sread(e->cq, &ent, 1, NULL, chunk);
            if (n == 1) { if (cl_b0) cl_add(CL_LOOPS, 1); dispatch(e, &ent); return 1; }
        } else if (now_us() < yield_until) {
            /* No wait object (EFA): a nanosleep(50 us) is ~100 us on Linux
             * and nothing progresses meanwhile (manual progress), so every
             * request that reached an idle thread, and every reply a client
             * waited for longer than the spin, paid it (calibration on
             * i3en: p50 127 us without the spin, 35 us with). For a while
             * after the spin, give the core away instead of sleeping:
             * sched_yield returns at once when nobody else wants it. */
            sched_yield();
        } else {
            struct timespec ts = nap_ts(idle ? nap_max_us() * 8 : t_loop - t_wait);
            nanosleep(&ts, NULL);
        }
        if ((e->wait_fid || e->sread) && !looked && empty < 8) empty = now_us() - t_loop < 20 ? empty + 1 : 0;
        if (cl_b0) {
            uint64_t d = now_ns() - cl_b0;
            cl_add(CL_LOOPS, 1);
            if (d > 2000) { cl_add(CL_SLEEPS, 1); cl_add(CL_SLEEP_NS, d); }
        }
        h = ep_drain(e);
        if (h) {
            idle = 0;
            if (h > 0) wait_note(now_us() - t_wait);
            return h > 0 ? 1 : -1;
        }
    }
}

static void futex_wake(uint32_t *a) { syscall(SYS_futex, a, FUTEX_WAKE_PRIVATE, 1, NULL, NULL, 0); }
static void lane_signal(struct ofi_ep *l) {
    __atomic_add_fetch(&l->wake, 1, __ATOMIC_SEQ_CST);
    if (__atomic_load_n(&l->asleep, __ATOMIC_SEQ_CST)) futex_wake(&l->wake);
}
static void lanes_signal(struct ofi_ep *b) {
    for (int i = 0; i < MAX_LANES; i++) {
        struct ofi_ep *l = __atomic_load_n(&b->lanes[i], __ATOMIC_ACQUIRE);
        if (l) lane_signal(l);
    }
}
static void lane_break(struct ofi_ep *b) {
    __atomic_store_n(&b->broken, 1, __ATOMIC_SEQ_CST);
    lanes_signal(b);
}
#define LANE_TAG(ix, seq) ((uint64_t)((ix) + 1) << 56 | ((seq) & 0xffffffffffffffull))
/* a receive completed: hand it to the lane its tag names */
static void lane_rx(struct rxp *r, size_t len, int err) {
    struct ofi_ep *b = r->base;
    if (err) {
        if (err == FI_ECANCELED) return;  /* the endpoint is closing */
        set_error("receive error: %s", fi_strerror(err));
        lane_break(b);
        return;
    }
    struct rep_hdr *h = (struct rep_hdr *)r->rb->addr;
    if (len >= REP_HDR && h->magic == REP_MAGIC) {
        uint32_t ix = (uint32_t)(h->tag >> 56);
        struct ofi_ep *l = ix && ix <= MAX_LANES ? __atomic_load_n(&b->lanes[ix - 1], __ATOMIC_ACQUIRE) : NULL;
        uint64_t want = h->tag;
        if (l && __atomic_compare_exchange_n(&l->want, &want, 0, 0, __ATOMIC_ACQ_REL, __ATOMIC_RELAXED)) {
            l->got = r;
            l->got_len = len;
            __atomic_store_n(&l->got_done, 1, __ATOMIC_RELEASE);
            lane_signal(l);
            return;
        }
    }
    /* a reply nobody waits for any more (its request timed out): the
     * receive it took goes back (lane_wait) */
    pthread_mutex_lock(&b->rx_lk);
    struct rbuf *rb = r->rb;
    r->rb = NULL;
    r->used = 0;
    pthread_mutex_unlock(&b->rx_lk);
    pool_put(r->pool, rb);
    __atomic_add_fetch(&b->stale, 1, __ATOMIC_RELAXED);
}

/* ep_wait_ops for a lane, and (rx) until its reply is there */
static int lane_wait(struct ofi_ep *l, struct op **ops, int n, int rx, int timeout_ms, int sock) {
    struct ofi_ep *b = l->base;
    long end = timeout_ms < 0 ? -1 : now_ms() + timeout_ms, dead_at = now_ms() + 100;
    int rc = 0, led = 0;
    for (;;) {
        uint32_t w = __atomic_load_n(&l->wake, __ATOMIC_SEQ_CST);
        int all = !rx || __atomic_load_n(&l->got_done, __ATOMIC_ACQUIRE);
        for (int i = 0; i < n && !rc; i++) {
            if (!__atomic_load_n(&ops[i]->done, __ATOMIC_ACQUIRE)) all = 0;
            else if (ops[i]->err) rc = -1;
        }
        if (rc || all) break;
        if (__atomic_load_n(&b->broken, __ATOMIC_SEQ_CST)) { set_error("the endpoint failed"); rc = -1; break; }
        long now = now_ms(), left = end < 0 ? 1000 : end - now;
        if (left <= 0) { set_error("timed out waiting for completion"); rc = -3; break; }
        __atomic_store_n(&l->asleep, 1, __ATOMIC_SEQ_CST);
        int no = 0;
        if (__atomic_compare_exchange_n(&b->leader, &no, 1, 0, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST)) {
            __atomic_store_n(&l->asleep, 0, __ATOMIC_SEQ_CST);
            led = 1;
            /* mine may have come between the look above and here */
            int r = __atomic_load_n(&l->wake, __ATOMIC_SEQ_CST) != w ? 0 : ep_wait(l, (int)(left > 1000 ? 1000 : left), sock);
            __atomic_store_n(&b->leader, 0, __ATOMIC_SEQ_CST);
            if (r == -1) { lane_break(b); rc = -1; break; }
            if (r == -2) { set_error("peer closed the connection (%s)", tl_dead_why); rc = -2; break; }
        } else {
            struct timespec ts = {0, (left > 20 ? 20 : left) * 1000000L};
            uint64_t t0 = now_ns();
            syscall(SYS_futex, &l->wake, FUTEX_WAIT_PRIVATE, w, &ts, NULL, 0);
            __atomic_store_n(&l->asleep, 0, __ATOMIC_SEQ_CST);
            cl_add(CL_LOOPS, 1);
            cl_add(CL_SLEEPS, 1);
            cl_add(CL_SLEEP_NS, now_ns() - t0);
            if (now >= dead_at) {
                if (sock_dead(sock)) { set_error("peer closed the connection (%s)", tl_dead_why); rc = -2; break; }
                dead_at = now + 100;
            }
        }
    }
    /* the queue needs a reader: a lane still waiting takes over */
    if (led && !__atomic_load_n(&b->leader, __ATOMIC_SEQ_CST))
        for (int i = 0; i < MAX_LANES; i++) {
            struct ofi_ep *o = __atomic_load_n(&b->lanes[i], __ATOMIC_ACQUIRE);
            if (o && o != l && __atomic_load_n(&o->asleep, __ATOMIC_SEQ_CST)) { lane_signal(o); break; }
        }
    return rc;
}

/* wait until every op is done (or one failed). 0, -1 (error set), -2 peer gone, -3 timeout */
static int ep_wait_ops(struct ofi_ep *e, struct op **ops, int n, int timeout_ms, int sock) {
    if (e->base) return lane_wait(e, ops, n, 0, timeout_ms, sock);
    long end = timeout_ms < 0 ? -1 : now_ms() + timeout_ms;
    for (;;) {
        int all = 1;
        for (int i = 0; i < n; i++) {
            if (!ops[i]->done) { all = 0; continue; }
            if (ops[i]->err) return -1;
        }
        if (all) return 0;
        long left = end < 0 ? 1000 : end - now_ms();
        if (end >= 0 && left <= 0) { set_error("timed out waiting for completion"); return -3; }
        int w = ep_wait(e, (int)(left > 1000 ? 1000 : left), sock);
        if (w == -1) return -1;
        if (w == -2) { set_error("peer closed the connection (%s)", tl_dead_why); return -2; }
    }
}

/* A post that keeps returning EAGAIN: a full queue drains by progress, but
 * a peer that is gone keeps it there for good (the tcp provider retries
 * its connection on every attempt). So between attempts: progress, back
 * off after a few, give up when the peer is known dead (tl_alive, set by
 * a server worker for the request at hand) or after ROCE_OFI_POST_TIMEOUT_MS. */
static __thread int (*tl_alive)(void *);
static __thread void *tl_alive_arg;

static int post_retry_wait(struct ofi_ep *e, int tries, long *deadline) {
    if (ep_drain(e) < 0) return -1;
    if (tl_alive && !tl_alive(tl_alive_arg)) { set_error("peer gone"); return -1; }
    if (tries < 64) return 0;
    if (!*deadline) *deadline = now_ms() + (long)env_u32("ROCE_OFI_POST_TIMEOUT_MS", 10000);
    else if (now_ms() > *deadline) { set_error("cannot post: provider queue stays full (peer unreachable?)"); return -1; }
    usleep(tries < 1000 ? 50 : 1000);
    return 0;
}

static int do_send(struct ofi_ep *e, const void *buf, size_t len, void *desc, fi_addr_t to, struct op *o) {
    o->kind = OP_TX; o->done = 0; o->err = 0; o->lane = e->base ? e : NULL;
    long deadline = 0;
    for (int tries = 0;; tries++) {
        ssize_t rc = fi_send(e->ep, buf, len, desc, to, &o->ctx);
        if (rc == 0) return 0;
        if (rc != -FI_EAGAIN) { set_fi_error("fi_send", rc); return -1; }
        if (post_retry_wait(e, tries, &deadline)) return -1;
    }
}
static int do_recv(struct ofi_ep *e, void *buf, size_t len, void *desc, struct op *o, int kind) {
    o->kind = kind; o->done = 0; o->err = 0; o->lane = e->base ? e : NULL;
    long deadline = 0;
    for (int tries = 0;; tries++) {
        ssize_t rc = fi_recv(e->ep, buf, len, desc, FI_ADDR_UNSPEC, &o->ctx);
        if (rc == 0) return 0;
        if (rc != -FI_EAGAIN) { set_fi_error("fi_recv", rc); return -1; }
        if (post_retry_wait(e, tries, &deadline)) return -1;
    }
}
static int do_read(struct ofi_ep *e, void *buf, size_t len, void *desc, fi_addr_t from, uint64_t raddr, uint64_t key,
                   struct op *o) {
    o->kind = OP_RMA; o->done = 0; o->err = 0; o->lane = e->base ? e : NULL;
    long deadline = 0;
    for (int tries = 0;; tries++) {
        ssize_t rc = fi_read(e->ep, buf, len, desc, from, raddr, key, &o->ctx);
        if (rc == 0) return 0;
        if (rc != -FI_EAGAIN) { set_fi_error("fi_read", rc); return -1; }
        if (post_retry_wait(e, tries, &deadline)) return -1;
    }
}
/* drop a posted receive we no longer wait for; 0 when the provider gave it
 * back (the buffer is ours again) */
static int cancel_recv(struct ofi_ep *e, struct op *o) {
    if (o->done) return 0;
    fi_cancel(&e->ep->fid, &o->ctx);
    long end = now_ms() + 200;
    while (!o->done && now_ms() < end) ep_wait(e, 10, -1);
    return o->done ? 0 : -1;
}

/* ----------------------------------------------------- socket helpers */
static int write_all(int s, const void *b, size_t n) {
    const uint8_t *p = b;
    while (n) {
        ssize_t w = send(s, p, n, MSG_NOSIGNAL);
        if (w < 0) { if (errno == EINTR) continue; return -1; }
        p += w; n -= (size_t)w;
    }
    return 0;
}
static int read_all(int s, void *b, size_t n, int timeout_ms) {
    uint8_t *p = b;
    long end = now_ms() + timeout_ms;
    while (n) {
        struct pollfd pf = {.fd = s, .events = POLLIN};
        long left = end - now_ms();
        if (left <= 0) { errno = ETIMEDOUT; return -1; }
        int pr = poll(&pf, 1, (int)left);
        if (pr < 0) { if (errno == EINTR) continue; return -1; }
        if (pr == 0) continue;
        ssize_t r = recv(s, p, n, 0);
        if (r == 0) { errno = ECONNRESET; return -1; }
        if (r < 0) { if (errno == EINTR) continue; return -1; }
        p += r; n -= (size_t)r;
    }
    return 0;
}
static int split_hostport(const char *s, char *host, size_t hn, char *port, size_t pn) {
    const char *c = strrchr(s, ':');
    if (!c) { set_error("address %s: expected host:port", s); return -1; }
    snprintf(host, hn, "%.*s", (int)(c - s), s);
    snprintf(port, pn, "%s", c + 1);
    return 0;
}

/* ------------------------------------------------------- client side */
struct roce_conn {
    int sock;
    struct ofi_dom *d;
    size_t max_frame;
    fi_addr_t server;              /* in d->av */
    int dedicated;
    struct ofi_ep *own;            /* dedicated: a private endpoint */
    uint64_t own_reply_to;
    uint64_t reply_to[MAX_CEPS];   /* server-AV address of each pool endpoint */
    uint64_t reply_gen[MAX_CEPS];  /* the endpoint generation it was learnt for */
    /* dedicated: always-posted receive + a registered send buffer */
    uint8_t *rbuf, *sbuf;
    struct fid_mr *rmr, *smr;
    void *rdesc, *sdesc;
    uint64_t skey;
    struct op rop;
    int rposted;
    struct bufpool *pool;
};

static uint32_t client_eps(void) {
    uint32_t n = env_u32("ROCE_OFI_CLIENT_EPS", 2);
    return n > MAX_CEPS ? MAX_CEPS : n;
}

static int client_lanes(void) {
    static int v;
    if (!v) { uint32_t n = env_u32("ROCE_OFI_CLIENT_LANES", 1); v = n < 1 ? 1 : n > MAX_LANES ? MAX_LANES : (int)n; }
    return v;
}
static struct ofi_ep *lane_new(struct ofi_ep *b, int ix) {
    struct ofi_ep *l = calloc(1, sizeof(*l));
    if (!l) { set_error("out of memory"); return NULL; }
    l->d = b->d; l->ep = b->ep; l->cq = b->cq; l->wait_fid = b->wait_fid; l->waitfd = b->waitfd; l->hot = b->hot;
    l->sread = b->sread; l->intr = b->intr; l->gen = b->gen; l->index = b->index; l->namelen = b->namelen;
    memcpy(l->name, b->name, sizeof(l->name));
    l->base = b;
    l->ix = ix;
    uint64_t key;
    l->small = aligned_alloc(4096, SMALL_FRAME);
    if (!l->small || mr_reg(b->d, l->small, SMALL_FRAME, &l->small_mr, &l->small_desc, &key)) { free(l->small); free(l); return NULL; }
    return l;
}
/* a lane for one request, on the endpoint with the fewest; endpoints are
 * created on demand up to E. pool: whose buffer its reply is received into
 * (one pool per endpoint at a time: any of them may take any reply) */
static struct ofi_ep *lane_checkout(struct ofi_dom *d, struct bufpool *pool) {
    int max = (int)client_eps(), nl = client_lanes();
    pthread_mutex_lock(&d->lk);
    for (;;) {
        struct ofi_ep *b = NULL;
        for (int i = 0; i < max; i++) {
            struct ofi_ep *x = d->ceps[i];
            if (x && x->nout < nl && (!pool || !x->nrx || x->rxpool == pool) && (!b || x->nout < b->nout)) b = x;
        }
        if ((!b || b->nout) && d->nceps < max && (!d->ceps_cap || d->nceps < d->ceps_cap)) {
            d->nceps++;
            pthread_mutex_unlock(&d->lk);
            struct ofi_ep *e = ep_create(d, d->av);
            pthread_mutex_lock(&d->lk);
            if (!e) {
                d->nceps--;
                if (!d->nceps) { pthread_cond_broadcast(&d->cv); pthread_mutex_unlock(&d->lk); return NULL; }
                d->ceps_cap = d->nceps;  /* no queue pair left: share those there are */
                continue;
            }
            pthread_mutex_init(&e->rx_lk, NULL);
            e->gen = atomic_fetch_add(&d->gen, 1) + 1;
            for (int i = 0; i < max; i++) if (!d->ceps[i]) { e->index = i; d->ceps[i] = e; break; }
            continue;
        }
        if (!b) { pthread_cond_wait(&d->cv, &d->lk); continue; }
        int ix = 0;
        while (b->lanes[ix] && b->lanes[ix]->taken) ix++;
        struct ofi_ep *l = b->lanes[ix];
        if (!l) {
            l = lane_new(b, ix);
            if (!l) { pthread_mutex_unlock(&d->lk); return NULL; }
            __atomic_store_n(&b->lanes[ix], l, __ATOMIC_RELEASE);
        }
        l->taken = pool ? 2 : 1;
        b->nout++;
        if (pool) {
            if (d->onepool != pool) { d->onepool = pool; d->pools++; }
            b->nrx++;
            b->rxpool = pool;
        }
        pthread_mutex_unlock(&d->lk);
        return l;
    }
}
/* caller holds d->lk */
static void lane_retire_locked(struct ofi_dom *d, struct ofi_ep *b) {
    if (b->retire) return;
    b->retire = 1;
    d->ceps[b->index] = NULL;
    d->nceps--;
}
static void lane_checkin(struct ofi_dom *d, struct ofi_ep *l) {
    struct ofi_ep *b = l->base;
    pthread_mutex_lock(&d->lk);
    if (l->taken == 2) b->nrx--;
    l->taken = 0;
    b->nout--;
    if (__atomic_load_n(&b->broken, __ATOMIC_SEQ_CST)) lane_retire_locked(d, b);
    int last = b->retire && !b->nout;
    /* waiters may want different pools, or the endpoint for themselves */
    if (b->retire || d->pools > 1) pthread_cond_broadcast(&d->cv);
    else pthread_cond_signal(&d->cv);
    pthread_mutex_unlock(&d->lk);
    if (last) ep_destroy(b);
}
/* the request on l failed: what it had in flight may still land. Its
 * endpoint takes no new ones and is closed after the others on it */
static void lane_fail(struct ofi_dom *d, struct ofi_ep *l) {
    __atomic_store_n(&l->want, 0, __ATOMIC_SEQ_CST);
    pthread_mutex_lock(&d->lk);
    lane_retire_locked(d, l->base);
    pthread_mutex_unlock(&d->lk);
    lane_checkin(d, l);
}
/* one-sided reads on l are still in flight into the caller's memory: close
 * the endpoint now, failing the other requests on it */
static void lane_kill(struct ofi_dom *d, struct ofi_ep *l) {
    struct ofi_ep *b = l->base;
    lane_break(b);
    pthread_mutex_lock(&d->lk);
    lane_retire_locked(d, b);
    while (b->nout > 1) {
        pthread_mutex_unlock(&d->lk);
        lanes_signal(b);
        usleep(200);
        pthread_mutex_lock(&d->lk);
    }
    pthread_mutex_unlock(&d->lk);
    lane_checkin(d, l);
}

/* a pool endpoint for one request (created on demand up to E) */
static struct ofi_ep *ep_checkout(struct ofi_dom *d) {
    if (client_lanes() > 1) return lane_checkout(d, NULL);
    pthread_mutex_lock(&d->lk);
    for (;;) {
        if (d->cfree) {
            struct ofi_ep *e = d->cfree;
            d->cfree = e->next;
            pthread_mutex_unlock(&d->lk);
            return e;
        }
        if (d->nceps < (int)client_eps() && (!d->ceps_cap || d->nceps < d->ceps_cap)) {
            int idx = d->nceps++;
            pthread_mutex_unlock(&d->lk);
            struct ofi_ep *e = ep_create(d, d->av);
            pthread_mutex_lock(&d->lk);
            if (!e) {
                d->nceps--;
                /* the device has no queue pair left (EFA: a few hundred per
                 * device, shared by every process on the host): wait for one
                 * of the endpoints this process already has */
                if (d->nceps > 0) { d->ceps_cap = d->nceps; pthread_cond_wait(&d->cv, &d->lk); continue; }
                pthread_mutex_unlock(&d->lk);
                return NULL;
            }
            e->index = idx;
            e->gen = atomic_fetch_add(&d->gen, 1) + 1;
            d->ceps[idx] = e;
            pthread_mutex_unlock(&d->lk);
            return e;
        }
        pthread_cond_wait(&d->cv, &d->lk);
    }
}
static void ep_checkin(struct ofi_dom *d, struct ofi_ep *e) {
    if (e->base) { lane_checkin(d, e); return; }
    pthread_mutex_lock(&d->lk);
    e->next = d->cfree;
    d->cfree = e;
    pthread_cond_signal(&d->cv);
    pthread_mutex_unlock(&d->lk);
}
/* an endpoint in an unknown state (a receive we could not cancel): close
 * it -- no DMA after fi_close -- and put a fresh one in its slot */
static struct ofi_ep *ep_replace(struct ofi_dom *d, struct ofi_ep *e) {
    if (e->base) { lane_kill(d, e); return NULL; }
    int idx = e->index;
    ep_destroy(e);
    struct ofi_ep *n = ep_create(d, d->av);
    pthread_mutex_lock(&d->lk);
    if (n) { n->index = idx; n->gen = atomic_fetch_add(&d->gen, 1) + 1; d->ceps[idx] = n; }
    else { d->ceps[idx] = d->ceps[--d->nceps]; if (d->ceps[idx]) d->ceps[idx]->index = idx; }
    pthread_mutex_unlock(&d->lk);
    return n;
}

/* bootstrap message: client -> server: magic, n, n x (len, name);
 * server -> client: magic, status, server name (len, bytes), n x u64 addr */
static int handshake(struct roce_conn *c, struct ofi_ep **eps, int n, uint64_t *addrs, int timeout_ms, int first) {
    uint8_t buf[MAX_CEPS * 260 + 16];
    size_t o = 0;
    uint32_t v = HS_MAGIC;
    memcpy(buf + o, &v, 4); o += 4;
    v = (uint32_t)n;
    memcpy(buf + o, &v, 4); o += 4;
    for (int i = 0; i < n; i++) {
        v = (uint32_t)eps[i]->namelen;
        memcpy(buf + o, &v, 4); o += 4;
        memcpy(buf + o, eps[i]->name, eps[i]->namelen); o += eps[i]->namelen;
    }
    if (write_all(c->sock, buf, o)) { set_error("bootstrap send: %s", strerror(errno)); return -1; }
    uint32_t hdr[3];
    if (read_all(c->sock, hdr, sizeof(hdr), timeout_ms)) { set_error("bootstrap reply: %s", strerror(errno)); return -1; }
    if (hdr[0] != HS_MAGIC || hdr[1] != 0 || hdr[2] > 256) { set_error("bootstrap refused (status %u)", hdr[1]); return -1; }
    uint8_t sname[256];
    if (read_all(c->sock, sname, hdr[2], timeout_ms) || read_all(c->sock, addrs, (size_t)n * 8, timeout_ms)) {
        set_error("bootstrap reply: %s", strerror(errno));
        return -1;
    }
    if (first) {
        pthread_mutex_lock(&c->d->av_lk);
        int rc = fi_av_insert(c->d->av, sname, 1, &c->server, 0, NULL);
        pthread_mutex_unlock(&c->d->av_lk);
        if (rc != 1) { set_error("fi_av_insert(server): %d", rc); return -1; }
    }
    return 0;
}

/* the server's address for pool endpoint e (registering e on first use) */
static int conn_reply_to(struct roce_conn *c, struct ofi_ep *e, uint64_t *rt, int timeout_ms) {
    if (c->reply_gen[e->index] == e->gen) { *rt = c->reply_to[e->index]; return 0; }
    uint64_t a;
    struct ofi_ep *one[1] = {e};
    if (handshake(c, one, 1, &a, timeout_ms, 0)) return -1;
    c->reply_to[e->index] = a;
    c->reply_gen[e->index] = e->gen;
    *rt = a;
    return 0;
}

static roce_conn_t *client_connect(const char *peer, int timeout_ms, size_t max_frame, int dedicated) {
    char host[256], port[32], src[64];
    if (split_hostport(peer, host, sizeof(host), port, sizeof(port))) return NULL;
    struct roce_conn *c = calloc(1, sizeof(*c));
    if (!c) { set_error("out of memory"); return NULL; }
    c->sock = -1;
    c->max_frame = max_frame;
    c->dedicated = dedicated;
    c->d = dom_get(local_ip_for(host, src, sizeof(src)) == 0 ? src : NULL, next_rail());
    if (!c->d) goto fail;
    struct addrinfo hints = {.ai_family = AF_INET, .ai_socktype = SOCK_STREAM}, *ai = NULL;
    int gr = getaddrinfo(host, port, &hints, &ai);
    if (gr || !ai) { set_error("resolve %s: %s", peer, gai_strerror(gr)); goto fail; }
    c->sock = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
    int crc = c->sock < 0 ? -1 : connect(c->sock, ai->ai_addr, ai->ai_addrlen);
    freeaddrinfo(ai);
    if (crc && errno != EINPROGRESS) { set_error("connect %s: %s", peer, strerror(errno)); goto fail; }
    struct pollfd pf = {.fd = c->sock, .events = POLLOUT};
    if (poll(&pf, 1, timeout_ms) <= 0) { set_error("connect %s: timed out after %d ms", peer, timeout_ms); goto fail; }
    int soerr = 0;
    socklen_t sl = sizeof(soerr);
    getsockopt(c->sock, SOL_SOCKET, SO_ERROR, &soerr, &sl);
    if (soerr) { set_error("connect %s: %s", peer, strerror(soerr)); goto fail; }
    fcntl(c->sock, F_SETFL, fcntl(c->sock, F_GETFL) & ~O_NONBLOCK);
    int one = 1;
    setsockopt(c->sock, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    if (dedicated) {
        c->own = ep_create(c->d, c->d->av);
        if (!c->own) goto fail;
        struct ofi_ep *eps[1] = {c->own};
        if (handshake(c, eps, 1, &c->own_reply_to, timeout_ms, 1)) goto fail;
        size_t fl = max_frame + 4096;
        c->rbuf = aligned_alloc(4096, fl);
        c->sbuf = aligned_alloc(4096, fl);
        uint64_t k;
        if (!c->rbuf || !c->sbuf || mr_reg(c->d, c->rbuf, fl, &c->rmr, &c->rdesc, &k) ||
            mr_reg(c->d, c->sbuf, fl, &c->smr, &c->sdesc, &c->skey))
            goto fail;
        if (do_recv(c->own, c->rbuf, fl, c->rdesc, &c->rop, OP_RX)) goto fail;
        c->rposted = 1;
    } else {
        /* learn the server; pool endpoints register lazily (conn_reply_to) */
        struct ofi_ep *e = ep_checkout(c->d);
        if (!e) goto fail;
        struct ofi_ep *eps[1] = {e};
        uint64_t a;
        int rc = handshake(c, eps, 1, &a, timeout_ms, 1);
        if (!rc) { c->reply_to[e->index] = a; c->reply_gen[e->index] = e->gen; }
        ep_checkin(c->d, e);
        if (rc) goto fail;
        c->pool = pool_for(c->d, max_frame + 4096, POOL_CLIENT, 512);
        if (!c->pool) goto fail;
    }
    return c;
fail:
    roce_client_close(c);
    return NULL;
}

roce_conn_t *roce_client_connect(const char *peer, int timeout_ms, size_t max_frame_bytes) {
    return client_connect(peer, timeout_ms, max_frame_bytes, 1);
}
roce_conn_t *roce_client_connect_shared(const char *peer, int timeout_ms, size_t max_frame_bytes) {
    return client_connect(peer, timeout_ms, max_frame_bytes, 0);
}

int roce_client_is_alive(roce_conn_t *c) { return c && c->sock >= 0 && !sock_dead(c->sock); }

void roce_client_close(roce_conn_t *c) {
    if (!c) return;
    if (c->own) {
        if (c->rposted && cancel_recv(c->own, &c->rop)) { /* the endpoint is closed below: safe */ }
        ep_destroy(c->own);
    }
    if (c->rmr) fi_close(&c->rmr->fid);
    if (c->smr) fi_close(&c->smr->fid);
    free(c->rbuf);
    free(c->sbuf);
    if (c->sock >= 0) close(c->sock);
    /* the server's AV entry stays in d->av (FI_AV_TABLE indexes are cheap);
     * the server drops ours when it sees the socket close */
    free(c);
}

/* build the request header + inline part in e->small; sources from segs */
/* does the request need a copied bulk buffer (build_request's last case)? */
static int needs_bulk(const struct roce_conn *c, size_t head_len, const roce_seg_t *segs, int nsegs) {
    size_t body = 0;
    int registered = nsegs > 0 && nsegs <= RT_MAX_SRC;
    int device = 0;
    for (int i = 0; i < nsegs; i++) {
        body += segs[i].len;
        if (!segs[i].mem) registered = 0;
        else if (segs[i].mem->dev) device = 1;
    }
    size_t total = head_len + body, cap = small_req() - REQ_HDR;
    (void)c;
    if (device) return 0;  /* registered segments or an error, never a copy */
    return !(total <= cap || (registered && head_len <= cap));
}

/* *bulk: a buffer the caller took when needs_bulk() (else NULL) */
static int build_request(struct roce_conn *c, struct ofi_ep *e, uint64_t reply_to, uint64_t tag, const void *head,
                         size_t head_len, const roce_seg_t *segs, int nsegs, struct rbuf **bulk, size_t *send_len) {
    struct req_hdr h = {.magic = REQ_MAGIC, .reply_to = reply_to, .tag = tag};
    size_t body = 0;
    int registered = nsegs > 0 && nsegs <= RT_MAX_SRC, device = 0;
    for (int i = 0; i < nsegs; i++) {
        body += segs[i].len;
        if (!segs[i].mem) registered = 0;
        else if (segs[i].mem->dev) device = 1;
    }
    size_t total = head_len + body, cap = small_req() - REQ_HDR;
    if (total > c->max_frame) { set_error("request_len %zu exceeds max_frame_bytes %zu", total, c->max_frame); return -1; }
    if (device && (!registered || head_len > cap)) {
        set_error("device memory segments must all be registered, with a head that fits inline");
        return -1;
    }
    h.total_len = (uint32_t)total;
    uint8_t *inl = e->small + REQ_HDR;
    struct rbuf *given = *bulk;
    *bulk = NULL;
    if (total <= cap && !device) {  /* all inline */
        memcpy(inl, head, head_len);
        size_t o = head_len;
        for (int i = 0; i < nsegs; i++) { memcpy(inl + o, segs[i].addr, segs[i].len); o += segs[i].len; }
        h.inline_len = (uint32_t)total;
    } else if (registered && head_len <= cap) {  /* head inline, segments read in place */
        memcpy(inl, head, head_len);
        h.inline_len = (uint32_t)head_len;
        for (int i = 0; i < nsegs; i++) {
            void *desc;
            uint32_t key;
            if (mem_keys(segs[i].mem, c->d, &desc, &key)) return -1;
            h.src[i] = (struct ofi_src){raddr_of(c->d, segs[i].mem->addr, segs[i].addr), key, (uint32_t)segs[i].len};
        }
        h.nsrc = (uint32_t)nsegs;
    } else {  /* one copied bulk */
        struct rbuf *b = given;
        if (!b) b = pool_get(c->pool ? c->pool : pool_for(c->d, c->max_frame + 4096, POOL_CLIENT, 512), 30000);
        if (!b) return -1;
        size_t o = 0;
        if (head_len <= cap) { memcpy(inl, head, head_len); h.inline_len = (uint32_t)head_len; }
        else { memcpy(b->addr, head, head_len); o = head_len; }
        for (int i = 0; i < nsegs; i++) { memcpy(b->addr + o, segs[i].addr, segs[i].len); o += segs[i].len; }
        h.src[0] = (struct ofi_src){raddr_of(c->d, b->mr_base, b->addr), b->key, (uint32_t)o};
        h.nsrc = 1;
        *bulk = b;
    }
    memcpy(e->small, &h, REQ_HDR);
    *send_len = REQ_HDR + h.inline_len;
    return 0;
}

static void release_bulk(struct roce_conn *c, struct rbuf *b) {
    if (!b) return;
    struct bufpool *bp;
    if (pool_find_any(b->addr, &bp)) pool_put(bp, b);
    (void)c;
}

/* a receive for a reply, on l's endpoint; 0 or -1 */
static int lane_post_rx(struct ofi_ep *l, struct bufpool *pool, struct rbuf *rb) {
    struct ofi_ep *b = l->base;
    struct rxp *r = NULL;
    pthread_mutex_lock(&b->rx_lk);
    for (int i = 0; i < 3 * MAX_LANES && !r; i++) if (!b->rx[i].used) r = &b->rx[i];
    if (r) { r->used = 1; r->base = b; r->rb = rb; r->pool = pool; }
    pthread_mutex_unlock(&b->rx_lk);
    if (!r) { set_error("no receive left on the endpoint"); return -1; }
    if (do_recv(l, rb->addr, pool->frame, rb->desc, &r->op, OP_RXL) == 0) return 0;
    pthread_mutex_lock(&b->rx_lk);
    r->rb = NULL;
    r->used = 0;
    pthread_mutex_unlock(&b->rx_lk);
    return -1;
}

/* shared_request on a lane */
static int lane_request(struct roce_conn *c, const void *head, size_t head_len, const roce_seg_t *segs, int nsegs,
                        roce_reply_t *reply, int timeout_ms, uint64_t cl_t0) {
    struct ofi_ep *l = lane_checkout(c->d, c->pool);
    if (!l) return ROCE_ERR_NOT_DELIVERED;
    uint64_t rt;
    if (conn_reply_to(c, l, &rt, timeout_ms)) { lane_checkin(c->d, l); return ROCE_ERR_NOT_DELIVERED; }
    struct rbuf *two[2] = {NULL, NULL};
    int nb = needs_bulk(c, head_len, segs, nsegs) ? 2 : 1;
    if (pool_get_n(c->pool, nb, two, 30000)) { lane_checkin(c->d, l); return ROCE_ERR_NOT_DELIVERED; }
    struct rbuf *bulk = two[1];
    uint64_t tag = LANE_TAG(l->ix, ++l->next_tag);
    size_t send_len;
    l->got = NULL;
    l->got_done = 0;
    if (build_request(c, l, rt, tag, head, head_len, segs, nsegs, &bulk, &send_len) || lane_post_rx(l, c->pool, two[0])) {
        pool_put(c->pool, two[0]);
        release_bulk(c, bulk);
        lane_checkin(c->d, l);
        return ROCE_ERR_NOT_DELIVERED;
    }
    int again = __atomic_exchange_n(&l->base->stale, 0, __ATOMIC_RELAXED);
    for (; again > 0; again--) {  /* receives that late replies used up */
        struct rbuf *x[1] = {NULL};
        if (pool_get_n(c->pool, 1, x, 0)) break;
        if (lane_post_rx(l, c->pool, x[0])) { pool_put(c->pool, x[0]); break; }
    }
    __atomic_store_n(&l->want, tag, __ATOMIC_SEQ_CST);
    if (do_send(l, l->small, send_len, l->small_desc, c->server, &l->ltx)) {
        l->held = bulk;
        lane_fail(c->d, l);  /* closes the receive with the endpoint */
        return ROCE_ERR_NOT_DELIVERED;
    }
    tl_bulk_wait = ((struct req_hdr *)l->small)->nsrc > 0 || tl_last_reply_large;
    int cl_bulk = tl_bulk_wait;
    uint64_t cl_t1 = now_ns();
    struct op *tx[1] = {&l->ltx};
    int rc = lane_wait(l, tx, 1, 1, timeout_ms, c->sock);
    tl_bulk_wait = 0;
    if (rc) {
        l->held = bulk;
        lane_fail(c->d, l);
        return -1;
    }
    uint64_t cl_t2 = now_ns();
    cl_add(cl_bulk ? CL_BULK : CL_SMALL, 1);
    cl_add(cl_bulk ? CL_BULK_PREP : CL_SMALL_PREP, cl_t1 - cl_t0);
    cl_add(cl_bulk ? CL_BULK_WAIT : CL_SMALL_WAIT, cl_t2 - cl_t1);
    struct rxp *r = l->got;
    struct rbuf *rb = r->rb;
    size_t len = l->got_len;
    pthread_mutex_lock(&l->base->rx_lk);
    r->rb = NULL;
    r->used = 0;
    pthread_mutex_unlock(&l->base->rx_lk);
    tl_last_reply_large = len > small_rep();
    release_bulk(c, bulk);  /* the server has read it (its reply came after) */
    lane_checkin(c->d, l);
    struct rep_hdr *rh = (struct rep_hdr *)rb->addr;
    if (rh->status) { pool_put(c->pool, rb); set_error("server could not handle the request (status %u)", rh->status); return -1; }
    reply->data = rb->addr + REP_HDR;
    reply->len = len - REP_HDR;
    reply->pool = c->pool;
    reply->buf = rb;
    return 0;
}

/* shared-pool request */
static int shared_request(struct roce_conn *c, const void *head, size_t head_len, const roce_seg_t *segs, int nsegs,
                          roce_reply_t *reply, int timeout_ms) {
    pthread_once(&cl_once, cl_init);
    uint64_t cl_t0 = now_ns();
    if (sock_dead(c->sock)) { set_error("peer closed the connection (%s)", tl_dead_why); return ROCE_ERR_NOT_DELIVERED; }
    if (client_lanes() > 1) return lane_request(c, head, head_len, segs, nsegs, reply, timeout_ms, cl_t0);
    struct ofi_ep *e = ep_checkout(c->d);
    if (!e) return ROCE_ERR_NOT_DELIVERED;
    uint64_t rt;
    if (conn_reply_to(c, e, &rt, timeout_ms)) { ep_checkin(c->d, e); return ROCE_ERR_NOT_DELIVERED; }
    struct rbuf *two[2] = {NULL, NULL};
    int nb = needs_bulk(c, head_len, segs, nsegs) ? 2 : 1;
    if (pool_get_n(c->pool, nb, two, 30000)) { ep_checkin(c->d, e); return ROCE_ERR_NOT_DELIVERED; }
    struct rbuf *rb = two[0], *bulk = two[1];
    uint64_t tag = ++e->next_tag;
    size_t send_len;
    struct op tx, rx;
    if (build_request(c, e, rt, tag, head, head_len, segs, nsegs, &bulk, &send_len) ||
        do_recv(e, rb->addr, c->pool->frame, rb->desc, &rx, OP_RX)) {
        pool_put(c->pool, rb);
        release_bulk(c, bulk);
        ep_checkin(c->d, e);
        return ROCE_ERR_NOT_DELIVERED;
    }
    if (do_send(e, e->small, send_len, e->small_desc, c->server, &tx)) {
        if (cancel_recv(e, &rx)) { e = ep_replace(c->d, e); rb = NULL; }
        if (rb) pool_put(c->pool, rb);
        release_bulk(c, bulk);
        if (e) ep_checkin(c->d, e);
        return ROCE_ERR_NOT_DELIVERED;
    }
    struct op *both[2] = {&tx, &rx};
    int rc;
    tl_bulk_wait = ((struct req_hdr *)e->small)->nsrc > 0 || tl_last_reply_large;
    int cl_bulk = tl_bulk_wait;
    uint64_t cl_t1 = now_ns();
    for (;;) {
        rc = ep_wait_ops(e, both, 2, timeout_ms, c->sock);
        if (rc) break;
        struct rep_hdr *rh = (struct rep_hdr *)rb->addr;
        if (rx.len >= REP_HDR && rh->magic == REP_MAGIC && rh->tag == tag) break;
        /* a late reply to an earlier, timed-out request: drop it, wait on */
        if (do_recv(e, rb->addr, c->pool->frame, rb->desc, &rx, OP_RX)) { rc = -1; break; }
    }
    tl_bulk_wait = 0;
    if (!rc) {
        uint64_t cl_t2 = now_ns();
        cl_add(cl_bulk ? CL_BULK : CL_SMALL, 1);
        cl_add(cl_bulk ? CL_BULK_PREP : CL_SMALL_PREP, cl_t1 - cl_t0);
        cl_add(cl_bulk ? CL_BULK_WAIT : CL_SMALL_WAIT, cl_t2 - cl_t1);
    }
    if (!rc) tl_last_reply_large = rx.len > small_rep();
    if (rc) {
        /* the send and the receive may still be in flight: get the buffers
         * back before they are reused, or retire the endpoint */
        int ok = tx.done && cancel_recv(e, &rx) == 0;
        if (!ok) { e = ep_replace(c->d, e); }
        else pool_put(c->pool, rb);
        if (ok) release_bulk(c, bulk);
        if (e) ep_checkin(c->d, e);
        return -1;
    }
    struct rep_hdr *rh = (struct rep_hdr *)rb->addr;
    release_bulk(c, bulk);  /* the server has read it (its reply came after) */
    ep_checkin(c->d, e);
    if (rh->status) { pool_put(c->pool, rb); set_error("server could not handle the request (status %u)", rh->status); return -1; }
    reply->data = rb->addr + REP_HDR;
    reply->len = rx.len - REP_HDR;
    reply->pool = c->pool;
    reply->buf = rb;
    return 0;
}

/* dedicated connection: its own endpoint, an always-posted receive */
static int own_send(struct roce_conn *c, const void *head, size_t head_len, const roce_seg_t *segs, int nsegs,
                    uint64_t tag, int timeout_ms) {
    struct ofi_ep *e = c->own;
    size_t body = 0;
    for (int i = 0; i < nsegs; i++) body += segs[i].len;
    size_t total = head_len + body;
    if (total > c->max_frame) { set_error("request_len %zu exceeds max_frame_bytes %zu", total, c->max_frame); return -1; }
    for (int i = 0; i < nsegs; i++)
        if (segs[i].mem && segs[i].mem->dev) { set_error("device memory needs a shared-pool connection"); return ROCE_ERR_NOT_DELIVERED; }
    struct req_hdr h = {.magic = REQ_MAGIC, .reply_to = c->own_reply_to, .tag = tag, .total_len = (uint32_t)total};
    if (total <= small_req() - REQ_HDR) {
        uint8_t *inl = e->small + REQ_HDR;
        memcpy(inl, head, head_len);
        size_t o = head_len;
        for (int i = 0; i < nsegs; i++) { memcpy(inl + o, segs[i].addr, segs[i].len); o += segs[i].len; }
        h.inline_len = (uint32_t)total;
    } else {
        memcpy(c->sbuf, head, head_len);
        size_t o = head_len;
        for (int i = 0; i < nsegs; i++) { memcpy(c->sbuf + o, segs[i].addr, segs[i].len); o += segs[i].len; }
        h.src[0] = (struct ofi_src){raddr_of(c->d, c->sbuf, c->sbuf), (uint32_t)c->skey, (uint32_t)o};
        h.nsrc = 1;
    }
    memcpy(e->small, &h, REQ_HDR);
    struct op tx;
    if (do_send(e, e->small, REQ_HDR + h.inline_len, e->small_desc, c->server, &tx)) return ROCE_ERR_NOT_DELIVERED;
    struct op *o1[1] = {&tx};
    int rc = ep_wait_ops(e, o1, 1, timeout_ms, c->sock);
    return rc ? -1 : 0;
}
/* the next reply on a dedicated connection: payload in c->rbuf + REP_HDR */
static int own_recv(struct roce_conn *c, uint64_t want_tag, size_t *len, int timeout_ms) {
    struct op *o1[1] = {&c->rop};
    for (;;) {
        int rc = ep_wait_ops(c->own, o1, 1, timeout_ms, c->sock);
        if (rc) return -1;
        struct rep_hdr *rh = (struct rep_hdr *)c->rbuf;
        size_t n = c->rop.len;
        int ok = n >= REP_HDR && rh->magic == REP_MAGIC && (!want_tag || rh->tag == want_tag);
        if (ok) { *len = n - REP_HDR; return rh->status ? -1 : 0; }
        if (do_recv(c->own, c->rbuf, c->max_frame + 4096, c->rdesc, &c->rop, OP_RX)) return -1;  /* stale: drop */
    }
}
static int own_rearm(struct roce_conn *c) {
    return do_recv(c->own, c->rbuf, c->max_frame + 4096, c->rdesc, &c->rop, OP_RX);
}

int roce_client_request(roce_conn_t *c, const void *head, size_t head_len, const roce_seg_t *segs, int nsegs,
                        roce_reply_t *reply, int timeout_ms) {
    if (!c->dedicated) return shared_request(c, head, head_len, segs, nsegs, reply, timeout_ms);
    pthread_once(&cl_once, cl_init);
    uint64_t cl_t0 = now_ns();
    uint64_t tag = ++c->own->next_tag;
    int rc = own_send(c, head, head_len, segs, nsegs, tag, timeout_ms);
    if (rc) return rc;
    uint64_t cl_t1 = now_ns();
    size_t n;
    if (own_recv(c, tag, &n, timeout_ms)) return -1;
    cl_add(CL_SMALL, 1);
    cl_add(CL_SMALL_PREP, cl_t1 - cl_t0);
    cl_add(CL_SMALL_WAIT, now_ns() - cl_t1);
    uint8_t *out = malloc(n ? n : 1);
    if (!out) { set_error("out of memory"); return -1; }
    memcpy(out, c->rbuf + REP_HDR, n);
    if (own_rearm(c)) { free(out); return -1; }
    reply->data = out;
    reply->len = n;
    reply->pool = NULL;
    reply->buf = NULL;
    return 0;
}

void roce_reply_release(roce_reply_t *reply) {
    if (!reply || !reply->data) return;
    if (reply->pool) pool_put(reply->pool, reply->buf);
    else free(reply->data);
    memset(reply, 0, sizeof(*reply));
}

int roce_client_send_request(roce_conn_t *conn, const uint8_t *request, size_t request_len, uint8_t **response_out,
                             size_t *response_len_out, int timeout_ms) {
    roce_reply_t reply;
    int rc = roce_client_request(conn, request, request_len, NULL, 0, &reply, timeout_ms);
    if (rc) return rc;
    if (!reply.pool) { *response_out = reply.data; *response_len_out = reply.len; return 0; }
    uint8_t *out = malloc(reply.len ? reply.len : 1);
    if (!out) { roce_reply_release(&reply); set_error("out of memory"); return -1; }
    memcpy(out, reply.data, reply.len);
    *response_out = out;
    *response_len_out = reply.len;
    roce_reply_release(&reply);
    return 0;
}

int roce_client_stream_send(roce_conn_t *c, const uint8_t *data, size_t len, int timeout_ms) {
    if (!c->dedicated) { set_error("stream I/O needs a connection from roce_client_connect()"); return -1; }
    return own_send(c, data, len, NULL, 0, ++c->own->next_tag, timeout_ms) ? -1 : 0;
}
int roce_client_stream_recv(roce_conn_t *c, uint8_t **data_out, size_t *len_out, int timeout_ms) {
    if (!c->dedicated) { set_error("stream I/O needs a connection from roce_client_connect()"); return -1; }
    size_t n;
    if (own_recv(c, 0, &n, timeout_ms)) return -1;
    uint8_t *out = malloc(n ? n : 1);
    if (!out) { set_error("out of memory"); return -1; }
    memcpy(out, c->rbuf + REP_HDR, n);
    if (own_rearm(c)) { free(out); return -1; }
    *data_out = out;
    *len_out = n;
    return 0;
}

/* one-sided reads: issued concurrently (RDM does not order them) */
int roce_client_rdma_read(roce_conn_t *c, const roce_read_t *reads, int n, int timeout_ms) {
    if (n < 1 || n > 3) { set_error("roce_client_rdma_read: 1..3 ranges"); return -1; }
    if (sock_dead(c->sock)) { set_error("peer closed the connection (%s)", tl_dead_why); return ROCE_ERR_NOT_DELIVERED; }
    struct ofi_ep *e = c->dedicated ? c->own : ep_checkout(c->d);
    if (!e) return ROCE_ERR_NOT_DELIVERED;
    struct op ops[3];
    struct op *pp[3];
    int posted = 0, rc = 0;
    for (int i = 0; i < n; i++) {
        void *desc;
        uint32_t key;
        if (mem_keys(reads[i].mem, c->d, &desc, &key) ||
            do_read(e, reads[i].local, reads[i].len, desc, c->server, reads[i].raddr, reads[i].rkey, &ops[i])) {
            rc = posted ? -1 : ROCE_ERR_NOT_DELIVERED;
            break;
        }
        pp[posted++] = &ops[i];
    }
    if (posted && ep_wait_ops(e, pp, posted, timeout_ms, c->sock)) rc = -1;
    if (rc == -1) {
        /* reads still in flight write into the caller's memory: wait them out */
        long end = now_ms() + 2000;
        int all;
        do { all = 1; for (int i = 0; i < posted; i++) if (!pp[i]->done) all = 0; if (!all) ep_wait(e, 10, -1); }
        while (!all && now_ms() < end);
        if (!all && !c->dedicated) e = ep_replace(c->d, e);
    }
    if (!c->dedicated && e) ep_checkin(c->d, e);
    return rc;
}

/* ------------------------------------------------------- server side */
/* A client endpoint's AV entry is kept after its last connection closes
 * (refs 0, dormant) and revived when the same endpoint connects again:
 * EFA keeps per-peer message ordering state, and removing a live client
 * endpoint and re-inserting it reset the server's side only -- the next
 * packet aborted the process ("EFA internal error: Packet already
 * processed", 2026-10-23, both OSTs in the first IO500 on EFA). A new
 * client endpoint has a new name (EFA names carry a per-QP qkey). */
struct name_ent { uint8_t name[256]; size_t len; fi_addr_t addr; int refs; int valid; long dormant_since; };
/* Dormant entries are evicted oldest first -- by then their client process
 * has normally exited -- when there are more than ROCE_OFI_DORMANT_MAX
 * (default 4096) or the AV refuses an insert. Kept forever they filled
 * the AV within an IO500 run (every rank of every phase has new endpoints)
 * and new clients were refused: "peer closed the connection", 2026-10-23. */
/* Per server-AV index: a client endpoint that went away must not be
 * replied to or read from by a worker still holding one of its requests,
 * and its index, once removed, may be handed to a new client. So: the
 * handshake gives clients reply_to = epoch << 32 | index; a worker admits
 * a request only while that index is live in that epoch (busy counts the
 * admitted ones), and fi_av_remove waits until none is busy. */
struct aent { uint32_t epoch; int live; int busy; int owed; int local; };  /* local: the client runs on this host */
struct sconn { int sock; fi_addr_t *addrs; int naddrs; int w; };

/* One per server endpoint; served by `nthreads` threads (ROCE_OFI_SERVER_
 * THREADS): an endpoint is a queue pair, of which EFA has few per host, so
 * concurrency comes from threads sharing one -- with one thread per
 * endpoint the first EFA IO500 ran at most 9 requests at a time per server
 * on 36 cores (inflight_max 9), its hosts half idle in the metadata phases.
 * A thread claims an arrived request under `pick` and replies from its own
 * registered buffer (tl_small). */
struct hjob;
struct worker {
    struct roce_server *s;
    struct ofi_dom *d;         /* its endpoint's domain (ROCE_OFI_SERVER_DOMAINS) */
    uint32_t doorbell;         /* futex: a handed-off request is back (worker_nap) */
    int napping;
    struct ofi_ep *e;
    pthread_t *threads;
    int nthreads;
    pthread_mutex_t pick;
    uint8_t *claimed;
    /* Clients whose request is still being served here (under `pick`): its
     * payload pull, its handler or its large reply in flight. A client's
     * next request waits until then, so each client's requests are handled,
     * and answered, in the order it sent them -- a PUT then a GET on one
     * connection must find the PUT's data, and a stream connection reads
     * its replies in order. Other clients' requests go ahead meanwhile. */
    fi_addr_t *busy;
    int nbusy, busy_cap;
    struct bufpool *pool;
    atomic_int stalled;   /* threads of this endpoint inside a handler with transfers in flight (progress_main) */
    /* requests handed to the server's handler threads (handler_main): how
     * many are out, and those back with their reply, for this endpoint's
     * thread to send */
    atomic_int noff;
    pthread_mutex_t done_lk;
    struct hjob *done;
    /* STATS "transport": requests handled; arrival -> picked up (queued
     * behind others); picked up -> reply posted / sent (handler, bulk
     * reads, and for a synchronous reply its completion); waiting for a
     * reply to complete; async replies; times every async slot was busy */
    uint64_t st_reqs, st_queue_ns, st_busy_ns, st_txwait_ns, st_async, st_ring_full;
    /* replies held until their change was durable (roce_server_defer_reply);
     * times all DEFER_MAX were held (the handler waited instead) */
    uint64_t st_deferred, st_defer_full;
    /* where busy goes: admitting the client, the handler, posting the
     * reply (fi_send), reposting the receive (fi_recv) */
    uint64_t st_admit_ns, st_handler_ns, st_send_ns, st_repost_ns;
    /* pulling a request's payload (its sources), split by where the client
     * runs: this host (the NIC loops back) or another */
    uint64_t st_pull_n[2], st_pull_ns[2], st_pull_bytes[2];
    /* most pulls one thread had in flight; large replies sent without waiting */
    uint64_t st_pull_pipe_max, st_big_async;
    uint64_t st_t0;
};
static __thread uint8_t *tl_small;
static __thread void *tl_small_desc;

/* This thread's small replies in flight. A reply used to be sent and then
 * waited for (until EFA's SRD acknowledged it, a network round trip) before
 * the endpoint's thread took the next request: on 2 x i3en the MDTs topped
 * out near 92 k requests/s each with their threads 40% busy, the same in
 * every metadata phase (stat, delete, read). Now the thread goes on at once
 * and recycles the buffer, and releases the client's address entry, when
 * the send completes. Replies too big for a slot still go synchronously. */
#define TX_RING 32
struct txslot { struct op op; int busy; fi_addr_t to; };
struct txring {
    uint8_t *buf;          /* TX_RING x SMALL_FRAME, registered */
    struct fid_mr *mr;
    void *desc;
    struct txslot s[TX_RING];
    int nbusy;
    uint64_t sent, waited;  /* async sends; times all slots were busy */
};
static __thread struct txring *tl_tx;

/* This thread's replies held back until ready() (roce_server_defer_reply):
 * a write acknowledged once the server's log is synced. EFA serves an
 * endpoint with one thread, so a thread blocked in each commit ran one
 * commit per request per thread (12 per server on i3en.12xlarge); held
 * here, the thread takes the next requests while the log commits them all
 * at once. Every held reply keeps its peer admitted until it is sent. */
#define DEFER_MAX 256
struct deferred {
    fi_addr_t to;
    uint64_t tag, token;
    roce_reply_ready_fn ready;
    roce_reply_fill_fn fill;
    void *obj;
    size_t len;
    uint8_t *big;    /* a large reply: the handler's own buffer (a pool frame), kept as it is */
    uint8_t buf[];
};
/* This thread's payload pulls in flight. A request with bulk sources (a
 * PUT's or WRITE_AT's data) is read from the client with fi_read, and the
 * endpoint's one thread used to wait for it: 6 x i3en, ior-easy-write, per
 * 1 MiB request 2.0 ms in the pull (EFA without RDMA read in hardware: the
 * client's CPU sends it, the thread only waits), 0.4 ms in the handler --
 * and 15 ms queued behind other requests' pulls, the threads 60% busy.
 * Now the thread posts the read and takes the next request; the handler
 * runs when the payload is in. ROCE_OFI_PULL_PIPELINE (default 4; 1 = wait
 * as before) pulls at a time per thread, each holding a frame of the pool. */
#define PULL_PIPE_MAX 16
struct pull {
    struct req_hdr h;
    fi_addr_t to;
    int local, ok;
    struct rbuf *fb;
    uint8_t *fbase;
    struct op ops[RT_MAX_SRC];
    uint32_t posted;
    size_t off;
    uint64_t t_p;
    long deadline_ms;
};
static __thread struct pull *tl_pulls[PULL_PIPE_MAX];
static __thread int tl_npulls;

/* This thread's large replies in flight (a GET's megabyte): sent and waited
 * for, they kept the thread 1.25 ms per MiB on i3en -- ior-easy-read, its
 * threads 92% busy between the tier read and this wait. Posted, the thread
 * goes on; the buffer is freed and the peer released when the send
 * completes. ROCE_OFI_BIG_REPLIES (default 4; 0 = wait as before). */
#define BIG_TX_MAX 16
struct bigtx {
    struct op op;
    uint64_t tag;
    int end_busy;           /* the client's request this answers is the one marked busy */
    struct rbuf *own;       /* a pool frame this reply was copied into, or NULL */
    uint8_t *resp;          /* the handler's reply buffer, kept until sent, or NULL */
    fi_addr_t to;
};
static __thread struct bigtx *tl_big[BIG_TX_MAX];
static __thread int tl_nbig;

static __thread struct deferred *tl_dq[DEFER_MAX];
static __thread int tl_dq_n;
/* of those, large replies (an async tier read of a megabyte, ior-easy-read's
 * 1.2 ms per request in the thread on i3en): each keeps its pool frame, at
 * most ROCE_OFI_DEFER_BIG per thread (default 8; 0: large replies wait) */
static __thread int tl_dq_big;
static __thread int tl_in_defer;  /* sending a held reply: not the thread's current request */
/* set by the handler (roce_server_defer_reply) for the reply it returns */
static __thread roce_reply_ready_fn tl_defer_fn;
static __thread roce_reply_fill_fn tl_defer_fill;
static __thread void *tl_defer_obj;
static __thread uint64_t tl_defer_token;

struct roce_server {
    roce_request_handler handler;
    void *user;
    size_t max_frame;
    struct ofi_dom *d;
    struct fid_av *av;
    /* ROCE_OFI_SERVER_DOMAINS: the endpoints spread over this many domains of
     * the device (ds[0] = d, avs[0] = av). A provider that takes one lock per
     * domain for everything its endpoints send and receive (EFA) otherwise
     * moves a server's bytes on one core whatever its endpoints and threads:
     * 2 x c5n.18xlarge, gh-52251446061, 3.0 GiB/s written and 4.4 read per
     * OST with 16 endpoints, the hosts 12-30% busy. Every client is entered
     * in every AV, at the same index (av_ins). */
    struct ofi_dom *ds[SRV_DOMS_MAX];
    struct fid_av *avs[SRV_DOMS_MAX];
    int nd;
    pthread_mutex_t av_lk;
    struct aent *ae;
    size_t nae;
    struct name_ent *names;
    int nnames, cnames;
    int ndormant;
    struct worker *w;
    int nw;
    int off_cap;     /* requests one endpoint may have with the handler threads, each holding a frame */
    int pull_pipe;   /* payload pulls in flight per thread (1: the thread waits) */
    int big_tx;      /* large replies in flight per thread (0: the thread waits) */
    int defer_big;   /* large replies held for an async read per thread (0: none) */
    int lsock;
    pthread_t boot;
    /* handler threads (ROCE_OFI_HANDLER_THREADS; see handler_main) */
    pthread_t *hthreads;
    int nh;
    pthread_mutex_t hq_lk;
    pthread_cond_t hq_cv;
    struct hjob *hq_head, *hq_tail;
    atomic_ullong st_off, st_off_queue_ns;
    pthread_t prog;       /* progress_main, when prog_on */
    int prog_on;
    atomic_int prog_need; /* endpoints with a stalled thread */
    atomic_ullong st_prog_ns, st_prog_done;  /* time it polled; completions it moved on */
    atomic_int stopping;
    char bound[300];
    uint32_t rr;
    struct sconn *conns;
    int nconns, cconns;
};

static void pin_to_next_core(void) {
    static atomic_uint next;
    const char *e = getenv("ROCE_PIN_THREADS");
    if (e && !strcmp(e, "0")) return;
    cpu_set_t allowed;
    if (sched_getaffinity(0, sizeof(allowed), &allowed)) return;
    int n = CPU_COUNT(&allowed);
    if (n <= 1) return;
    /* ROCEPOOL_PIN_OFFSET: where this process's threads start. Every server
     * process counted from core 0, so an MDT's and an OST's workers shared
     * cores 0..11 on each host (24 threads on 12 cores); io500_run gives
     * each server on a host its own range. */
    static long off = -1;
    if (off < 0) { const char *o = getenv("ROCEPOOL_PIN_OFFSET"); off = o && *o ? atol(o) : 0; if (off < 0) off = 0; }
    unsigned k = (unsigned)((off + atomic_fetch_add(&next, 1)) % (unsigned)n);
    cpu_set_t one;
    CPU_ZERO(&one);
    for (int c = 0, seen = 0; c < CPU_SETSIZE; c++)
        if (CPU_ISSET(c, &allowed) && seen++ == (int)k) { CPU_SET(c, &one); break; }
    pthread_setaffinity_np(pthread_self(), sizeof(one), &one);
}

static int slot_post(struct ofi_ep *e, int i) {
    return do_recv(e, e->slab + (size_t)i * SMALL_FRAME, SMALL_FRAME, e->slab_desc, &e->slots[i], OP_SLOT);
}

static void peer_release(struct roce_server *s, fi_addr_t a);

/* finished async replies: free their slots and their clients' AV entries */
static void tx_reap(struct worker *w) {
    struct txring *t = tl_tx;
    if (!t || !t->nbusy) return;
    for (int i = 0; i < TX_RING; i++) {
        struct txslot *x = &t->s[i];
        if (!x->busy || !__atomic_load_n(&x->op.done, __ATOMIC_ACQUIRE)) continue;
        if (x->op.err && x->op.err != FI_ECANCELED) {
            static _Atomic int said;
            if (atomic_fetch_add(&said, 1) < 5) fprintf(stderr, "ofi_transport: a reply failed: %s\n", fi_strerror(x->op.err));
        }
        x->busy = 0;
        t->nbusy--;
        peer_release(w->s, x->to);
    }
}

/* a free slot of this thread's ring, waiting (progressing the endpoint)
 * while all are in flight; NULL after 30 s */
static struct txslot *tx_slot(struct worker *w) {
    struct txring *t = tl_tx;
    long end = 0;
    for (;;) {
        tx_reap(w);
        if (t->nbusy < TX_RING)
            for (int i = 0; i < TX_RING; i++) if (!t->s[i].busy) return &t->s[i];
        if (!end) { end = now_ms() + 30000; t->waited++; __atomic_add_fetch(&w->st_ring_full, 1, __ATOMIC_RELAXED); }
        else if (now_ms() > end) { set_error("replies not completing (peer gone?)"); return NULL; }
        if (ep_wait(w->e, 10, -1) == -1) return NULL;
    }
}

/* large replies whose send completed: their buffers back, their peers released */
/* w->busy: see struct worker. tl_kept is set when a request outlives the
 * call that took it (its pull or its large reply in flight): the client
 * stays busy until that finishes. */
static __thread int tl_kept;
static int busy_has(struct worker *w, fi_addr_t a) {
    for (int i = 0; i < w->nbusy; i++) if (w->busy[i] == a) return 1;
    return 0;
}
static void busy_end(struct worker *w, fi_addr_t a) {
    pthread_mutex_lock(&w->pick);
    for (int i = 0; i < w->nbusy; i++)
        if (w->busy[i] == a) { w->busy[i] = w->busy[--w->nbusy]; break; }
    pthread_mutex_unlock(&w->pick);
}
/* whose requests are kept in order: a client endpoint's, or its lane's */
static fi_addr_t busy_key(fi_addr_t a, uint64_t tag) { return a | (tag >> 56) << 32; }
/* the client a received request is from, or FI_ADDR_NOTAVAIL (a request
 * that will be dropped as malformed: nobody to keep in order) */
static fi_addr_t slot_client(struct ofi_ep *e, int i) {
    struct op *slot = &e->slots[i];
    if (slot->err || slot->len < REQ_HDR) return FI_ADDR_NOTAVAIL;
    uint64_t rt, tag;
    memcpy(&rt, e->slab + (size_t)i * SMALL_FRAME + offsetof(struct req_hdr, reply_to), sizeof(rt));
    memcpy(&tag, e->slab + (size_t)i * SMALL_FRAME + offsetof(struct req_hdr, tag), sizeof(tag));
    return busy_key((fi_addr_t)(rt & 0xffffffffu), tag);
}

static void big_reap(struct worker *w) {
    int k = 0;
    for (int i = 0; i < tl_nbig; i++) {
        struct bigtx *b = tl_big[i];
        if (!__atomic_load_n(&b->op.done, __ATOMIC_ACQUIRE)) { tl_big[k++] = b; continue; }
        if (b->op.err && b->op.err != FI_ECANCELED) {
            static _Atomic int said;
            if (atomic_fetch_add(&said, 1) < 5) fprintf(stderr, "ofi_transport: a large reply failed: %s\n", fi_strerror(b->op.err));
        }
        if (b->own) pool_put(w->pool, b->own);
        if (b->resp) roce_reply_free(b->resp);
        peer_release(w->s, b->to);
        if (b->end_busy) busy_end(w, busy_key(b->to, b->tag));  /* its client's next request may go */
        free(b);
    }
    tl_nbig = k;
}

/* A buffer for an endpoint thread. What the thread holds itself -- its
 * large replies in flight, its replies held for a tier read -- comes back
 * only through its own reaping: waiting on the pool's condition alone, it
 * waited 30 s for itself once the pool could not grow (the NIC refusing
 * registrations). So it reaps while it waits, as tx_slot does. */
static __thread int tl_reaping;   /* in defer_reap: not again from inside it */
static void defer_reap(struct worker *w, int all);
static __thread int tl_offreaping;  /* in offload_reap */
static void offload_reap(struct worker *w);
static struct rbuf *worker_pool_get(struct worker *w, struct bufpool *p, int timeout_ms) {
    struct rbuf *b = pool_get(p, 0);
    if (b || !w) return b ? b : pool_get(p, timeout_ms);
    long end = now_ms() + timeout_ms;
    for (;;) {
        big_reap(w);
        if (tl_tx) tx_reap(w);
        if (!tl_reaping) defer_reap(w, 0);
        /* frames of requests the handler threads are done with: every
         * endpoint waited here for them while they waited for an endpoint
         * (gh-51867326195: 30 s, then "could not handle the request") */
        if (!tl_offreaping && atomic_load(&w->noff)) offload_reap(w);
        if ((b = pool_get(p, 0))) return b;
        if (now_ms() > end) { set_error("buffer pool exhausted"); return NULL; }
        if (ep_wait(w->e, 1, -1) == -1) return NULL;   /* progresses the sends' completions */
    }
}

/* Send a reply (hdr + payload) to `to`. Releases the peer (peer_admit's
 * hold) once the reply has left -- later, for a reply sent async. Returns
 * 2 when it keeps `resp` (a large reply in flight: the caller must not
 * free it), 0 sent or posted, -1 failed. */
static int send_reply(struct worker *w, fi_addr_t to, uint64_t tag, uint32_t status, uint8_t *resp, size_t rlen) {
    struct ofi_ep *e = w->e;
    struct rep_hdr h = {.magic = REP_MAGIC, .status = status, .tag = tag};
    struct rbuf *own = NULL;
    uint8_t *start;
    void *desc;
    struct bufpool *bp = NULL;
    /* a small reply is copied into the ring whatever holds it: no need to
     * look it up in every registered pool (a lock per pool, per reply) */
    rep_count(rlen + REP_HDR);
    int small = rlen + REP_HDR <= small_rep() && tl_tx;
    struct rbuf *pb = resp && !small ? pool_find_any(resp, &bp) : NULL;
    int pooled = pb && resp - pb->addr >= (ptrdiff_t)REP_HDR;
    if (small) {
        struct txslot *x = tx_slot(w);
        if (!x) { peer_release(w->s, to); return -1; }
        start = tl_tx->buf + (size_t)(x - tl_tx->s) * SMALL_FRAME;
        memcpy(start, &h, REP_HDR);
        if (rlen) memcpy(start + REP_HDR, resp, rlen);
        uint64_t t_s = now_ns();
        int sr = do_send(e, start, REP_HDR + rlen, tl_tx->desc, to, &x->op);
        __atomic_add_fetch(&w->st_send_ns, now_ns() - t_s, __ATOMIC_RELAXED);
        if (sr) { peer_release(w->s, to); return -1; }
        x->busy = 1;
        x->to = to;
        tl_tx->nbusy++;
        tl_tx->sent++;
        __atomic_add_fetch(&w->st_async, 1, __ATOMIC_RELAXED);
        return 0;
    }
    if (pooled) {
        start = resp - REP_HDR;
        desc = pb->desc;
    } else if (rlen + REP_HDR <= small_rep()) {
        start = tl_small ? tl_small : e->small;
        desc = tl_small ? tl_small_desc : e->small_desc;
        if (rlen) memcpy(start + REP_HDR, resp, rlen);
    } else {
        own = worker_pool_get(w, w->pool, 30000);
        if (!own) { peer_release(w->s, to); return -1; }
        start = own->addr;
        desc = own->desc;
        memcpy(start + REP_HDR, resp, rlen);
        atomic_fetch_add_explicit(&g_rep_copied, rlen, memory_order_relaxed);
    }
    memcpy(start, &h, REP_HDR);
    if (rlen + REP_HDR > small_rep() && (pooled || own) && tl_nbig < w->s->big_tx && !pool_low(w->pool)) {
        struct bigtx *b = calloc(1, sizeof(*b));
        if (b && !do_send(e, start, REP_HDR + rlen, desc, to, &b->op)) {
            b->own = own;
            b->resp = pooled ? resp : NULL;
            b->to = to;
            b->tag = tag;
            b->end_busy = !tl_in_defer;
            tl_big[tl_nbig++] = b;
            if (!tl_in_defer) tl_kept = 1;
            __atomic_add_fetch(&w->st_big_async, 1, __ATOMIC_RELAXED);
            return pooled ? 2 : 0;  /* 2: the reply buffer is ours until the send completes */
        }
        free(b);
        if (own) pool_put(w->pool, own);
        peer_release(w->s, to);
        return -1;
    }
    struct op tx;
    int rc = do_send(e, start, REP_HDR + rlen, desc, to, &tx);
    if (!rc) {
        struct op *o1[1] = {&tx};
        uint64_t t0 = now_ns();
        rc = ep_wait_ops(e, o1, 1, 30000, -1);
        __atomic_add_fetch(&w->st_txwait_ns, now_ns() - t0, __ATOMIC_RELAXED);
    }
    if (own) pool_put(w->pool, own);
    peer_release(w->s, to);
    return rc;
}

/* one client in every AV of the server, at the same index: 1, or what
 * fi_av_insert said. The AVs see the same inserts and removals in the same
 * order (all under av_lk), so a table gives them the same index; one that
 * does not is refused here rather than answered through a wrong address. */
static void av_rem(struct roce_server *s, fi_addr_t *a) {
    for (int j = 0; j < s->nd; j++) fi_av_remove(s->avs[j], a, 1, 0);
}
static int av_ins(struct roce_server *s, const void *name, fi_addr_t *a) {
    int rc = fi_av_insert(s->avs[0], name, 1, a, 0, NULL);
    if (rc != 1) return rc;
    for (int j = 1; j < s->nd; j++) {
        fi_addr_t b = FI_ADDR_UNSPEC;
        int r2 = fi_av_insert(s->avs[j], name, 1, &b, 0, NULL);
        if (r2 == 1 && b == *a) continue;
        if (r2 == 1) fi_av_remove(s->avs[j], &b, 1, 0);
        for (int i = 0; i < j; i++) fi_av_remove(s->avs[i], a, 1, 0);
        if (r2 == 1) fprintf(stderr, "ofi_transport: the AV of domain %d gave index %llu, the first %llu: client refused\n", j,
                             (unsigned long long)b, (unsigned long long)*a);
        return r2 == 1 ? -FI_EOTHER : r2;
    }
    return 1;
}

static int peer_admit(struct roce_server *s, uint64_t reply_to, fi_addr_t *to, int *local) {
    fi_addr_t a = (fi_addr_t)(reply_to & 0xffffffffu);
    int ok = 0;
    pthread_mutex_lock(&s->av_lk);
    if (a < s->nae && s->ae[a].live && s->ae[a].epoch == (uint32_t)(reply_to >> 32)) {
        s->ae[a].busy++;
        ok = 1;
        if (local) *local = s->ae[a].local;
    }
    pthread_mutex_unlock(&s->av_lk);
    *to = a;
    return ok;
}
struct alive_arg { struct roce_server *s; fi_addr_t a; };
static int peer_alive(void *p) {
    struct alive_arg *x = p;
    pthread_mutex_lock(&x->s->av_lk);
    int live = x->s->ae[x->a].live;
    pthread_mutex_unlock(&x->s->av_lk);
    return live;
}
static void peer_release(struct roce_server *s, fi_addr_t a) {
    pthread_mutex_lock(&s->av_lk);
    struct aent *x = &s->ae[a];
    if (--x->busy == 0) for (; x->owed; x->owed--) av_rem(s, &a);
    pthread_mutex_unlock(&s->av_lk);
}

static void handle_slot_admitted(struct worker *w, int i, const struct req_hdr *hp, fi_addr_t to, int local);
static void serve(struct worker *w, const struct req_hdr *hp, fi_addr_t to, const uint8_t *frame, struct rbuf *fb);
static void answer(struct worker *w, fi_addr_t to, uint64_t tag, uint8_t *resp, size_t rlen, roce_reply_ready_fn hold,
                   roce_reply_fill_fn fill, void *dobj, uint64_t dtoken);

int roce_server_defer_reply(roce_reply_ready_fn ready, void *obj, uint64_t token, size_t reply_len) {
    if (tl_hdl_defer) {   /* a handler thread: its endpoint's thread holds the reply (offload_reap) */
        if (reply_len + REP_HDR > small_rep()) return -1;
        tl_defer_fn = ready;
        tl_defer_fill = NULL;
        tl_defer_obj = obj;
        tl_defer_token = token;
        return 0;
    }
    if (!tl_defer_ok || !tl_tx) return -1;
    if (reply_len + REP_HDR > small_rep() &&
        (reply_len > tl_defer_ok->s->max_frame || tl_dq_big >= tl_defer_ok->s->defer_big ||
         pool_low(tl_defer_ok->pool))) return -1;   /* a capped pool nearly empty: read it now, hold nothing */
    if (tl_dq_n >= DEFER_MAX) { __atomic_add_fetch(&tl_defer_ok->st_defer_full, 1, __ATOMIC_RELAXED); return -1; }
    tl_defer_fn = ready;
    tl_defer_fill = NULL;
    tl_defer_obj = obj;
    tl_defer_token = token;
    return 0;
}

void roce_server_defer_fill(roce_reply_fill_fn fill) { tl_defer_fill = fill; }

/* send the held replies whose change is durable now (status 1 -- the
 * server could not handle it -- when it never will be); with `all`, wait
 * for every one (the worker stopping) */
static void defer_reap(struct worker *w, int all) {
    if (tl_reaping) return;
    tl_reaping = 1;
    long end = all ? now_ms() + 2000 : 0;
    for (;;) {
        int k = 0;
        for (int i = 0; i < tl_dq_n; i++) {
            struct deferred *d = tl_dq[i];
            int r = d->ready(d->obj, d->token, all);
            if (!r && all && now_ms() > end) r = -1;
            if (!r) { tl_dq[k++] = d; continue; }
            if (d->big) {
                if (d->fill) d->fill(d->obj, r > 0 ? d->big : NULL, d->len);
                tl_in_defer = 1;
                int sr = send_reply(w, d->to, d->tag, r > 0 ? 0 : 1, r > 0 ? d->big : NULL, r > 0 ? d->len : 0);
                tl_in_defer = 0;
                if (sr != 2) roce_reply_free(d->big);
                tl_dq_big--;
                free(d);
                continue;
            }
            if (d->fill) d->fill(d->obj, r > 0 ? d->buf : NULL, d->len);
            send_reply(w, d->to, d->tag, r > 0 ? 0 : 1, d->buf, d->len);
            free(d);
        }
        tl_dq_n = k;
        if (!all || !tl_dq_n) { tl_reaping = 0; return; }
        ep_wait(w->e, 1, -1);
        tx_reap(w);
    }
}

static void handle_slot(struct worker *w, int i) {
    struct ofi_ep *e = w->e;
    struct op *slot = &e->slots[i];
    uint8_t *msg = e->slab + (size_t)i * SMALL_FRAME;
    struct req_hdr h;
    if (slot->err || slot->len < REQ_HDR) return;
    memcpy(&h, msg, REQ_HDR);
    if (h.magic != REQ_MAGIC || h.nsrc > RT_MAX_SRC || REQ_HDR + (size_t)h.inline_len > slot->len ||
        h.total_len > w->s->max_frame) {
        fprintf(stderr, "ofi_transport: malformed request dropped\n");
        return;
    }
    fi_addr_t to;
    uint64_t t_a = now_ns();
    int local = 0;
    int admitted = peer_admit(w->s, h.reply_to, &to, &local);
    __atomic_add_fetch(&w->st_admit_ns, now_ns() - t_a, __ATOMIC_RELAXED);
    if (!admitted) return;  /* its client is gone: nobody to answer */
    struct alive_arg aa = {w->s, to};
    tl_alive = peer_alive;
    tl_alive_arg = &aa;
    handle_slot_admitted(w, i, &h, to, local);  /* sends exactly one reply, which releases the peer */
    tl_alive = NULL;
}

static void handle_slot_admitted(struct worker *w, int i, const struct req_hdr *hp, fi_addr_t to, int local) {
    struct ofi_ep *e = w->e;
    uint8_t *msg = e->slab + (size_t)i * SMALL_FRAME;
    struct req_hdr h = *hp;
    const uint8_t *frame = msg + REQ_HDR;
    struct rbuf *fb = NULL;
    if (h.nsrc) {
        fb = worker_pool_get(w, w->pool, 30000);
        if (!fb) { send_reply(w, to, h.tag, 2, NULL, 0); return; }
        /* like the RC transport: the inline part is placed so that the
         * first bulk source (a PUT's or WRITE_AT's data) starts on a page
         * boundary -- an OST with a capacity tier hands that buffer to the
         * NVMe as it is (O_DIRECT / SPDK) */
        size_t pad = (4096 - h.inline_len % 4096) % 4096;
        if (pad + h.total_len > w->pool->frame) pad = 0;
        uint8_t *fbase = fb->addr + pad;
        memcpy(fbase, msg + REQ_HDR, h.inline_len);
        /* pipelined: the reads complete into the pull's own ops, and the
         * thread goes on to the next request (pulls_reap serves this one) */
        struct pull *pl = w->s->pull_pipe > 1 && !pool_low(w->pool) ? calloc(1, sizeof(*pl)) : NULL;
        struct op stack_ops[RT_MAX_SRC];
        struct op *ops = pl ? pl->ops : stack_ops;
        struct op *pp[RT_MAX_SRC];
        size_t off = h.inline_len;
        int ok = 1;
        uint32_t posted = 0;
        for (uint32_t k = 0; k < h.nsrc && ok; k++) {
            if (off + h.src[k].len > h.total_len) { ok = 0; break; }
            if (do_read(e, fbase + off, h.src[k].len, fb->desc, to, h.src[k].addr, h.src[k].key, &ops[posted])) ok = 0;
            else { pp[posted] = &ops[posted]; posted++; }
            off += h.src[k].len;
        }
        if (pl) {
            pl->h = h; pl->to = to; pl->local = local; pl->ok = ok;
            pl->fb = fb; pl->fbase = fbase; pl->posted = posted; pl->off = off;
            pl->t_p = now_ns();
            pl->deadline_ms = now_ms() + 30000;
            tl_pulls[tl_npulls++] = pl;
            tl_kept = 1;
            if ((uint64_t)tl_npulls > __atomic_load_n(&w->st_pull_pipe_max, __ATOMIC_RELAXED))
                __atomic_store_n(&w->st_pull_pipe_max, (uint64_t)tl_npulls, __ATOMIC_RELAXED);
            return;
        }
        tl_bulk_wait = 1;  /* the server pulling a payload: progress it */
        uint64_t t_p = now_ns();
        if (posted && ep_wait_ops(e, pp, (int)posted, 30000, -1)) ok = 0;
        tl_bulk_wait = 0;
        if (ok) {
            int k = local ? 0 : 1;
            __atomic_add_fetch(&w->st_pull_n[k], 1, __ATOMIC_RELAXED);
            __atomic_add_fetch(&w->st_pull_ns[k], now_ns() - t_p, __ATOMIC_RELAXED);
            __atomic_add_fetch(&w->st_pull_bytes[k], off - h.inline_len, __ATOMIC_RELAXED);
        }
        if (!ok) {
            /* never reuse a buffer a read may still write into */
            int all = 1;
            for (uint32_t k = 0; k < posted; k++) if (!pp[k]->done) all = 0;
            if (all) pool_put(w->pool, fb);
            send_reply(w, to, h.tag, 3, NULL, 0);
            return;
        }
        frame = fbase;
    }
    serve(w, &h, to, frame, fb);
}

/* the handler and its reply, for a request whose frame is complete; `fb`
 * (the pool frame holding a pulled payload, or NULL) goes back to the pool */
static void serve(struct worker *w, const struct req_hdr *hp, fi_addr_t to, const uint8_t *frame, struct rbuf *fb) {
    struct req_hdr h = *hp;
    size_t rlen = 0;
    tl_reply_pool = w->pool;
    tl_defer_fn = NULL;
    tl_defer_fill = NULL;
    uint64_t t_h = now_ns();
    /* transfers this thread has in flight make no progress while it is in
     * the handler: hand the endpoint to the progress thread meanwhile */
    int hand = w->s->prog_on && (tl_npulls || tl_nbig);
    if (hand && atomic_fetch_add(&w->stalled, 1) == 0) atomic_fetch_add(&w->s->prog_need, 1);
    uint8_t *resp = w->s->handler(frame, h.total_len, &rlen, w->s->user);
    if (hand && atomic_fetch_sub(&w->stalled, 1) == 1) atomic_fetch_sub(&w->s->prog_need, 1);
    __atomic_add_fetch(&w->st_handler_ns, now_ns() - t_h, __ATOMIC_RELAXED);
    tl_reply_pool = NULL;
    if (fb) pool_put(w->pool, fb);
    roce_reply_ready_fn hold = tl_defer_fn;
    roce_reply_fill_fn fill = tl_defer_fill;
    tl_defer_fn = NULL;
    tl_defer_fill = NULL;
    answer(w, to, h.tag, resp, rlen, hold, fill, tl_defer_obj, tl_defer_token);
}

/* a handler's reply, on its endpoint's thread: sent, or held until `hold`
 * says it is durable / filled in (roce_server_defer_reply) */
static void answer(struct worker *w, fi_addr_t to, uint64_t tag, uint8_t *resp, size_t rlen, roce_reply_ready_fn hold,
                   roce_reply_fill_fn fill, void *dobj, uint64_t dtoken) {
    if (!resp) {
        if (hold && fill) { hold(dobj, dtoken, 1); fill(dobj, NULL, 0); }
        send_reply(w, to, tag, 1, NULL, 0);
        return;
    }
    if (hold && rlen + REP_HDR > small_rep() && rlen <= w->s->max_frame && tl_dq_n < DEFER_MAX &&
        tl_dq_big < w->s->defer_big) {
        struct deferred *d = malloc(sizeof(*d));
        if (d) {  /* the reply stays in the handler's buffer until it is sent */
            *d = (struct deferred){.to = to, .tag = tag, .token = dtoken, .ready = hold, .fill = fill,
                                   .obj = dobj, .len = rlen, .big = resp};
            tl_dq[tl_dq_n++] = d;
            tl_dq_big++;
            __atomic_add_fetch(&w->st_deferred, 1, __ATOMIC_RELAXED);
            return;
        }
    }
    if (hold && rlen + REP_HDR <= small_rep() && tl_dq_n < DEFER_MAX) {
        struct deferred *d = malloc(sizeof(*d) + rlen);
        if (d) {
            *d = (struct deferred){.to = to, .tag = tag, .token = dtoken, .ready = hold, .fill = fill,
                                   .obj = dobj, .len = rlen};
            memcpy(d->buf, resp, rlen);
            roce_reply_free(resp);
            tl_dq[tl_dq_n++] = d;
            __atomic_add_fetch(&w->st_deferred, 1, __ATOMIC_RELAXED);
            return;
        }
        /* out of memory: wait for it here */
        int r;
        r = hold(dobj, dtoken, 1);
        if (fill) fill(dobj, r > 0 ? resp : NULL, rlen);
        if (r < 0) { roce_reply_free(resp); send_reply(w, to, tag, 1, NULL, 0); return; }
    } else if (hold) {  /* accepted by roce_server_defer_reply, but not held after all: wait here */
        int r = hold(dobj, dtoken, 1);
        if (fill) fill(dobj, r > 0 ? resp : NULL, rlen);
        if (r < 0) { roce_reply_free(resp); send_reply(w, to, tag, 1, NULL, 0); return; }
    }
    if (rlen > w->s->max_frame) {
        fprintf(stderr, "ofi_transport: handler response_len %zu exceeds max_frame_bytes %zu\n", rlen, w->s->max_frame);
        send_reply(w, to, tag, 4, NULL, 0);
    } else if (send_reply(w, to, tag, 0, resp, rlen) == 2) {
        return;  /* a large reply in flight: big_reap frees it */
    }
    roce_reply_free(resp);
}

/* a pull's reads are all complete (ok) or one failed / timed out */
static int pull_state(struct pull *p) {
    int all = 1;
    for (uint32_t k = 0; k < p->posted; k++) {
        if (!__atomic_load_n(&p->ops[k].done, __ATOMIC_ACQUIRE)) { all = 0; continue; }
        if (p->ops[k].err) p->ok = 0;
    }
    if (!all && now_ms() > p->deadline_ms) { p->ok = 0; return -1; }  /* timed out: a read may still write into fb */
    return all;
}

static int offload(struct worker *w, const struct req_hdr *h, fi_addr_t to, const uint8_t *frame, struct rbuf *fb);
/* Not a BATCH (op 40): ior-hard's pieces are many small writes into the
 * same few objects, copies under those objects' locks -- side by side they
 * wait for each other (here -40%, 2 x hpc6id -6%); what a handler thread is
 * for is one large write standing at the drive. */
static int offload_op(const uint8_t *frame, size_t len) { return len < 5 || frame[4] != 40; }
/* pulls whose payload is in: run their handlers, send their replies */
static void pulls_reap(struct worker *w) {
    int k = 0;
    for (int i = 0; i < tl_npulls; i++) {
        struct pull *p = tl_pulls[i];
        int st = pull_state(p);
        if (!st) { tl_pulls[k++] = p; continue; }
        tl_kept = 0;
        if (p->ok) {
            int j = p->local ? 0 : 1;
            __atomic_add_fetch(&w->st_pull_n[j], 1, __ATOMIC_RELAXED);
            __atomic_add_fetch(&w->st_pull_ns[j], now_ns() - p->t_p, __ATOMIC_RELAXED);
            __atomic_add_fetch(&w->st_pull_bytes[j], p->off - p->h.inline_len, __ATOMIC_RELAXED);
            struct alive_arg aa = {w->s, p->to};
            tl_alive = peer_alive;
            tl_alive_arg = &aa;
            uint64_t t_b = now_ns();
            if (w->s->nh && offload_op(p->fbase, p->h.total_len) && offload(w, &p->h, p->to, p->fbase, p->fb) == 0) tl_kept = 1;   /* offload_reap ends it */
            else serve(w, &p->h, p->to, p->fbase, p->fb);
            __atomic_add_fetch(&w->st_busy_ns, now_ns() - t_b, __ATOMIC_RELAXED);
            tl_alive = NULL;
        } else {
            send_reply(w, p->to, p->h.tag, 3, NULL, 0);
        }
        if (!tl_kept) busy_end(w, busy_key(p->to, p->h.tag));  /* else its large reply ends it */
        if (!p->ok) {
            /* timed out: a read may still complete into the frame and into
             * p->ops -- neither is reused (leaked, as the waiting path's frame) */
            if (st < 0) continue;
            pool_put(w->pool, p->fb);
        }
        free(p);
    }
    tl_npulls = k;
}

/* Handler threads. An endpoint is a queue pair, of which EFA has 256 per
 * device for every process of the host, and it is served by one thread
 * (several on one EFA endpoint is not correct yet: see roce_server_start),
 * so the number of requests a server can be *handling* was its number of
 * endpoints: 12 on i3en.12xlarge. A request whose payload was pulled -- a
 * megabyte stripe write, a frame of ior-hard's batched pieces: milliseconds
 * of handler each -- kept its endpoint's thread for all of that, with the
 * endpoint's other pulls and replies standing still meanwhile (3 x
 * i3en.12xlarge, gh-48976627858: the 12 threads of an OST 80% in handlers,
 * 4 ms queued for a thread and 10 ms pulling per frame).
 *
 * With ROCE_OFI_HANDLER_THREADS=n such a request's handler runs on one of
 * n threads of the server instead; the endpoint's thread goes on with the
 * transport (requests, pulls, replies) and sends the reply when it is
 * back. A client's requests stay in order (it stays `busy` until then). A
 * reply to be held for a commit is held by the endpoint's thread. Requests that arrived
 * whole in a small frame stay with the endpoint's thread: microseconds,
 * and their frame is the receive slot. */
struct hjob {
    struct hjob *next;
    struct worker *w;
    struct req_hdr h;
    fi_addr_t to;
    const uint8_t *frame;
    struct rbuf *fb;
    uint8_t *resp;
    size_t rlen;
    roce_reply_ready_fn hold;   /* the reply waits for this (or NULL) */
    roce_reply_fill_fn fill;
    void *dobj;
    uint64_t dtoken;
    uint64_t t_q;
};

static void *handler_main(void *arg) {
    struct roce_server *s = arg;
    pthread_setname_np(pthread_self(), "rt-ofi-hdl");
    tl_server_thread = 1;
    tl_hdl_defer = 1;
    for (;;) {
        pthread_mutex_lock(&s->hq_lk);
        while (!s->hq_head && !atomic_load(&s->stopping)) pthread_cond_wait(&s->hq_cv, &s->hq_lk);
        struct hjob *j = s->hq_head;
        if (j) { s->hq_head = j->next; if (!s->hq_head) s->hq_tail = NULL; }
        pthread_mutex_unlock(&s->hq_lk);
        if (!j) break;   /* stopping, nothing left */
        struct worker *w = j->w;
        uint64_t t0 = now_ns();
        atomic_fetch_add(&s->st_off_queue_ns, t0 - j->t_q);
        struct alive_arg aa = {s, j->to};
        tl_alive = peer_alive;
        tl_alive_arg = &aa;
        tl_reply_pool = NULL;
        tl_defer_fn = NULL;
        tl_defer_fill = NULL;
        j->rlen = 0;
        j->resp = s->handler(j->frame, j->h.total_len, &j->rlen, s->user);
        /* held for a commit: on the endpoint's thread, this one goes on (it
         * stood at the commit instead: ior-hard-write -42% with 32 threads) */
        j->hold = tl_defer_fn;
        j->fill = tl_defer_fill;
        j->dobj = tl_defer_obj;
        j->dtoken = tl_defer_token;
        tl_defer_fn = NULL;
        tl_defer_fill = NULL;
        tl_alive = NULL;
        __atomic_add_fetch(&w->st_handler_ns, now_ns() - t0, __ATOMIC_RELAXED);
        pthread_mutex_lock(&w->done_lk);
        j->next = w->done;
        w->done = j;
        pthread_mutex_unlock(&w->done_lk);
        __atomic_add_fetch(&w->doorbell, 1, __ATOMIC_SEQ_CST);
        if (__atomic_load_n(&w->napping, __ATOMIC_SEQ_CST)) futex_wake(&w->doorbell);
    }
    return NULL;
}

/* hand a pulled request to the handler threads (its client stays busy) */
static int offload(struct worker *w, const struct req_hdr *h, fi_addr_t to, const uint8_t *frame, struct rbuf *fb) {
    struct roce_server *s = w->s;
    struct hjob *j = calloc(1, sizeof(*j));
    if (!j) return -1;
    *j = (struct hjob){.w = w, .h = *h, .to = to, .frame = frame, .fb = fb, .t_q = now_ns()};
    atomic_fetch_add(&w->noff, 1);
    atomic_fetch_add(&s->st_off, 1);
    pthread_mutex_lock(&s->hq_lk);
    if (s->hq_tail) s->hq_tail->next = j; else s->hq_head = j;
    s->hq_tail = j;
    pthread_cond_signal(&s->hq_cv);
    pthread_mutex_unlock(&s->hq_lk);
    return 0;
}

/* the handed-off requests that are back: their replies, on this endpoint */
static void offload_reap(struct worker *w) {
    int kept = tl_kept;   /* the caller may be in the middle of a request of its own */
    tl_offreaping = 1;
    pthread_mutex_lock(&w->done_lk);
    struct hjob *j = w->done;
    w->done = NULL;
    pthread_mutex_unlock(&w->done_lk);
    while (j) {
        struct hjob *nx = j->next;
        if (j->fb) pool_put(w->pool, j->fb);
        tl_kept = 0;
        answer(w, j->to, j->h.tag, j->resp, j->rlen, j->hold, j->fill, j->dobj, j->dtoken);
        if (!tl_kept) busy_end(w, busy_key(j->to, j->h.tag));
        atomic_fetch_sub(&w->noff, 1);
        free(j);
        j = nx;
    }
    tl_offreaping = 0;
    tl_kept = kept;
}

/* Transfers make progress only while somebody reads the endpoint's
 * completion queue: where the NIC does not read remote memory itself (EFA
 * before its RDMA-read generations; libfabric's tcp provider) a payload
 * pull is packets the provider sends and takes in from inside fi_cq_read.
 * A server thread pipelines up to pull_pipe pulls and then runs a
 * request's handler -- and for as long as that takes, the other pulls on
 * its endpoint stand still. Short handlers hid it (ior-easy-write: 0.4 ms
 * of handler, 2 ms a pull); a frame of ior-hard's batched pieces is ~6 ms
 * of handler, and on 3 x i3en.12xlarge (gh-48976627858) a 1 MiB pull took
 * 10 ms, the largest part of the frame's 23 ms; on hpc6id, whose NIC reads
 * by itself, 3.7 ms.
 *
 * This thread reads the queues of the endpoints whose thread is in a
 * handler with transfers in flight (the completions are flagged on their
 * operations, as when several threads share an endpoint; the owner reaps
 * them when it is back). Opt-in (ROCE_OFI_PROGRESS_THREAD=1): it is a
 * second reader of the endpoint's queue, which on EFA is what several
 * threads per endpoint got wrong (see roce_server_start); with handler
 * threads (ROCE_OFI_HANDLER_THREADS) the endpoint's own thread is rarely
 * in a long handler in the first place. */
static void *progress_main(void *arg) {
    struct roce_server *s = arg;
    pthread_setname_np(pthread_self(), "rt-ofi-prog");
    while (!atomic_load(&s->stopping)) {
        if (!atomic_load(&s->prog_need)) {
            struct timespec ts = {0, 50 * 1000};
            nanosleep(&ts, NULL);
            continue;
        }
        uint64_t t0 = now_ns();
        int n = 0;
        for (int i = 0; i < s->nw; i++)
            if (atomic_load(&s->w[i].stalled)) { int k = ep_drain(s->w[i].e); if (k > 0) n += k; }
        atomic_fetch_add(&s->st_prog_ns, now_ns() - t0);
        if (n) atomic_fetch_add(&s->st_prog_done, (unsigned long long)n);
    }
    return NULL;
}

/* Nothing to take on, requests out with the handler threads or at the drives:
 * a look at the queue, and with nothing there a sleep that a handler
 * thread's finished request ends (handler_main's doorbell). *since: when this began */
static void worker_nap(struct worker *w, uint64_t *since) {
    uint32_t g = __atomic_load_n(&w->doorbell, __ATOMIC_ACQUIRE);
    if (ep_drain(w->e)) { *since = 0; return; }
    pthread_mutex_lock(&w->done_lk);
    int back = w->done != NULL;
    pthread_mutex_unlock(&w->done_lk);
    if (back) { *since = 0; return; }
    uint64_t now = now_ns();
    if (!*since) *since = now;
    long us = (long)((now - *since) / 1000) / 4, top = nap_max_us() / 2;
    struct timespec ts = {0, (us < 20 ? 20 : us > top ? top : us) * 1000};
    __atomic_store_n(&w->napping, 1, __ATOMIC_SEQ_CST);
    syscall(SYS_futex, &w->doorbell, FUTEX_WAIT_PRIVATE, g, &ts, NULL, 0);
    __atomic_store_n(&w->napping, 0, __ATOMIC_SEQ_CST);
}

static void *worker_main(void *arg) {
    struct worker *w = arg;
    pthread_setname_np(pthread_self(), "rt-ofi");
    tl_server_thread = 1;
    pin_to_next_core();
    struct ofi_ep *e = w->e;
    /* this thread's registered reply buffer */
    struct fid_mr *smr = NULL;
    uint64_t key;
    tl_small = aligned_alloc(4096, SMALL_FRAME);
    if (!tl_small || mr_reg(w->d, tl_small, SMALL_FRAME, &smr, &tl_small_desc, &key)) {
        fprintf(stderr, "ofi_transport: worker reply buffer: %s\n", roce_last_error());
        free(tl_small);
        tl_small = NULL;  /* falls back to the endpoint's (only safe alone) */
    }
    const char *ar = getenv("ROCE_OFI_ASYNC_REPLIES");  /* "0": every reply synchronous (as before) */
    struct txring *ring = !(ar && !strcmp(ar, "0")) ? calloc(1, sizeof(*ring)) : NULL;
    if (ring) {
        uint64_t k2;
        ring->buf = aligned_alloc(4096, (size_t)TX_RING * SMALL_FRAME);
        if (!ring->buf || mr_reg(w->d, ring->buf, (size_t)TX_RING * SMALL_FRAME, &ring->mr, &ring->desc, &k2)) {
            fprintf(stderr, "ofi_transport: async reply buffers: %s (replies stay synchronous)\n", roce_last_error());
            free(ring->buf);
            free(ring);
            ring = NULL;
        }
    }
    tl_tx = ring;
    tl_defer_ok = w;
    uint64_t t_nap = 0;
    while (!atomic_load(&w->s->stopping)) {
        tx_reap(w);
        if (tl_nbig) big_reap(w);
        int held = tl_dq_n;
        if (held) defer_reap(w, 0);
        if (tl_dq_n != held) t_nap = 0;  /* they come back: look again soon */
        if (tl_npulls) pulls_reap(w);
        if (atomic_load(&w->noff)) offload_reap(w);
        /* the oldest arrived request nobody has claimed -- unless this
         * thread already has all the payload pulls in flight it may */
        int best = -1;
        fi_addr_t client = FI_ADDR_NOTAVAIL;
        if (tl_npulls < w->s->pull_pipe && (!w->s->off_cap || atomic_load(&w->noff) < w->s->off_cap)) {
            pthread_mutex_lock(&w->pick);
            /* ...whose client has no earlier request still being served */
            for (int i = 0; i < e->nslots; i++)
                if (!w->claimed[i] && __atomic_load_n(&e->slots[i].done, __ATOMIC_ACQUIRE) &&
                    (best < 0 || e->slots[i].seq < e->slots[best].seq)) {
                    fi_addr_t c = slot_client(e, i);
                    if (c != FI_ADDR_NOTAVAIL && busy_has(w, c)) continue;
                    best = i;
                    client = c;
                }
            if (best >= 0) {
                w->claimed[best] = 1;
                if (client != FI_ADDR_NOTAVAIL && w->nbusy < w->busy_cap) w->busy[w->nbusy++] = client;
                else client = FI_ADDR_NOTAVAIL;
            }
            pthread_mutex_unlock(&w->pick);
        }
        if (best < 0 && atomic_load(&w->noff)) {
            /* handlers out on other threads: keep the endpoint moving and
             * look for their replies again shortly */
            worker_nap(w, &t_nap);
            continue;
        }
        if (best < 0 && (tl_npulls || tl_nbig)) {
            /* transfers in flight: progress them (a completion ends the wait) */
            ep_wait(e, 1, -1);
            continue;
        }
        if (best < 0) {
            /* replies held and nothing new: a short poll for a request,
             * then wait for the oldest one's commit -- spinning took the
             * cores the commit and the clients need (2-core host: every
             * fdatasync 3x longer) */
            if (tl_dq_big) {
                /* tier reads, not one commit for all: they end in any order,
                 * each milliseconds of its own. Waiting for the oldest kept
                 * the others' finished replies, and the requests arriving
                 * meanwhile, behind it */
                worker_nap(w, &t_nap);
            } else if (tl_dq_n) {
                if (ep_wait(e, 0, -1) == 0 && tl_dq_n) {
                    struct deferred *d = tl_dq[0];
                    d->ready(d->obj, d->token, 1);
                }
            } else {
                ep_wait(e, 50, -1);
            }
            continue;
        }
        t_nap = 0;
        uint64_t t_pick = now_ns();
        __atomic_add_fetch(&w->st_queue_ns, t_pick - e->slots[best].t_ns, __ATOMIC_RELAXED);
        tl_kept = 0;
        handle_slot(w, best);
        if (client != FI_ADDR_NOTAVAIL && !tl_kept) busy_end(w, client);
        __atomic_add_fetch(&w->st_busy_ns, now_ns() - t_pick, __ATOMIC_RELAXED);
        __atomic_add_fetch(&w->st_reqs, 1, __ATOMIC_RELAXED);
        uint64_t t_r = now_ns();
        int bad = slot_post(e, best);
        __atomic_add_fetch(&w->st_repost_ns, now_ns() - t_r, __ATOMIC_RELAXED);
        pthread_mutex_lock(&w->pick);
        w->claimed[best] = 0;
        pthread_mutex_unlock(&w->pick);
        if (bad) {
            fprintf(stderr, "ofi_transport: cannot repost a receive: %s\n", roce_last_error());
            break;
        }
    }
    {   /* transfers in flight: let them finish (2 s), their requests answered */
        long end = now_ms() + 2000;
        while ((tl_npulls || tl_nbig || atomic_load(&w->noff)) && now_ms() < end) {
            ep_wait(e, 10, -1); pulls_reap(w); offload_reap(w); big_reap(w);
        }
    }
    defer_reap(w, 1);
    tl_defer_ok = NULL;
    if (ring) {  /* let the replies in flight finish before their buffers go */
        long end = now_ms() + 2000;
        while (ring->nbusy && now_ms() < end) { ep_wait(e, 10, -1); tx_reap(w); }
        tl_tx = NULL;
        if (!ring->nbusy) { fi_close(&ring->mr->fid); free(ring->buf); free(ring); }
        /* else leaked on purpose: the NIC may still read them */
    }
    if (smr) fi_close(&smr->fid);
    free(tl_small);
    tl_small = NULL;
    return NULL;
}

static int bind_listen(const char *bind_address, char *bound, size_t bn) {
    char host[256], port[32];
    if (split_hostport(bind_address, host, sizeof(host), port, sizeof(port))) return -1;
    struct addrinfo hints = {.ai_family = AF_INET, .ai_socktype = SOCK_STREAM, .ai_flags = AI_PASSIVE}, *ai = NULL;
    int gr = getaddrinfo(strcmp(host, "0.0.0.0") ? host : NULL, port, &hints, &ai);
    if (gr || !ai) { set_error("resolve %s: %s", bind_address, gai_strerror(gr)); return -1; }
    int s = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    int one = 1;
    setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    if (s < 0 || bind(s, ai->ai_addr, ai->ai_addrlen) || listen(s, 1024)) {
        set_error("bind/listen %s: %s", bind_address, strerror(errno));
        if (s >= 0) close(s);
        freeaddrinfo(ai);
        return -1;
    }
    freeaddrinfo(ai);
    struct sockaddr_in sa;
    socklen_t sl = sizeof(sa);
    getsockname(s, (struct sockaddr *)&sa, &sl);
    snprintf(bound, bn, "%s:%u", host, ntohs(sa.sin_port));
    return s;
}

/* remove the longest-dormant client endpoint from the AV (once no worker
 * holds one of its requests); 0 = one evicted */
static int evict_oldest_dormant(struct roce_server *s) {
    int v = -1;
    for (int i = 0; i < s->nnames; i++)
        if (s->names[i].valid && s->names[i].refs == 0 &&
            (v < 0 || s->names[i].dormant_since < s->names[v].dormant_since)) v = i;
    if (v < 0) return -1;
    fi_addr_t a = s->names[v].addr;
    pthread_mutex_lock(&s->av_lk);
    struct aent *x = &s->ae[a];
    x->live = 0;
    x->owed++;
    if (!x->busy) for (; x->owed; x->owed--) av_rem(s, &a);
    pthread_mutex_unlock(&s->av_lk);
    s->names[v].valid = 0;
    s->ndormant--;
    return 0;
}

/* insert (or reference) a client endpoint name in the server AV */
static int name_ref(struct roce_server *s, const uint8_t *name, size_t len, fi_addr_t *out) {
    for (int i = 0; i < s->nnames; i++)
        if (s->names[i].valid && s->names[i].len == len && !memcmp(s->names[i].name, name, len)) {
            if (s->names[i].refs++ == 0) {  /* dormant: live again, in a new epoch */
                s->ndormant--;
                pthread_mutex_lock(&s->av_lk);
                s->ae[s->names[i].addr].epoch++;
                s->ae[s->names[i].addr].live = 1;
                pthread_mutex_unlock(&s->av_lk);
            }
            *out = s->names[i].addr;
            return 0;
        }
    static int dormant_max = -1;
    if (dormant_max < 0) dormant_max = (int)env_u32("ROCE_OFI_DORMANT_MAX", 4096);
    while (s->ndormant > dormant_max && evict_oldest_dormant(s) == 0) {}
    fi_addr_t a;
    pthread_mutex_lock(&s->av_lk);
    int rc = av_ins(s, name, &a);
    for (int tries = 0; rc != 1 && tries < 64 && s->ndormant > 0; tries++) {  /* AV full: make room */
        pthread_mutex_unlock(&s->av_lk);
        if (evict_oldest_dormant(s)) { pthread_mutex_lock(&s->av_lk); break; }
        pthread_mutex_lock(&s->av_lk);
        rc = av_ins(s, name, &a);
    }
    if (rc == 1 && a >= s->nae) {
        size_t nn = s->nae ? s->nae : 256;
        while (nn <= a) nn *= 2;
        struct aent *na = realloc(s->ae, nn * sizeof(*na));
        if (!na) { av_rem(s, &a); pthread_mutex_unlock(&s->av_lk); return -1; }
        memset(na + s->nae, 0, (nn - s->nae) * sizeof(*na));
        s->ae = na;
        s->nae = nn;
    }
    if (rc == 1) { s->ae[a].epoch++; s->ae[a].live = 1; }
    pthread_mutex_unlock(&s->av_lk);
    if (rc != 1) { set_error("fi_av_insert(client): %d", rc); return -1; }
    int slot = -1;
    for (int i = 0; i < s->nnames; i++) if (!s->names[i].valid) { slot = i; break; }
    if (slot < 0) {
        if (s->nnames == s->cnames) {
            int nc = s->cnames ? s->cnames * 2 : 64;
            struct name_ent *nn = realloc(s->names, (size_t)nc * sizeof(*nn));
            if (!nn) return -1;
            s->names = nn;
            s->cnames = nc;
        }
        slot = s->nnames++;
    }
    memcpy(s->names[slot].name, name, len);
    s->names[slot].len = len;
    s->names[slot].addr = a;
    s->names[slot].refs = 1;
    s->names[slot].valid = 1;
    *out = a;
    return 0;
}
static void name_unref(struct roce_server *s, fi_addr_t a) {
    for (int i = 0; i < s->nnames; i++)
        if (s->names[i].valid && s->names[i].refs > 0 && s->names[i].addr == a) {
            if (--s->names[i].refs == 0) {
                /* dormant: no more requests admitted, the AV entry (and EFA's
                 * per-peer state) kept for the endpoint's next connection */
                s->names[i].dormant_since = now_ms();
                s->ndormant++;
                pthread_mutex_lock(&s->av_lk);
                s->ae[a].live = 0;
                pthread_mutex_unlock(&s->av_lk);
            }
            return;
        }
}

/* one bootstrap message on conn ci; -1 = drop the connection */
static int boot_message(struct roce_server *s, struct sconn *sc) {
    uint32_t hdr[2];
    if (read_all(sc->sock, hdr, 8, 5000) || hdr[0] != HS_MAGIC || hdr[1] == 0 || hdr[1] > MAX_CEPS) return -1;
    uint32_t n = hdr[1];
    fi_addr_t addrs[MAX_CEPS];
    for (uint32_t i = 0; i < n; i++) {
        uint32_t len;
        uint8_t name[256];
        if (read_all(sc->sock, &len, 4, 5000) || len > sizeof(name) || read_all(sc->sock, name, len, 5000)) return -1;
        if (name_ref(s, name, len, &addrs[i])) return -1;
        {   /* the client is on this host when its bootstrap socket comes from one of ours */
            struct sockaddr_storage pa, la;
            socklen_t pl = sizeof(pa), ll = sizeof(la);
            int loc = 0;
            if (!getpeername(sc->sock, (struct sockaddr *)&pa, &pl) && !getsockname(sc->sock, (struct sockaddr *)&la, &ll) &&
                pa.ss_family == AF_INET && la.ss_family == AF_INET) {
                uint32_t pi = ((struct sockaddr_in *)&pa)->sin_addr.s_addr, li = ((struct sockaddr_in *)&la)->sin_addr.s_addr;
                loc = pi == li || (ntohl(pi) >> 24) == 127;
            }
            pthread_mutex_lock(&s->av_lk);
            if (addrs[i] < s->nae) s->ae[addrs[i]].local = loc;
            pthread_mutex_unlock(&s->av_lk);
        }
        fi_addr_t *na = realloc(sc->addrs, (size_t)(sc->naddrs + 1) * sizeof(*na));
        if (!na) return -1;
        sc->addrs = na;
        sc->addrs[sc->naddrs++] = addrs[i];
    }
    /* this connection's server endpoint: round robin over the workers,
     * chosen once per connection */
    if (sc->w < 0) sc->w = (int)(s->rr++ % (uint32_t)s->nw);
    struct ofi_ep *e = s->w[sc->w].e;
    uint32_t rh[3] = {HS_MAGIC, 0, (uint32_t)e->namelen};
    uint8_t out[16 + 256 + MAX_CEPS * 8];
    size_t o = 0;
    memcpy(out, rh, 12); o = 12;
    memcpy(out + o, e->name, e->namelen); o += e->namelen;
    pthread_mutex_lock(&s->av_lk);
    for (uint32_t i = 0; i < n; i++) {
        uint64_t a = (uint64_t)s->ae[addrs[i]].epoch << 32 | (uint64_t)addrs[i];
        memcpy(out + o, &a, 8);
        o += 8;
    }
    pthread_mutex_unlock(&s->av_lk);
    return write_all(sc->sock, out, o);
}

static void drop_conn(struct roce_server *s, int i) {
    struct sconn *sc = &s->conns[i];
    for (int k = 0; k < sc->naddrs; k++) name_unref(s, sc->addrs[k]);
    free(sc->addrs);
    close(sc->sock);
    s->conns[i] = s->conns[--s->nconns];
}

static void *boot_main(void *arg) {
    struct roce_server *s = arg;
    pthread_setname_np(pthread_self(), "rt-ofi-boot");
    /* every bootstrap connection is a descriptor: as many as the process
     * may open (raised to its hard limit), less a margin for the rest */
    struct rlimit rl;
    uint32_t fds = 4096;
    if (getrlimit(RLIMIT_NOFILE, &rl) == 0 && rl.rlim_cur != RLIM_INFINITY)
        fds = rl.rlim_cur > 1024 + 256 ? (uint32_t)(rl.rlim_cur - 256) : 768;
    uint32_t max_conns = env_u32("ROCE_SERVER_MAX_CONNS", fds > 65536 ? 65536 : fds);
    int full_said = 0;
    while (!atomic_load(&s->stopping)) {
        int n = s->nconns;
        struct pollfd *pf = calloc((size_t)n + 1, sizeof(*pf));
        if (!pf) break;
        /* at the limit, stop accepting: new clients wait in the listen
         * backlog (as with the RC transport's gate) instead of being closed
         * -- closing them failed IO500's mdtest-hard with "peer closed the
         * connection" on EFA, 2026-10-23 */
        int full = (uint32_t)n >= max_conns;
        if (full && !full_said) {
            fprintf(stderr, "ofi_transport: %s: %u bootstrap connections (ROCE_SERVER_MAX_CONNS): new clients wait\n",
                    s->bound, max_conns);
            full_said = 1;
        }
        pf[0].fd = full ? -1 : s->lsock;
        pf[0].events = POLLIN;
        for (int i = 0; i < n; i++) { pf[i + 1].fd = s->conns[i].sock; pf[i + 1].events = POLLIN; }
        int pr = poll(pf, (nfds_t)n + 1, 100);
        if (pr > 0) {
            for (int i = n - 1; i >= 0; i--) {
                if (!pf[i + 1].revents) continue;
                char c;
                ssize_t r = recv(s->conns[i].sock, &c, 1, MSG_PEEK | MSG_DONTWAIT);
                /* EOF or a real error: the client is gone; a spurious wake-up
                 * (EAGAIN) is not a reason to drop a live client */
                if (r < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) continue;
                if (r < 0 || (pf[i + 1].revents & (POLLERR | POLLNVAL))) {
                    static atomic_int said_err;
                    if (atomic_fetch_add(&said_err, 1) < 20)
                        fprintf(stderr, "ofi_transport: %s: client connection dropped: %s (revents 0x%x)\n", s->bound,
                                r < 0 ? strerror(errno) : "socket error", pf[i + 1].revents);
                }
                if (r <= 0) { drop_conn(s, i); continue; }
                if (boot_message(s, &s->conns[i])) {
                    static atomic_int said;
                    if (atomic_fetch_add(&said, 1) < 20)
                        fprintf(stderr, "ofi_transport: %s: bootstrap from a client failed (%s): its connection is "
                                "closed\n", s->bound, roce_last_error());
                    drop_conn(s, i);
                }
            }
            if (pf[0].revents & POLLIN) {
                int cs = accept4(s->lsock, NULL, NULL, SOCK_CLOEXEC);
                if (cs < 0 && (errno == EMFILE || errno == ENFILE)) {
                    static int said;
                    if (!said++) fprintf(stderr, "ofi_transport: %s: accept: %s (open-file limit): clients wait\n",
                                         s->bound, strerror(errno));
                    usleep(10000);
                }
                if (cs >= 0) {
                    int one = 1;
                    setsockopt(cs, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
                    {
                        if (s->nconns == s->cconns) {
                            int nc = s->cconns ? s->cconns * 2 : 64;
                            struct sconn *ncs = realloc(s->conns, (size_t)nc * sizeof(*ncs));
                            if (ncs) { s->conns = ncs; s->cconns = nc; }
                        }
                        if (s->nconns < s->cconns) s->conns[s->nconns++] = (struct sconn){cs, NULL, 0, -1};
                        else close(cs);
                    }
                }
            }
        }
        free(pf);
    }
    return NULL;
}

/* a server holds a descriptor per client connection: the soft open-file
 * limit (1024 under ssh) is raised to the hard one */
static void raise_nofile(void) {
    struct rlimit rl;
    if (getrlimit(RLIMIT_NOFILE, &rl) == 0 && rl.rlim_cur < rl.rlim_max) {
        rl.rlim_cur = rl.rlim_max == RLIM_INFINITY ? 1048576 : rl.rlim_max;
        setrlimit(RLIMIT_NOFILE, &rl);
    }
}

roce_server_t *roce_server_start(const char *bind_address, roce_request_handler handler, void *user_data,
                                 size_t max_frame_bytes) {
    raise_nofile();
    struct roce_server *s = calloc(1, sizeof(*s));
    if (!s) { set_error("out of memory"); return NULL; }
    s->handler = handler;
    s->user = user_data;
    s->max_frame = max_frame_bytes;
    s->lsock = -1;
    pthread_mutex_init(&s->av_lk, NULL);
    char host[256], port[32];
    if (split_hostport(bind_address, host, sizeof(host), port, sizeof(port))) goto fail;
    char src[64];
    const char *src_ip = strcmp(host, "0.0.0.0") ? host : (local_ip_for("8.8.8.8", src, sizeof(src)) ? NULL : src);
    s->d = dom_get(src_ip, server_rail());
    if (!s->d) goto fail;
    if (roce_transport_rails() > 1)
        fprintf(stderr, "ofi_transport: %s serves on rail %d of %d (%s)\n", bind_address, s->d->rail,
                roce_transport_rails(), s->d->name);
    struct fi_av_attr av_attr = {.type = FI_AV_TABLE, .count = env_u32("ROCE_OFI_AV_SIZE", 16384)};
    int rc = fi_av_open(s->d->domain, &av_attr, &s->av, NULL);
    if (rc) { set_fi_error("fi_av_open", rc); goto fail; }
    s->ds[0] = s->d;
    s->avs[0] = s->av;
    s->nd = 1;
    s->lsock = bind_listen(bind_address, s->bound, sizeof(s->bound));
    if (s->lsock < 0) goto fail;
    long ncpu = sysconf(_SC_NPROCESSORS_ONLN);
    cpu_set_t allowed;
    if (sched_getaffinity(0, sizeof(allowed), &allowed) == 0) ncpu = CPU_COUNT(&allowed);
    /* one endpoint (= one queue pair, one worker thread) per 4 cores, 2..16:
     * EFA has a few hundred QPs per device for ALL processes on the host
     * (several servers + every client rank), so one per core ran out */
    uint32_t k = env_u32("ROCE_OFI_SERVER_EPS", ncpu < 8 ? 2 : (ncpu > 64 ? 16 : (uint32_t)(ncpu / 4)));
    uint32_t depth = env_u32("ROCE_OFI_RX_DEPTH", RX_DEPTH_DEFAULT);
    {
        uint32_t nd = env_u32("ROCE_OFI_SERVER_DOMAINS", 1);
        if (nd > k) nd = k;
        if (nd > SRV_DOMS_MAX) nd = SRV_DOMS_MAX;
        for (uint32_t j = 1; j < nd; j++) {
            /* instances are numbered per server: no two servers of a process share one */
            static atomic_int next_inst = 1;
            struct ofi_dom *d = dom_get_inst(src_ip, s->d->rail, atomic_fetch_add(&next_inst, 1));
            if (!d || fi_av_open(d->domain, &av_attr, &s->avs[j], NULL)) {
                fprintf(stderr, "ofi_transport: %s: %d of %u domains (%s): serving with those\n", bind_address, s->nd, nd,
                        roce_last_error());
                break;
            }
            s->ds[j] = d;
            s->nd++;
        }
        if (s->nd > 1) fprintf(stderr, "ofi_transport: %s: %u endpoints over %d domains\n", bind_address, k, s->nd);
    }
    /* threads per endpoint: 1 unless ROCE_OFI_SERVER_THREADS says more.
     * Several threads sharing an EFA endpoint broke on i3en (2026-10-25):
     * a 300 KB PUT was answered twice (ERROR, then PUT_OK) and the transport
     * checks ran 5x slower -- correct on libfabric's tcp provider, not yet
     * on EFA, so opt-in until it is. Known cause of the reordering: threads
     * reading the shared completion queue at once can mark a client's later
     * request arrived before its earlier one, and w->busy then keeps the
     * wrong one waiting (tests/test_ofi_order.py checks one thread) */
    uint32_t per = env_u32("ROCE_OFI_SERVER_THREADS", 1);
    if (per < 1) per = 1;
    s->w = calloc(k, sizeof(*s->w));
    if (!s->w) goto fail;
    /* per thread: payload pulls in flight (ROCE_OFI_PULL_PIPELINE, 1 = wait
     * for each), large replies in flight (ROCE_OFI_BIG_REPLIES, 0 = wait).
     * Each holds a frame of the pool, next to the 2 a thread used before --
     * a pool capped below that (ROCE_BUFPOOL_MAX) gets fewer in flight. */
    uint32_t pipe = env_u32("ROCE_OFI_PULL_PIPELINE", 4), big = 4, dbig = k < 16 ? 128 / k : 8;
    const char *bg = getenv("ROCE_OFI_BIG_REPLIES");
    if (bg && *bg) big = (uint32_t)(atoi(bg) < 0 ? 0 : atoi(bg));
    const char *db = getenv("ROCE_OFI_DEFER_BIG");
    if (db && *db) dbig = (uint32_t)(atoi(db) < 0 ? 0 : atoi(db));
    /* tier reads held per endpoint: 128 a server, or the drives are not kept
     * busy whatever the clients ask for (4 endpoints x 8: 12 drives at 88%) */
    if (dbig > (db && *db ? 64 : 32)) dbig = db && *db ? 64 : 32;
    if (pipe < 1) pipe = 1;
    if (pipe > PULL_PIPE_MAX) pipe = PULL_PIPE_MAX;
    if (big > BIG_TX_MAX) big = BIG_TX_MAX;
    /* what the handler threads hold: their share per endpoint, as much again
     * queued behind it (more would only wait there, holding a frame) */
    uint32_t nh = env_u32("ROCE_OFI_HANDLER_THREADS", 0), off = 0;
    if (nh > 256) nh = 256;
    if (nh) off = 2 * ((nh + k - 1) / k) + 2;
    s->off_cap = (int)off;
    /* a pool per domain (its frames are registered there), for that domain's endpoints */
    uint32_t kd = (k + (uint32_t)s->nd - 1) / (uint32_t)s->nd;
    struct bufpool *pools[SRV_DOMS_MAX] = {0};
    for (int j = 0; j < s->nd; j++) {
        pools[j] = pool_for(s->ds[j], max_frame_bytes + 4096, POOL_SERVER, (2 + pipe + big + dbig) * kd * per + off * kd + 8);
        if (!pools[j]) goto fail;
    }
    struct bufpool *pool = pools[0];
    while ((2 + pipe + big + dbig) * kd * per + 8 > pool->max && (pipe > 1 || big > 0 || dbig > 0)) {
        if (dbig > 0) dbig--;
        else if (big > 0) big--;
        else pipe--;
    }
    s->pull_pipe = (int)pipe;
    s->big_tx = (int)big;
    s->defer_big = (int)dbig;
    {
        const char *pt = getenv("ROCE_OFI_PROGRESS_THREAD");
        s->prog_on = pt && !strcmp(pt, "1");
        if (s->pull_pipe <= 1 && s->big_tx <= 0) s->prog_on = 0;   /* nothing is in flight during a handler */
    }
    for (uint32_t i = 0; i < k; i++) {
        struct worker *w = &s->w[i];
        w->s = s;
        w->d = s->ds[i % (uint32_t)s->nd];
        w->pool = pools[i % (uint32_t)s->nd];
        w->e = ep_create(w->d, s->avs[i % (uint32_t)s->nd]);
        if (!w->e) {
            /* out of queue pairs (EFA: shared by every process on the host):
             * serve with the endpoints we have rather than not at all */
            if (s->nw > 0) {
                fprintf(stderr, "ofi_transport: %s: %u of %u endpoints (%s): serving with those\n", bind_address,
                        s->nw, k, roce_last_error());
                break;
            }
            goto fail;
        }
        s->nw++;
        w->st_t0 = now_ns();
        struct ofi_ep *e = w->e;
        pthread_mutex_init(&w->pick, NULL);
        pthread_mutex_init(&w->done_lk, NULL);
        w->nthreads = (int)per;
        w->threads = calloc(per, sizeof(*w->threads));
        w->claimed = calloc(depth, 1);
        w->busy_cap = depth;  /* at most one per claimed slot */
        w->busy = calloc((size_t)depth, sizeof(*w->busy));
        if (!w->threads || !w->claimed || !w->busy) { set_error("out of memory"); goto fail; }
        e->nslots = (int)depth;
        e->slots = calloc(depth, sizeof(*e->slots));
        e->slab = mmap(NULL, (size_t)depth * SMALL_FRAME, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (!e->slots || e->slab == MAP_FAILED) { e->slab = NULL; set_error("out of memory"); goto fail; }
        uint64_t key;
        if (mr_reg(w->d, e->slab, (size_t)depth * SMALL_FRAME, &e->slab_mr, &e->slab_desc, &key)) goto fail;
        for (int j = 0; j < e->nslots; j++)
            if (slot_post(e, j)) goto fail;
    }
    for (int i = 0; i < s->nw; i++)
        for (int t = 0; t < s->w[i].nthreads; t++)
            if (pthread_create(&s->w[i].threads[t], NULL, worker_main, &s->w[i])) {
                set_error("pthread_create failed");
                goto fail_threads;
            }
    if (pthread_create(&s->boot, NULL, boot_main, s)) { set_error("pthread_create failed"); goto fail_threads; }
    {
        pthread_mutex_init(&s->hq_lk, NULL);
        pthread_cond_init(&s->hq_cv, NULL);
        s->hthreads = nh ? calloc(nh, sizeof(*s->hthreads)) : NULL;
        for (uint32_t i = 0; s->hthreads && i < nh; i++) {
            if (pthread_create(&s->hthreads[i], NULL, handler_main, s)) break;
            s->nh++;
        }
    }
    if (s->prog_on && pthread_create(&s->prog, NULL, progress_main, s)) {
        fprintf(stderr, "ofi_transport: no progress thread (pthread_create): transfers wait for their thread's handler\n");
        s->prog_on = 0;
    }
    return s;
fail_threads:
    atomic_store(&s->stopping, 1);
    for (int i = 0; i < s->nw; i++)
        for (int t = 0; t < s->w[i].nthreads; t++) if (s->w[i].threads[t]) pthread_join(s->w[i].threads[t], NULL);
fail:
    if (s->lsock >= 0) close(s->lsock);
    for (int i = 0; i < s->nw; i++) ep_destroy(s->w[i].e);
    free(s->w);
    for (int j = 1; j < s->nd; j++) if (s->avs[j]) fi_close(&s->avs[j]->fid);
    if (s->av) fi_close(&s->av->fid);
    free(s);
    return NULL;
}

size_t roce_server_stats_json(roce_server_t *s, char *out, size_t out_len) {
    uint64_t r = 0, q = 0, b = 0, tw = 0, as = 0, rf = 0, df = 0, dff = 0, up = 0, ad = 0, hd = 0, sd = 0, rp = 0, rmin = UINT64_MAX, rmax = 0;
    uint64_t pn[2] = {0, 0}, pns[2] = {0, 0}, pb[2] = {0, 0}, ppm = 0, bga = 0;
    int threads = 0;
    uint64_t now = now_ns();
    for (int i = 0; i < s->nw; i++) {
        struct worker *w = &s->w[i];
        uint64_t rw = __atomic_load_n(&w->st_reqs, __ATOMIC_RELAXED);
        r += rw;
        if (rw < rmin) rmin = rw;
        if (rw > rmax) rmax = rw;
        ad += __atomic_load_n(&w->st_admit_ns, __ATOMIC_RELAXED);
        hd += __atomic_load_n(&w->st_handler_ns, __ATOMIC_RELAXED);
        sd += __atomic_load_n(&w->st_send_ns, __ATOMIC_RELAXED);
        rp += __atomic_load_n(&w->st_repost_ns, __ATOMIC_RELAXED);
        for (int k = 0; k < 2; k++) {
            pn[k] += __atomic_load_n(&w->st_pull_n[k], __ATOMIC_RELAXED);
            pns[k] += __atomic_load_n(&w->st_pull_ns[k], __ATOMIC_RELAXED);
            if (k == 0) {
                uint64_t m = __atomic_load_n(&w->st_pull_pipe_max, __ATOMIC_RELAXED);
                if (m > ppm) ppm = m;
                bga += __atomic_load_n(&w->st_big_async, __ATOMIC_RELAXED);
            }
            pb[k] += __atomic_load_n(&w->st_pull_bytes[k], __ATOMIC_RELAXED);
        }
        q += __atomic_load_n(&w->st_queue_ns, __ATOMIC_RELAXED);
        b += __atomic_load_n(&w->st_busy_ns, __ATOMIC_RELAXED);
        tw += __atomic_load_n(&w->st_txwait_ns, __ATOMIC_RELAXED);
        as += __atomic_load_n(&w->st_async, __ATOMIC_RELAXED);
        rf += __atomic_load_n(&w->st_ring_full, __ATOMIC_RELAXED);
        df += __atomic_load_n(&w->st_deferred, __ATOMIC_RELAXED);
        dff += __atomic_load_n(&w->st_defer_full, __ATOMIC_RELAXED);
        up += (now - w->st_t0) * (uint64_t)w->nthreads;
        threads += w->nthreads;
    }
    int n = snprintf(out, out_len,
                     "\"endpoints\": %d, \"threads\": %d, \"reqs\": %llu, \"queue_ns\": %llu, \"busy_ns\": %llu, "
                     "\"reply_wait_ns\": %llu, \"async_replies\": %llu, \"reply_ring_full\": %llu, \"thread_ns\": %llu, "
                     "\"admit_ns\": %llu, \"handler_ns\": %llu, \"send_ns\": %llu, \"repost_ns\": %llu, "
                     "\"ep_reqs_min\": %llu, \"ep_reqs_max\": %llu, "
                     "\"pull_local_n\": %llu, \"pull_local_ns\": %llu, \"pull_local_bytes\": %llu, "
                     "\"pull_remote_n\": %llu, \"pull_remote_ns\": %llu, \"pull_remote_bytes\": %llu, "
                     "\"deferred_replies\": %llu, \"defer_full\": %llu, "
                     "\"pull_pipeline\": %d, \"pull_pipeline_max\": %llu, \"big_replies\": %d, \"big_replies_async\": %llu, "
                     "\"progress_thread\": %d, \"progress_ns\": %llu, \"progress_completions\": %llu, "
                     "\"handler_threads\": %d, \"offloaded\": %llu, \"offload_queue_ns\": %llu, "
                     "\"pool_registrations_refused\": %llu, \"huge_pages\": %d, \"huge_free_mib_at_start\": %lld, "
                     "\"mr_registrations\": %llu, \"emulated_read\": %d, "
                     "\"replies_small\": %llu, \"replies_small_bytes\": %llu, \"replies_mid\": %llu, \"replies_mid_bytes\": %llu, "
                     "\"replies_large\": %llu, \"replies_large_bytes\": %llu, \"replies_copied_bytes\": %llu",
                     s->nw, threads, (unsigned long long)r, (unsigned long long)q, (unsigned long long)b,
                     (unsigned long long)tw, (unsigned long long)as, (unsigned long long)rf, (unsigned long long)up,
                     (unsigned long long)ad, (unsigned long long)hd, (unsigned long long)sd, (unsigned long long)rp,
                     (unsigned long long)(s->nw ? rmin : 0), (unsigned long long)rmax,
                     (unsigned long long)pn[0], (unsigned long long)pns[0], (unsigned long long)pb[0],
                     (unsigned long long)pn[1], (unsigned long long)pns[1], (unsigned long long)pb[1],
                     (unsigned long long)df, (unsigned long long)dff,
                     s->pull_pipe, (unsigned long long)ppm, s->big_tx, (unsigned long long)bga,
                     s->prog_on, (unsigned long long)atomic_load(&s->st_prog_ns), (unsigned long long)atomic_load(&s->st_prog_done),
                     s->nh, (unsigned long long)atomic_load(&s->st_off), (unsigned long long)atomic_load(&s->st_off_queue_ns),
                     (unsigned long long)atomic_load(&g_pool_refusals), g_huge_state, g_huge_free_mib,
                     (unsigned long long)atomic_load(&g_mr_regs), atomic_load(&g_emulated_read),
                     (unsigned long long)atomic_load(&g_rep_n[0]), (unsigned long long)atomic_load(&g_rep_bytes[0]),
                     (unsigned long long)atomic_load(&g_rep_n[1]), (unsigned long long)atomic_load(&g_rep_bytes[1]),
                     (unsigned long long)atomic_load(&g_rep_n[2]), (unsigned long long)atomic_load(&g_rep_bytes[2]),
                     (unsigned long long)atomic_load(&g_rep_copied));
    return n > 0 && (size_t)n < out_len ? (size_t)n : 0;
}

int roce_server_local_address(roce_server_t *s, char *out, size_t out_len) {
    if ((size_t)snprintf(out, out_len, "%s", s->bound) >= out_len) { set_error("buffer too small"); return -1; }
    return 0;
}

int roce_server_mem_rkey(struct roce_server *s, roce_mem_t *mem, uint32_t *rkey) {
    void *desc;
    /* a key is one domain's, and a client's endpoint may be on any of the
     * server's: no memory of the server is read directly then */
    if (s->nd > 1) { set_error("no remote key with ROCE_OFI_SERVER_DOMAINS > 1"); return -1; }
    return mem_keys(mem, s->d, &desc, rkey);
}
uint64_t roce_server_mem_addr(struct roce_server *s, roce_mem_t *mem, const void *va) {
    return raddr_of(s->d, mem->addr, va);
}

void roce_server_stop(roce_server_t *s) {
    if (!s) return;
    atomic_store(&s->stopping, 1);
    /* workers finish the request at hand (each wait is bounded) */
    pthread_join(s->boot, NULL);
    if (s->prog_on) pthread_join(s->prog, NULL);
    for (int i = 0; i < s->nw; i++)
        for (int t = 0; t < s->w[i].nthreads; t++) pthread_join(s->w[i].threads[t], NULL);
    pthread_mutex_lock(&s->hq_lk);
    pthread_cond_broadcast(&s->hq_cv);
    pthread_mutex_unlock(&s->hq_lk);
    for (int i = 0; i < s->nh; i++) pthread_join(s->hthreads[i], NULL);
    close(s->lsock);
    s->lsock = -1;
    for (int i = s->nconns - 1; i >= 0; i--) drop_conn(s, i);
    /* endpoints, the AV and the store stay: like the RC transport, the
     * server lives for the process; closing the endpoints here would race
     * a provider progress thread for nothing */
}

/* Queue pairs connected by hand (roce_transport.h): RC verbs only -- an
 * exiom memory server speaks RoCEv2, which libfabric's reliable datagrams
 * (EFA SRD) do not reach. */
struct roce_raw_qp { int unused; };
roce_raw_qp_t *roce_raw_qp_create(const char *local_ip, roce_raw_attr_t *local) {
    (void)local_ip; (void)local;
    set_error("queue pairs connected by hand need the verbs backend (RoCE)");
    return NULL;
}
int roce_raw_qp_connect(roce_raw_qp_t *qp, const roce_raw_attr_t *remote, int initiator, uint32_t mtu) {
    (void)qp; (void)remote; (void)initiator; (void)mtu;
    set_error("queue pairs connected by hand need the verbs backend (RoCE)");
    return -1;
}
int roce_raw_qp_rdma(roce_raw_qp_t *qp, int write, const roce_read_t *ops, int n, int timeout_ms) {
    (void)qp; (void)write; (void)ops; (void)n; (void)timeout_ms;
    set_error("queue pairs connected by hand need the verbs backend (RoCE)");
    return -1;
}
int roce_raw_qp_mem_rkey(roce_raw_qp_t *qp, roce_mem_t *mem, uint32_t *rkey) {
    (void)qp; (void)mem; (void)rkey;
    set_error("queue pairs connected by hand need the verbs backend (RoCE)");
    return -1;
}
void roce_raw_qp_destroy(roce_raw_qp_t *qp) { (void)qp; }
