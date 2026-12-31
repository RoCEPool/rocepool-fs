/* rocepool_fs.c -- the native client's file-system core, shared by the
 * kernel FUSE daemon (rocepool_fuse.c) and the interception library
 * (rocepool_intercept.c): MDT/OST operations, the TTL attribute cache,
 * layout, Data-on-MDT, striped reads/writes with the stripe cache,
 * buffered write handles. Same wire formats and layout rules as the Python
 * client (fs/posix_api.py), so files written by one are read by the other.
 * No kernel interface here: the callers map FUSE requests or libc calls
 * onto rpfs_* / fs_* calls.
 */
#define _GNU_SOURCE
#include "rocepool_fs.h"

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>
#define CAS_MAX_ATTEMPTS 1000
#define DIRTY_CAP_DEFAULT_MIB 16  /* buffered writes per open file before a flush (env ROCEPOOL_DIRTY_CAP_MIB) */
size_t g_dirty_cap = (size_t)DIRTY_CAP_DEFAULT_MIB << 20;
/* env ROCEPOOL_WRITE_BEHIND=1: a full buffer is sent by a background thread.
 * Off by default: measured no faster for IOR, whose writes are only copies
 * into the buffer -- the writer is back waiting on the batch at once, so the
 * in-flight requests (cfg.io_threads) decide, not the overlap */
int g_write_behind = 0;

/* ---------------------------------------------------------------- utils */
void die(const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    vfprintf(stderr, fmt, ap);
    va_end(ap);
    fputc('\n', stderr);
    exit(2);
}

double mono_s(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec + ts.tv_nsec / 1e9;
}

double wall_s(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return ts.tv_sec + ts.tv_nsec / 1e9;
}

void *xmalloc(size_t n) {
    void *p = malloc(n ? n : 1);
    if (!p) die("out of memory (%zu bytes)", n);
    return p;
}

void *xrealloc(void *old, size_t n) {
    void *p = realloc(old, n ? n : 1);
    if (!p) die("out of memory (%zu bytes)", n);
    return p;
}

char *xstrdup(const char *s) {
    char *p = strdup(s);
    if (!p) die("out of memory");
    return p;
}

/* ---------------------------------------------------------------- config */
rpfs_cfg_t cfg = {.attr_ttl = 3.0, .threads = 16, .io_threads = 32, .stripe_size = 1u << 20, .kernel_cache_s = 1,
                  .direct_read = 1,
         .readahead = -1, .inline_ok = 1, .dir_stripe = 1, .uring = 0, .uring_entries = 8};

/* ---------------------------------------------------------------- RPC / OST
 * The pooled RPC layer and the OST operations live in rocepool_client.c
 * (shared with the KV library, rocepool_kv.c). */
#define rpc rp_rpc
#define ost_put rp_ost_put
#define ost_get rp_ost_get
#define ost_stat_version rp_ost_stat_version
#define ost_delete rp_ost_delete
#define peer_init rp_peer_init
#define OP_MDT RP_MDT
#define OP_MDT_OK RP_MDT_OK
#define OP_ERROR RP_ERROR

peer_t g_mdts[MAX_PEERS], g_osts[MAX_PEERS];

/* ---------------------------------------------------------------- MDT commit
 * As Lustre's clients do: with ROCEPOOL_MDT_ASYNC=1 every MDT request is
 * flagged RP_RQF_ASYNC and the MDT answers RP_MDT_OK_TX -- its epoch (one
 * per server life), the change's transno, how far its log is committed.
 * A file's create or unlink is answered before its log record is durable;
 * this process keeps a copy of each such request until a later reply
 * says it is committed. When the MDT restarts it first spends a recovery
 * window collecting what clients replay (it answers RECOVERING to
 * everything else); this process then sends what it kept, in transno
 * order, and retries. Data never goes this way: a write into an entry, a
 * size, a spill -- and so a close of a file that was written -- is
 * replied to only once durable, and the log's order makes the file's
 * create durable with it. rpfs_commit (fsync, rmdir, exit) is a barrier. */
typedef struct { uint64_t epoch, transno; char *key; uint8_t *val; uint32_t vl; int replayed; } pend_t;
static struct mdt_track {
    pthread_mutex_t lk;
    uint64_t epoch;
    pend_t *p;
    size_t n, cap;
} g_mt[MAX_PEERS];
static pthread_once_t g_mt_once = PTHREAD_ONCE_INIT;
static void *mt_pinger(void *arg);
static void mt_init(void) {
    for (int i = 0; i < MAX_PEERS; i++) pthread_mutex_init(&g_mt[i].lk, NULL);
    /* like Lustre's pinger: an MDT this process has changes pending on
     * hears from it twice a second -- a barrier, which commits them, or
     * after a restart meets the recovery and replays them, whether or not
     * the program sends that MDT anything (the window is 10 s) */
    pthread_t t;
    pthread_attr_t at;
    pthread_attr_init(&at);
    pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
    if (pthread_create(&t, &at, mt_pinger, NULL)) fprintf(stderr, "rocepool: no MDT pinger thread\n");
    pthread_attr_destroy(&at);
}
static _Atomic unsigned long long g_mt_lost, g_mt_replayed;

static void pend_free(pend_t *e) { free(e->key); free(e->val); }

/* a TX reply: forget what it says is committed, keep this change if not */
static void mt_note(struct mdt_track *t, const uint8_t *v, const char *key, const void *v1, size_t n1,
                    const void *v2, size_t n2) {
    uint64_t ep, tn, cm;
    memcpy(&ep, v, 8);
    memcpy(&tn, v + 8, 8);
    memcpy(&cm, v + 16, 8);
    pthread_mutex_lock(&t->lk);
    size_t k = 0;
    for (size_t i = 0; i < t->n; i++) {
        pend_t *e = &t->p[i];
        int drop = e->epoch == ep ? e->transno <= cm : 1;  /* an earlier life: replayed, or lost */
        if (drop && e->epoch != ep && !e->replayed) {
            static _Atomic int said;
            if (atomic_fetch_add(&said, 1) < 5)
                fprintf(stderr, "rocepool: an MDT restarted and ended its recovery before this process replayed "
                                "to it: an uncommitted change is lost\n");
            atomic_fetch_add(&g_mt_lost, 1);
        }
        if (drop) pend_free(e);
        else t->p[k++] = *e;
    }
    t->n = k;
    t->epoch = ep;
    if (tn > cm) {
        if (t->n == t->cap) {
            size_t nc = t->cap ? 2 * t->cap : 256;
            pend_t *np = realloc(t->p, nc * sizeof(*np));
            if (!np) die("out of memory");
            t->p = np;
            t->cap = nc;
        }
        pend_t *e = &t->p[t->n++];
        e->epoch = ep;
        e->transno = tn;
        e->key = xstrdup(key);
        e->vl = (uint32_t)(n1 + n2);
        e->val = xmalloc(e->vl ? e->vl : 1);
        if (n1) memcpy(e->val, v1, n1);
        if (n2) memcpy(e->val + n1, v2, n2);
        e->replayed = 0;
    }
    pthread_mutex_unlock(&t->lk);
}

static int pend_cmp(const void *a, const void *b) {
    const pend_t *x = a, *y = b;
    return x->transno < y->transno ? -1 : x->transno > y->transno;
}

/* the MDT is recovering: send it what this process kept, in transno order */
static void mt_replay(peer_t *p, struct mdt_track *t) {
    pthread_mutex_lock(&t->lk);
    qsort(t->p, t->n, sizeof(pend_t), pend_cmp);
    for (size_t i = 0; i < t->n; i++) {
        pend_t *e = &t->p[i];
        if (e->replayed) continue;
        uint8_t *buf = xmalloc(16 + e->vl);
        memcpy(buf, &e->epoch, 8);
        memcpy(buf + 8, &e->transno, 8);
        memcpy(buf + 16, e->val, e->vl);
        resp_t r;
        rp_next_flags = RP_RQF_REPLAY;
        int rc = rpc(p, OP_MDT, e->key, buf, 16 + e->vl, NULL, 0, &r);
        free(buf);
        if (rc) break;  /* not reachable now: again with the next RECOVERING */
        if (r.op == OP_MDT_OK) { e->replayed = 1; atomic_fetch_add(&g_mt_replayed, 1); }
        else if (r.op == OP_ERROR && !strcmp(r.code, "REPLAY_LATE")) e->replayed = 1;  /* lost: counted at drop */
        resp_free(&r);
    }
    pthread_mutex_unlock(&t->lk);
}

/* ---------------------------------------------------------------- deferred creates
 * ROCEPOOL_DEFER_CREATE=1 (IO500 runs): open(O_CREAT) without O_EXCL,
 * O_TRUNC or O_APPEND sends nothing. The file's create goes with its
 * first write, as one MDT request (create_write, fs/mdt_wire.py) --
 * mdtest-hard's open, write of 3901 bytes and close took two (a create at
 * the open, a write_inline at the close). The file becomes visible to
 * OTHER processes at that write (at the latest at the close, which is
 * persisted before it returns: IO500 rules 2 and 6). This process sees it
 * at once: any other MDT request it sends first turns its pending creates
 * into ordinary ones (dc_flush_all), so its own stat, readdir, unlink or
 * rename always come after them. */
typedef struct { char *path; attr_t lay; } dcreate_t;
static int g_defer_create;
static pthread_mutex_t g_dc_lk = PTHREAD_MUTEX_INITIALIZER;
static dcreate_t *g_dc;
static size_t g_dc_n, g_dc_cap;
static _Atomic size_t g_dc_count;
static _Atomic unsigned long long g_dc_combined, g_dc_plain;
static __thread int tl_dc_busy;
static int mdt_create(const char *path, int is_dir, int exclusive, const attr_t *lay, attr_t *a);
void ac_put(const char *path, const attr_t *a);
static void dc_flush_all(void) {
    if (tl_dc_busy || !atomic_load(&g_dc_count)) return;
    tl_dc_busy = 1;
    for (;;) {
        pthread_mutex_lock(&g_dc_lk);
        if (!g_dc_n) { pthread_mutex_unlock(&g_dc_lk); break; }
        dcreate_t d = g_dc[--g_dc_n];
        atomic_fetch_sub(&g_dc_count, 1);
        pthread_mutex_unlock(&g_dc_lk);
        attr_t a;
        int rc = mdt_create(d.path, 0, 0, &d.lay, &a);
        if (rc == 0) ac_put(d.path, &a);
        /* a failed create here is not lost: the file's write creates it
         * again (fs_write_segs) and reports the error there */
        atomic_fetch_add(&g_dc_plain, 1);
        free(d.path);
    }
    tl_dc_busy = 0;
}
/* take path's pending create (1, its layout in *lay) or 0 */
static int dc_take(const char *path, attr_t *lay) {
    if (!atomic_load(&g_dc_count)) return 0;
    int found = 0;
    pthread_mutex_lock(&g_dc_lk);
    for (size_t i = 0; i < g_dc_n; i++)
        if (!strcmp(g_dc[i].path, path)) {
            *lay = g_dc[i].lay;
            free(g_dc[i].path);
            g_dc[i] = g_dc[--g_dc_n];
            atomic_fetch_sub(&g_dc_count, 1);
            found = 1;
            break;
        }
    pthread_mutex_unlock(&g_dc_lk);
    return found;
}
void rpfs_defer_stats(unsigned long long *combined, unsigned long long *plain, unsigned long long *pending) {
    *combined = atomic_load(&g_dc_combined);
    *plain = atomic_load(&g_dc_plain);
    *pending = atomic_load(&g_dc_count);
}

/* every MDT request: plain, or (mdt_async) as described above. once: a
 * RECOVERING MDT gets this process's replays and the call returns -EAGAIN
 * instead of waiting the window out (the pinger: every MDT must hear in time) */
static int g_mdt_async_data;
static int mdt_rpc_x(peer_t *p, const char *key, const void *v1, size_t n1, const void *v2, size_t n2, resp_t *out,
                     int once);
static int mdt_rpc(peer_t *p, const char *key, const void *v1, size_t n1, const void *v2, size_t n2, resp_t *out) {
    return mdt_rpc_x(p, key, v1, n1, v2, n2, out, 0);
}
static int mdt_rpc_x(peer_t *p, const char *key, const void *v1, size_t n1, const void *v2, size_t n2, resp_t *out,
                     int once) {
    dc_flush_all();  /* this process's own pending creates come first */
    if (!cfg.mdt_async) return rpc(p, OP_MDT, key, v1, n1, v2, n2, out);
    pthread_once(&g_mt_once, mt_init);
    struct mdt_track *t = &g_mt[p - g_mdts];
    double until = 0;
    for (;;) {
        rp_next_flags = RP_RQF_ASYNC | (g_mdt_async_data ? RP_RQF_ASYNC_DATA : 0);
        int rc = rpc(p, OP_MDT, key, v1, n1, v2, n2, out);
        if (rc) return rc;
        if (out->op == RP_MDT_OK_TX && out->vlen >= 24) {
            mt_note(t, out->val, key, v1, n1, v2, n2);
            out->op = OP_MDT_OK;
            out->val += 24;
            out->vlen -= 24;
            return 0;
        }
        if (out->op != OP_ERROR || strcmp(out->code, "RECOVERING")) return 0;
        resp_free(out);
        struct timespec ts;
        clock_gettime(CLOCK_MONOTONIC, &ts);
        double now = (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
        if (!until) until = now + 600;  /* the MDT's window is ROCEPOOL_MDT_RECOVERY_S (10 s) */
        else if (now > until) return -EIO;
        mt_replay(p, t);
        if (once) return -EAGAIN;
        struct timespec nap = {0, 20 * 1000000L};
        nanosleep(&nap, NULL);
    }
}

static int mt_barrier(int i, int once) {
    uint8_t req[1] = {20};  /* MDT_OP_COMMIT */
    resp_t r;
    int rc = mdt_rpc_x(&g_mdts[i], "", req, 1, NULL, 0, &r, once);
    if (!rc) {
        if (r.op != OP_MDT_OK) rc = -EIO;
        resp_free(&r);
    }
    return rc;
}

static void *mt_pinger(void *arg) {
    (void)arg;
    pthread_setname_np(pthread_self(), "rp-mdt-ping");
    for (;;) {
        struct timespec nap = {0, 500 * 1000000L};
        nanosleep(&nap, NULL);
        for (int i = 0; i < cfg.nmdt; i++) {
            pthread_mutex_lock(&g_mt[i].lk);
            size_t n = g_mt[i].n;
            pthread_mutex_unlock(&g_mt[i].lk);
            if (n) mt_barrier(i, 1);
        }
    }
    return NULL;
}

int rpfs_commit(void) {
    dc_flush_all();  /* fsync, rmdir, exit: this process's creates exist */
    int orc = rpfs_ost_commit(0);  /* and its stripe writes are durable (ROCEPOOL_OST_ASYNC) */
    if (orc) return orc;
    if (!cfg.mdt_async) return 0;
    pthread_once(&g_mt_once, mt_init);
    int err = 0;
    for (int i = 0; i < cfg.nmdt; i++) {
        pthread_mutex_lock(&g_mt[i].lk);
        size_t n = g_mt[i].n;
        pthread_mutex_unlock(&g_mt[i].lk);
        if (!n) continue;
        int rc = mt_barrier(i, 0);
        if (rc && !err) err = rc;
    }
    return err;
}

/* A barrier on EVERY MDT, whether or not this process has changes pending
 * there: MDT_OP_COMMIT is replied to once everything that MDT appended so far
 * -- every client's -- is durable. For sync()/syncfs(): mdtest -Y ends each
 * phase, inside its timing, with system("sync") -- a separate process, with
 * nothing pending of its own -- and that must make the ranks' creates and
 * unlinks durable within the measured time (IO500 rule 6), not the pinger
 * up to 0.5 s later. */
int rpfs_commit_all(void) {
    dc_flush_all();
    int orc = rpfs_ost_commit(1);
    if (orc) return orc;
    if (!cfg.mdt_async) return 0;
    pthread_once(&g_mt_once, mt_init);
    int err = 0;
    for (int i = 0; i < cfg.nmdt; i++) {
        int rc = mt_barrier(i, 0);
        if (rc && !err) err = rc;
    }
    return err;
}

void rpfs_commit_stats(unsigned long long *pending, unsigned long long *replayed, unsigned long long *lost) {
    pthread_once(&g_mt_once, mt_init);
    unsigned long long n = 0;
    for (int i = 0; i < cfg.nmdt; i++) {
        pthread_mutex_lock(&g_mt[i].lk);
        n += g_mt[i].n;
        pthread_mutex_unlock(&g_mt[i].lk);
    }
    *pending = n;
    *replayed = atomic_load(&g_mt_replayed);
    *lost = atomic_load(&g_mt_lost);
}

/* ---------------------------------------------------------------- MDT ops
 * fs/mdt_wire.py. The entry owning `path` lives on the MDT chosen by
 * hashing its PARENT (fs/namespace_shard.py). */


static const char *parent_of(const char *path, char *buf, size_t n) {
    const char *slash = strrchr(path, '/');
    size_t len = slash ? (size_t)(slash - path) : 0;
    if (len >= n) len = n - 1;
    memcpy(buf, path, len);
    buf[len] = 0;
    return buf;
}

static peer_t *mdt_pick(const char *s) { return &g_mdts[sha256_u64(s) % (uint64_t)cfg.nmdt]; }

/* the MDT holding path's own entry (placement rule: fs/namespace_shard.py) */
static peer_t *mdt_for(const char *path) {
    if (cfg.dir_stripe) return mdt_pick(path);
    char par[4096];
    return mdt_pick(parent_of(path, par, sizeof(par)));
}

/* the MDTs holding entries inside dir: every one (striped) or the one hash(dir) names */
static int mdts_for_children(const char *dir, peer_t **out) {
    if (!cfg.dir_stripe) { out[0] = mdt_pick(dir); return 1; }
    for (int i = 0; i < cfg.nmdt; i++) out[i] = &g_mdts[i];
    return cfg.nmdt;
}

static size_t decode_entry(const uint8_t *b, size_t n, attr_t *a) {
    if (n < 26) return 0;
    a->is_dir = b[0];
    a->has_layout = b[1] & 1;
    a->inl = (b[1] & 2) != 0;
    a->frozen = (b[1] & 4) != 0;
    memcpy(&a->size, b + 2, 8);
    memcpy(&a->mtime, b + 10, 8);
    memcpy(&a->ctime, b + 18, 8);
    size_t off = 26;
    a->sc = a->so = 0;
    a->ss = 0;
    if (a->has_layout) {
        if (n < 42) return 0;
        memcpy(&a->sc, b + 26, 4);
        memcpy(&a->ss, b + 30, 8);
        memcpy(&a->so, b + 38, 4);
        off = 42;
    }
    return off;
}

/* maps MDT error codes to errno */
static int mdt_errno(const char *code) {
    if (!strcmp(code, "NOT_FOUND")) return -ENOENT;
    if (!strcmp(code, "NO_SPACE")) return -ENOSPC;  /* the server's log (or tier) is full */
    if (!strcmp(code, "EXISTS")) return -EEXIST;
    if (!strcmp(code, "IS_DIR")) return -EISDIR;
    if (!strcmp(code, "NOT_DIR")) return -ENOTDIR;
    if (!strcmp(code, "NOT_INLINE")) return E_NOT_INLINE;
    if (!strcmp(code, "INLINE_FULL")) return E_INLINE_FULL;
    if (!strcmp(code, "FROZEN")) return E_FROZEN;
    if (!strcmp(code, "INLINE")) return E_INLINE;
    if (!strcmp(code, "NOT_EMPTY")) return E_NOT_EMPTY;
    if (!strcmp(code, "UNSUPPORTED_OP")) return E_UNSUPPORTED;
    {   /* anything else is an I/O error to the program: say which, a few times */
        static _Atomic int said;
        if (atomic_fetch_add(&said, 1) < 5) fprintf(stderr, "rocepool: MDT error %s\n", code);
    }
    return -EIO;
}

static int mdt_entry_call(const char *path, const uint8_t *req, size_t rlen, attr_t *a) {
    resp_t r;
    int rc = mdt_rpc(mdt_for(path), path, req, rlen, NULL, 0, &r);
    if (rc) return rc;
    if (r.op == OP_MDT_OK) rc = decode_entry(r.val, r.vlen, a) ? 0 : -EIO;
    else rc = r.op == OP_ERROR ? mdt_errno(r.code) : -EIO;
    resp_free(&r);
    return rc;
}

/* ---- one-sided lookups (the MDT's slot table, rocepool_servers.c) ---- */
/* state: 0 unknown, 1 ok, -1 none; gen: the peer's (a server pair's switch makes it another server's table) */
typedef struct { uint64_t addr, nslots; uint32_t rkey; _Atomic int state; unsigned gen; pthread_mutex_t lk; } mdt_tab_t;
static mdt_tab_t g_mdt_tab[MAX_PEERS];
static atomic_ullong g_direct_lookups, g_direct_lookup_misses;
#define MD_SLOT 256
#define MD_PROBE 8
#define MD_SLOT_TAIL (MD_SLOT - 8)

static uint64_t fnv1a64(const char *s, size_t n) {
    uint64_t h = 1469598103934665603ULL;
    for (size_t i = 0; i < n; i++) { h ^= (uint8_t)s[i]; h *= 1099511628211ULL; }
    return h;
}

void rp_lookup_stats(uint64_t *direct, uint64_t *misses) {
    *direct = atomic_load(&g_direct_lookups);
    *misses = atomic_load(&g_direct_lookup_misses);
}

static mdt_tab_t *mdt_table(peer_t *p) {
    mdt_tab_t *t = &g_mdt_tab[p - g_mdts];
    if (t->state && t->gen == atomic_load(&p->gen)) return t;
    static pthread_mutex_t once_lk = PTHREAD_MUTEX_INITIALIZER;
    pthread_mutex_lock(&once_lk);
    if (!t->state || t->gen != atomic_load(&p->gen)) {
        t->state = 0;
        unsigned g = atomic_load(&p->gen);
        uint8_t req[1] = {12};
        resp_t r;
        int rc = mdt_rpc(p, "", req, 1, NULL, 0, &r);
        t->gen = g == atomic_load(&p->gen) ? g : g - 1;  /* switched meanwhile: fetched again next time */
        if (rc == 0 && r.op == OP_MDT_OK && r.vlen >= 20) {
            memcpy(&t->addr, r.val, 8);
            memcpy(&t->nslots, r.val + 8, 8);
            memcpy(&t->rkey, r.val + 16, 4);
            t->state = 1;
        } else {
            t->state = -1;  /* a Python MDT, or no table: RPC lookups */
        }
        if (rc == 0) resp_free(&r);
    }
    pthread_mutex_unlock(&once_lk);
    return t;
}

static __thread uint8_t *tl_slots;  /* MD_PROBE slots + 1 slot + 8 B of registered scratch */

/* One-sided lookups: -1 auto (on where the transport executes a read's
 * bytes in order -- RC; off on unordered ones -- EFA's SRD, where a
 * consistent lookup takes three round trips and loses to the RPC),
 * ROCEPOOL_DIRECT_LOOKUP=1/0 forces. */
static int g_direct_lookup = -1;

/* Unordered transports: the slot's bytes may have been fetched in any
 * order within the probe. Re-read the slot (after the probe completed),
 * then its seq (after that completed): the probe's seq precedes the
 * re-read, the last seq follows it, seqs never repeat, so equal seqs
 * mean nothing was written in between. */
static int slot_confirm(peer_t *p, const mdt_tab_t *t, uint64_t idx, uint64_t seq, uint8_t *buf, roce_mem_t *mem) {
    uint8_t *sl = buf + MD_PROBE * MD_SLOT, *s2 = sl + MD_SLOT;
    rp_read_t rd = { t->addr + idx * MD_SLOT, t->rkey, MD_SLOT, mem, sl };
    if (rp_rdma_read(p, &rd, 1)) return -1;
    rp_read_t rs = { t->addr + idx * MD_SLOT, t->rkey, 8, mem, s2 };
    if (rp_rdma_read(p, &rs, 1)) return -1;
    uint64_t a, b;
    memcpy(&a, sl, 8);
    memcpy(&b, s2, 8);
    return a == seq && b == seq ? 0 : -1;
}

/* 0 / -ENOENT from the table; -EAGAIN: ask the MDT */
static int mdt_lookup_direct(peer_t *p, const char *path, attr_t *a) {
    if (!cfg.direct_read) return -EAGAIN;
    if (g_direct_lookup < 0) g_direct_lookup = roce_transport_reads_ordered();
    if (!g_direct_lookup) return -EAGAIN;
    int ordered = roce_transport_reads_ordered();
    mdt_tab_t *t = mdt_table(p);
    if (t->state != 1) return -EAGAIN;
    uint64_t h = fnv1a64(path, strlen(path));
    uint64_t start = h % t->nslots;
    if (start + MD_PROBE > t->nslots) return -EAGAIN;  /* a wrapping run: rare, the RPC handles it */
    size_t scratch = (MD_PROBE + 1) * MD_SLOT + 64;
    if (!tl_slots) { tl_slots = rp_bulk_alloc(scratch); if (!tl_slots) return -EAGAIN; }
    roce_mem_t *mem = rp_bulk_mem(tl_slots, scratch);
    unsigned g = t->gen;
    rp_read_t rd = { t->addr + start * MD_SLOT, t->rkey, MD_PROBE * MD_SLOT, mem, tl_slots };
    if (rp_rdma_read(p, &rd, 1)) return -EAGAIN;
    if (g != atomic_load(&p->gen)) return -EAGAIN;  /* read from the pair's other server: not its table */
    for (int i = 0; i < MD_PROBE; i++) {
        const uint8_t *sl = tl_slots + (size_t)i * MD_SLOT;
        uint64_t seq, ph, tail;
        uint32_t elen;
        memcpy(&seq, sl, 8);
        if (seq == 0) { atomic_fetch_add(&g_direct_lookups, 1); return -ENOENT; }
        memcpy(&ph, sl + 8, 8);
        if (ph != h) continue;
        if (!ordered && !(seq & 1)) {
            if (slot_confirm(p, t, start + i, seq, tl_slots, mem)) {
                atomic_fetch_add(&g_direct_lookup_misses, 1);
                return -EAGAIN;
            }
            sl = tl_slots + MD_PROBE * MD_SLOT;  /* the bracketed copy */
        }
        memcpy(&tail, sl + MD_SLOT_TAIL, 8);
        memcpy(&elen, sl + 16, 4);
        if ((seq & 1) || tail != seq || elen > MD_SLOT_TAIL - 24 || !decode_entry(sl + 24, elen, a)) {
            atomic_fetch_add(&g_direct_lookup_misses, 1);
            return -EAGAIN;  /* mid-write or a tombstone: the MDT says */
        }
        atomic_fetch_add(&g_direct_lookups, 1);
        return 0;
    }
    atomic_fetch_add(&g_direct_lookup_misses, 1);
    return -EAGAIN;  /* the run is full and not ours */
}

static int mdt_lookup(const char *path, attr_t *a) {
    dc_flush_all();  /* the one-sided lookup too */
    int rc = mdt_lookup_direct(mdt_for(path), path, a);
    if (rc != -EAGAIN) return rc;
    uint8_t req[1] = {1};
    return mdt_entry_call(path, req, 1, a);
}

static int mdt_create(const char *path, int is_dir, int exclusive, const attr_t *lay, attr_t *a) {
    uint8_t req[20] = {2, (uint8_t)(is_dir ? 1 : 0), (uint8_t)(exclusive ? 1 : 0),
                       (uint8_t)((lay ? 1 : 0) | (!is_dir && cfg.inline_ok ? 2 : 0))};
    size_t n = 4;
    if (lay) {
        memcpy(req + 4, &lay->sc, 4);
        memcpy(req + 8, &lay->ss, 8);
        memcpy(req + 16, &lay->so, 4);
        n = 20;
    }
    return mdt_entry_call(path, req, n, a);
}

/* ---------------------------------------------------------------- the agent
 * ROCEPOOL_AGENT=<socket>: create_write goes to the node's agent
 * (rocepool_agent.c), which sends what the node's processes have waiting for
 * an MDT as one batch (MDT op 16). Its reply comes once the batch is durable,
 * as a direct create_write's does. If the agent cannot answer (not running,
 * gone, the batch failed) the request goes to the MDT directly: create_write
 * is idempotent. One connection per thread (and per process: a forked child
 * dials its own). */
static char g_agent_path[108];
static atomic_ullong g_agent_ok, g_agent_fallback;
static __thread int tl_agent_fd = -1;
static __thread pid_t tl_agent_pid;
static __thread double tl_agent_retry_at;

void rpfs_agent_stats(unsigned long long *ok, unsigned long long *fallback) {
    *ok = atomic_load(&g_agent_ok);
    *fallback = atomic_load(&g_agent_fallback);
}

static int agent_fd(void) {
    if (!g_agent_path[0]) return -1;
    pid_t me = getpid();
    if (tl_agent_fd >= 0 && tl_agent_pid == me) return tl_agent_fd;
    tl_agent_fd = -1;  /* the parent's, in a forked child: left to the parent */
    if (rp_mono_s() < tl_agent_retry_at) return -1;
    int fd = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0);
    struct sockaddr_un sa = {.sun_family = AF_UNIX};
    socklen_t sl = sizeof(sa);
    size_t pl = strlen(g_agent_path);
    memcpy(sa.sun_path, g_agent_path, pl);
    if (g_agent_path[0] == '@') {  /* the abstract namespace (rocepool_agent.c) */
        sa.sun_path[0] = 0;
        sl = (socklen_t)(offsetof(struct sockaddr_un, sun_path) + pl);
    }
    if (fd < 0 || connect(fd, (struct sockaddr *)&sa, sl)) {
        if (fd >= 0) close(fd);
        tl_agent_retry_at = rp_mono_s() + 1.0;  /* no agent: direct, and look again in a second */
        return -1;
    }
    tl_agent_fd = fd;
    tl_agent_pid = me;
    return fd;
}

static void agent_drop(void) {
    if (tl_agent_fd >= 0 && tl_agent_pid == getpid()) close(tl_agent_fd);
    tl_agent_fd = -1;
    tl_agent_retry_at = rp_mono_s() + 1.0;
}

/* 0 or -errno: the MDT's answer; 1: no answer, send it directly */
static int agent_call(peer_t *p, const char *path, const uint8_t *hdr, size_t n, const uint8_t *data, size_t len,
                      attr_t *a) {
    size_t al = strlen(p->addr), kl = strlen(path);
    if (al > 128 || 1 + al + 4 + kl + n + len > (60u << 10)) return 1;  /* the agent takes up to 64 KiB */
    int fd = agent_fd();
    if (fd < 0) return 1;
    uint8_t pre[1 + 128 + 4];
    pre[0] = (uint8_t)al;
    memcpy(pre + 1, p->addr, al);
    for (int i = 0; i < 4; i++) pre[1 + al + i] = (uint8_t)(kl >> (8 * i));
    struct iovec iov[4] = {{pre, 1 + al + 4}, {(void *)path, kl}, {(void *)hdr, n}, {(void *)data, len}};
    struct msghdr mh = {.msg_iov = iov, .msg_iovlen = len ? 4 : 3};
    if (sendmsg(fd, &mh, MSG_NOSIGNAL) < 0) { agent_drop(); return 1; }
    uint8_t rep[1024];
    ssize_t r;
    do r = recv(fd, rep, sizeof(rep), 0); while (r < 0 && errno == EINTR);
    if (r <= 0) { agent_drop(); return 1; }
    if (rep[0] == 0) {
        atomic_fetch_add(&g_agent_ok, 1);
        return decode_entry(rep + 1, (size_t)r - 1, a) ? 0 : -EIO;
    }
    if (rep[0] == 1) {
        atomic_fetch_add(&g_agent_ok, 1);
        char code[32] = {0};
        size_t cl = strnlen((const char *)rep + 1, (size_t)r - 1);
        memcpy(code, rep + 1, cl < sizeof(code) - 1 ? cl : sizeof(code) - 1);
        return mdt_errno(code);
    }
    atomic_fetch_add(&g_agent_fallback, 1);
    return 1;
}

/* create_write (op 15): create (non-exclusive) + first inline write */
static int mdt_create_write(const char *path, const attr_t *lay, uint64_t off, const uint8_t *data, size_t len,
                            attr_t *a) {
    uint8_t hdr[26] = {15, (uint8_t)((lay ? 1 : 0) | (cfg.inline_ok ? 2 : 0))};
    size_t n = 2;
    if (lay) {
        memcpy(hdr + 2, &lay->sc, 4);
        memcpy(hdr + 6, &lay->ss, 8);
        memcpy(hdr + 14, &lay->so, 4);
        n = 18;
    }
    memcpy(hdr + n, &off, 8);
    n += 8;
    resp_t r;
    tl_dc_busy++;  /* this file's pending create was taken: the others wait */
    int rc = agent_call(mdt_for(path), path, hdr, n, data, len, a);
    if (rc != 1) {
        tl_dc_busy--;
        return rc;
    }
    rc = mdt_rpc(mdt_for(path), path, hdr, n, data, len, &r);
    tl_dc_busy--;
    if (rc) return rc;
    if (r.op == OP_MDT_OK) rc = decode_entry(r.val, r.vlen, a) ? 0 : -EIO;
    else rc = r.op == OP_ERROR ? mdt_errno(r.code) : -EIO;
    resp_free(&r);
    return rc;
}

/* Data-on-MDT (fs/mdt_wire.py) */
static int mdt_write_inline(const char *path, uint64_t off, const uint8_t *data, size_t len, attr_t *a) {
    uint8_t hdr[9] = {7};
    memcpy(hdr + 1, &off, 8);
    resp_t r;
    int rc = mdt_rpc(mdt_for(path), path, hdr, 9, data, len, &r);
    if (rc) return rc;
    if (r.op == OP_MDT_OK) rc = decode_entry(r.val, r.vlen, a) ? 0 : -EIO;
    else rc = r.op == OP_ERROR ? mdt_errno(r.code) : -EIO;
    resp_free(&r);
    return rc;
}

/* read_inline (op 8, off/len) or freeze (op 9): reply u64 iver + entry +
 * bytes. On success *out holds the frame; data and dlen point into it. */
int mdt_inline_read(const char *path, int freeze, uint64_t off, uint32_t len, attr_t *a, resp_t *out,
                           const uint8_t **data, size_t *dlen) {
    uint8_t req[13] = {(uint8_t)(freeze ? 9 : 8)};
    memcpy(req + 1, &off, 8);
    memcpy(req + 9, &len, 4);
    int rc = mdt_rpc(mdt_for(path), path, req, freeze ? 1 : 13, NULL, 0, out);
    if (rc) return rc;
    if (out->op != OP_MDT_OK || out->vlen < 8) {
        rc = out->op == OP_ERROR ? mdt_errno(out->code) : -EIO;
        resp_free(out);
        return rc;
    }
    size_t used = decode_entry(out->val + 8, out->vlen - 8, a);
    if (!used) { resp_free(out); return -EIO; }
    *data = out->val + 8 + used;
    *dlen = out->vlen - 8 - used;
    return 0;
}

static int mdt_spill_commit(const char *path, attr_t *a) {
    uint8_t req[1] = {10};
    return mdt_entry_call(path, req, 1, a);
}

/* op 14: an empty inline file -> striped, size grown to `size` (fs/mdt_wire.py) */
static int mdt_spill_set_size(const char *path, uint64_t size, attr_t *a) {
    uint8_t req[9] = {14};
    memcpy(req + 1, &size, 8);
    return mdt_entry_call(path, req, 9, a);
}

int mdt_set_size(const char *path, uint64_t size, int exact, attr_t *a) {
    uint8_t req[10] = {3, (uint8_t)(exact ? 1 : 0)};
    memcpy(req + 2, &size, 8);
    return mdt_entry_call(path, req, 10, a);
}

static int mdt_unlink(const char *path, int is_dir, attr_t *a) {
    uint8_t req[2] = {4, (uint8_t)(is_dir ? 1 : 0)};
    return mdt_entry_call(path, req, 2, a);
}

static int mdt_child_count_one(peer_t *p, const char *dir, uint64_t *n) {
    uint8_t req[1] = {6};
    resp_t r;
    int rc = mdt_rpc(p, dir, req, 1, NULL, 0, &r);
    if (rc) return rc;
    if (r.op == OP_MDT_OK && r.vlen >= 8) { memcpy(n, r.val, 8); rc = 0; }
    else rc = r.op == OP_ERROR ? mdt_errno(r.code) : -EIO;
    resp_free(&r);
    return rc;
}


/* One MDT's entries of dir, page by page (a page at most half a frame):
 * a directory of millions of entries does not fit one reply. Each page
 * asks for the names after the last one received. */
static int mdt_readdir_one(peer_t *p, const char *dir, dirent_t **out, size_t *count) {
    size_t cap = 0, i = 0;
    dirent_t *v = NULL;
    char last[4096];
    size_t last_len = 0;
    uint32_t budget = (uint32_t)(rp_frame_bytes / 2 > 0xffffffffu ? 0xffffffffu : rp_frame_bytes / 2);
    for (;;) {
        uint8_t req[7 + sizeof(last)];
        req[0] = 5;
        memcpy(req + 1, &budget, 4);
        req[5] = (uint8_t)(last_len & 0xff);
        req[6] = (uint8_t)(last_len >> 8);
        memcpy(req + 7, last, last_len);
        resp_t r;
        int rc = mdt_rpc(p, dir, req, 7 + last_len, NULL, 0, &r);
        if (rc == 0 && (r.op != OP_MDT_OK || r.vlen < 4)) {
            rc = r.op == OP_ERROR ? mdt_errno(r.code) : -EIO;
            resp_free(&r);
        }
        if (rc) {
            for (size_t k = 0; k < i; k++) free(v[k].name);
            free(v);
            return rc;
        }
        uint32_t n;
        memcpy(&n, r.val, 4);
        int more = (n & 0x80000000u) != 0;
        n &= 0x7fffffffu;
        if (i + n > cap) {
            cap = (i + n) * 2 + 16;
            v = xrealloc(v, cap * sizeof(*v));
        }
        size_t off = 4, got = 0;
        for (; got < n; got++) {
            dirent_t *d = &v[i + got];
            if (off + 2 > r.vlen) break;
            uint16_t ln;
            memcpy(&ln, r.val + off, 2);
            off += 2;
            if (off + ln > r.vlen) break;
            d->name = xmalloc(ln + 1u);
            memcpy(d->name, r.val + off, ln);
            d->name[ln] = 0;
            off += ln;
            size_t used = decode_entry(r.val + off, r.vlen - off, &d->a);
            if (!used) { free(d->name); break; }
            off += used;
        }
        resp_free(&r);
        i += got;
        if (!more || !got) break;  /* (a server without paging sends everything, top bit clear) */
        last_len = strlen(v[i - 1].name);
        if (last_len > sizeof(last)) last_len = sizeof(last);
        memcpy(last, v[i - 1].name, last_len);
    }
    *out = v ? v : calloc(1, sizeof(*v));
    *count = i;
    return 0;
}

/* A striped directory spans every MDT: readdir / child_count go to all of
 * them in parallel and merge (the by-parent rule: one MDT, one RPC). The
 * fan-out helpers live after the thread pool below. */
int mdt_readdir(const char *dir, dirent_t **out, size_t *count);
static int mdt_child_count(const char *dir, uint64_t *n);

/* ---------------------------------------------------------------- attr cache
 * fs/attr_cache.py: path -> (expires, attr | negative). Own mutations update
 * it immediately; other clients' changes show within attr_ttl. */
#define AC_BUCKETS 65536
typedef struct ac_ent {
    struct ac_ent *next;
    char *path;
    double expires;
    int negative;
    attr_t a;
} ac_ent;

static ac_ent *g_ac[AC_BUCKETS];
static pthread_mutex_t g_ac_lk = PTHREAD_MUTEX_INITIALIZER;
static size_t g_ac_n;

uint32_t strhash(const char *s) {
    uint32_t h = 2166136261u;
    for (; *s; s++) h = (h ^ (uint8_t)*s) * 16777619u;
    return h;
}

/* bumped by every change to the cache: what a caller copied out of it (or
 * put into it) is as the cache would answer while this has not moved --
 * the intercept library's answer for the entry a readdir just returned */
static _Atomic uint64_t g_ac_gen;
uint64_t ac_gen(void) { return atomic_load_explicit(&g_ac_gen, memory_order_relaxed); }

static void ac_clear_locked(void) {
    for (int i = 0; i < AC_BUCKETS; i++) {
        ac_ent *e = g_ac[i];
        while (e) { ac_ent *n = e->next; free(e->path); free(e); e = n; }
        g_ac[i] = NULL;
    }
    g_ac_n = 0;
}

/* 1 = hit (a filled or *negative set), 0 = miss */
int ac_get(const char *path, attr_t *a, int *negative) {
    if (cfg.attr_ttl <= 0) return 0;
    uint32_t b = strhash(path) % AC_BUCKETS;
    int hit = 0;
    double now = mono_s();
    pthread_mutex_lock(&g_ac_lk);
    for (ac_ent **pp = &g_ac[b]; *pp; pp = &(*pp)->next) {
        ac_ent *e = *pp;
        if (strcmp(e->path, path)) continue;
        if (e->expires > now) {
            hit = 1;
            *negative = e->negative;
            if (!e->negative) *a = e->a;
        } else {
            *pp = e->next;
            free(e->path);
            free(e);
            g_ac_n--;
        }
        break;
    }
    pthread_mutex_unlock(&g_ac_lk);
    return hit;
}

void ac_put(const char *path, const attr_t *a) {  /* a == NULL: negative entry */
    atomic_fetch_add_explicit(&g_ac_gen, 1, memory_order_relaxed);
    if (cfg.attr_ttl <= 0) return;
    uint32_t b = strhash(path) % AC_BUCKETS;
    pthread_mutex_lock(&g_ac_lk);
    ac_ent *e;
    for (e = g_ac[b]; e; e = e->next)
        if (!strcmp(e->path, path)) break;
    if (!e) {
        if (g_ac_n >= 100000) ac_clear_locked();
        e = calloc(1, sizeof(*e));
        e->path = xstrdup(path);
        e->next = g_ac[b];
        g_ac[b] = e;
        g_ac_n++;
    }
    e->expires = mono_s() + cfg.attr_ttl;
    e->negative = a == NULL;
    if (a) e->a = *a;
    pthread_mutex_unlock(&g_ac_lk);
}

/* exact = truncate. Otherwise a write's size update only ever grows the
 * cached size: two flushes can get their MDT set_size(max) replies back in
 * either order, and letting the older, smaller one land last made stat and
 * read see a truncated file (IOR, 8 ranks writing one shared file). */
void ac_del(const char *path) {
    atomic_fetch_add_explicit(&g_ac_gen, 1, memory_order_relaxed);
    uint32_t b = strhash(path) % AC_BUCKETS;
    pthread_mutex_lock(&g_ac_lk);
    for (ac_ent **pp = &g_ac[b]; *pp; pp = &(*pp)->next)
        if (!strcmp((*pp)->path, path)) {
            ac_ent *e = *pp;
            *pp = e->next;
            free(e->path);
            free(e);
            g_ac_n--;
            break;
        }
    pthread_mutex_unlock(&g_ac_lk);
}

void ac_update_size(const char *path, uint64_t size, int exact) {
    atomic_fetch_add_explicit(&g_ac_gen, 1, memory_order_relaxed);
    uint32_t b = strhash(path) % AC_BUCKETS;
    pthread_mutex_lock(&g_ac_lk);
    for (ac_ent *e = g_ac[b]; e; e = e->next)
        if (!strcmp(e->path, path)) {
            if (!e->negative) {
                if (exact || size > e->a.size) e->a.size = size;
                e->a.mtime = wall_s();
            }
            break;
        }
    pthread_mutex_unlock(&g_ac_lk);
}

/* ac_put for an answer that may arrive out of order with others for the same
 * file (concurrent writers' spill_set_size replies): all in one locked step,
 * and a striped entry's cached size never shrinks */
static void ac_put_grow(const char *path, const attr_t *a) {
    atomic_fetch_add_explicit(&g_ac_gen, 1, memory_order_relaxed);
    if (cfg.attr_ttl <= 0) return;
    uint32_t b = strhash(path) % AC_BUCKETS;
    pthread_mutex_lock(&g_ac_lk);
    ac_ent *e;
    for (e = g_ac[b]; e; e = e->next)
        if (!strcmp(e->path, path)) break;
    uint64_t keep = 0;
    if (e && !e->negative && !e->a.is_dir && !e->a.inl) keep = e->a.size;
    if (!e) {
        if (g_ac_n >= 100000) ac_clear_locked();
        e = calloc(1, sizeof(*e));
        e->path = xstrdup(path);
        e->next = g_ac[b];
        g_ac[b] = e;
        g_ac_n++;
    }
    e->expires = mono_s() + cfg.attr_ttl;
    e->negative = 0;
    e->a = *a;
    if (keep > e->a.size) e->a.size = keep;
    pthread_mutex_unlock(&g_ac_lk);
}

/* ---------------------------------------------------------------- task pool
 * Stripe RPCs fan out across OSTs concurrently. FUSE threads only wait on
 * tasks; tasks never wait on other tasks, so a fixed pool cannot deadlock. */
typedef struct task {
    void (*fn)(void *);
    void *arg;
    struct task *next;
} task_t;

static struct {
    pthread_mutex_t lk;
    pthread_cond_t cv;
    task_t *head, *tail;
} g_pool = {PTHREAD_MUTEX_INITIALIZER, PTHREAD_COND_INITIALIZER, NULL, NULL};

void *pool_worker(void *arg) {
    pthread_setname_np(pthread_self(), "fuse-io");
    (void)arg;
    for (;;) {
        pthread_mutex_lock(&g_pool.lk);
        while (!g_pool.head) pthread_cond_wait(&g_pool.cv, &g_pool.lk);
        task_t *t = g_pool.head;
        g_pool.head = t->next;
        if (!g_pool.head) g_pool.tail = NULL;
        pthread_mutex_unlock(&g_pool.lk);
        t->fn(t->arg);
        free(t);
    }
    return NULL;
}

void pool_submit(void (*fn)(void *), void *arg) {
    task_t *t = xmalloc(sizeof(*t));
    t->fn = fn;
    t->arg = arg;
    t->next = NULL;
    pthread_mutex_lock(&g_pool.lk);
    if (g_pool.tail) g_pool.tail->next = t; else g_pool.head = t;
    g_pool.tail = t;
    pthread_cond_signal(&g_pool.cv);
    pthread_mutex_unlock(&g_pool.lk);
}

typedef struct {
    pthread_mutex_t lk;
    pthread_cond_t cv;
    int remaining;
    int err;
} group_t;

static void group_init(group_t *g, int n) {
    pthread_mutex_init(&g->lk, NULL);
    pthread_cond_init(&g->cv, NULL);
    g->remaining = n;
    g->err = 0;
}

static void group_done(group_t *g, int err) {
    pthread_mutex_lock(&g->lk);
    if (err && !g->err) g->err = err;
    if (--g->remaining == 0) pthread_cond_broadcast(&g->cv);
    pthread_mutex_unlock(&g->lk);
}

static int group_wait(group_t *g) {
    pthread_mutex_lock(&g->lk);
    while (g->remaining > 0) pthread_cond_wait(&g->cv, &g->lk);
    int e = g->err;
    pthread_mutex_unlock(&g->lk);
    pthread_mutex_destroy(&g->lk);
    pthread_cond_destroy(&g->cv);
    return e;
}

/* run fn over n args: n-1 on the pool, the last inline, then wait */
static int run_all(void (*fn)(void *), void **args, int n, group_t *g) {
    for (int i = 0; i < n - 1; i++) pool_submit(fn, args[i]);
    if (n > 0) fn(args[n - 1]);
    return group_wait(g);
}

/* ---- directory fan-out (striped directories, fs/namespace_shard.py) ---- */
typedef struct {
    group_t *g;
    peer_t *p;
    const char *dir;
    dirent_t *ents;
    size_t n;
    uint64_t count;
} dir_task_t;

static void readdir_task(void *arg) {
    dir_task_t *t = arg;
    group_done(t->g, mdt_readdir_one(t->p, t->dir, &t->ents, &t->n));
}

static void child_count_task(void *arg) {
    dir_task_t *t = arg;
    group_done(t->g, mdt_child_count_one(t->p, t->dir, &t->count));
}

static int cmp_dirent(const void *a, const void *b) {
    return strcmp(((const dirent_t *)a)->name, ((const dirent_t *)b)->name);
}

static int mdt_fan_out(const char *dir, void (*fn)(void *), dir_task_t *tasks, int *nmdt) {
    peer_t *peers[MAX_PEERS];
    int n = mdts_for_children(dir, peers);
    void *args[MAX_PEERS];
    group_t g;
    group_init(&g, n);
    for (int i = 0; i < n; i++) { tasks[i] = (dir_task_t){&g, peers[i], dir, NULL, 0, 0}; args[i] = &tasks[i]; }
    *nmdt = n;
    return run_all(fn, args, n, &g);
}

int mdt_readdir(const char *dir, dirent_t **out, size_t *count) {
    dir_task_t tasks[MAX_PEERS];
    int n;
    int rc = mdt_fan_out(dir, readdir_task, tasks, &n);
    size_t total = 0;
    for (int i = 0; i < n; i++) total += tasks[i].n;
    if (rc) {
        for (int i = 0; i < n; i++) { for (size_t k = 0; k < tasks[i].n; k++) free(tasks[i].ents[k].name); free(tasks[i].ents); }
        return rc;
    }
    if (n == 1) { *out = tasks[0].ents; *count = tasks[0].n; return 0; }
    dirent_t *all = calloc(total ? total : 1, sizeof(*all));
    size_t w = 0;
    for (int i = 0; i < n; i++) {
        if (tasks[i].n) memcpy(all + w, tasks[i].ents, tasks[i].n * sizeof(*all));
        w += tasks[i].n;
        free(tasks[i].ents);
    }
    qsort(all, total, sizeof(*all), cmp_dirent);
    *out = all;
    *count = total;
    return 0;
}

/* ---- positional listing (MDT op 13) ----
 * A directory read as the concatenation of its MDTs' listings (MDT 0's
 * entries, then MDT 1's, ...), each in its snapshot's name order, fetched
 * a page at a time from any index. Every reader of the same unchanged
 * directory sees the same order and indices, so separate readers can split
 * it by index (IO500 find's pfind -H 1). */
int mdt_dir_nmdts(const char *dir) {
    peer_t *peers[MAX_PEERS];
    return mdts_for_children(dir, peers);
}

static int mdt_readdir_at_one(peer_t *p, const char *dir, uint64_t at, uint32_t budget,
                              dirent_t **out, size_t *count, uint64_t *total, int *more) {
    if (budget > rp_frame_bytes / 2) budget = (uint32_t)(rp_frame_bytes / 2);  /* the reply must fit our frame */
    uint8_t req[13];
    req[0] = 13;
    memcpy(req + 1, &budget, 4);
    memcpy(req + 5, &at, 8);
    resp_t r;
    int rc = mdt_rpc(p, dir, req, sizeof(req), NULL, 0, &r);
    if (rc) return rc;
    if (r.op != OP_MDT_OK || r.vlen < 12) {
        rc = r.op == OP_ERROR && !strcmp(r.code, "UNSUPPORTED_OP") ? -EOPNOTSUPP
           : r.op == OP_ERROR ? mdt_errno(r.code) : -EIO;
        resp_free(&r);
        return rc;
    }
    uint32_t n;
    memcpy(total, r.val, 8);
    memcpy(&n, r.val + 8, 4);
    *more = (n & 0x80000000u) != 0;
    n &= 0x7fffffffu;
    dirent_t *v = xmalloc((n ? n : 1) * sizeof(*v));
    size_t off = 12, got = 0;
    for (; got < n; got++) {
        dirent_t *d = &v[got];
        if (off + 2 > r.vlen) break;
        uint16_t ln;
        memcpy(&ln, r.val + off, 2);
        off += 2;
        if (off + ln > r.vlen) break;
        d->name = xmalloc(ln + 1u);
        memcpy(d->name, r.val + off, ln);
        d->name[ln] = 0;
        off += ln;
        size_t used = decode_entry(r.val + off, r.vlen - off, &d->a);
        if (!used) { free(d->name); break; }
        off += used;
    }
    resp_free(&r);
    if (got < n) *more = 0;
    *out = v;
    *count = got;
    return 0;
}

/* entries of dir on its k-th MDT (mdts_for_children order) from index `at`,
 * at most about `budget` bytes of them; *total = that MDT's entry count */
int mdt_readdir_at(const char *dir, int k, uint64_t at, uint32_t budget,
                   dirent_t **out, size_t *count, uint64_t *total, int *more) {
    peer_t *peers[MAX_PEERS];
    int n = mdts_for_children(dir, peers);
    if (k < 0 || k >= n) return -EINVAL;
    return mdt_readdir_at_one(peers[k], dir, at, budget, out, count, total, more);
}

typedef struct {
    group_t *g;
    peer_t *p;
    const char *dir;
    uint32_t budget;
    dirent_t *ents;
    size_t n;
    uint64_t total;
    int more;
} at_task_t;

static void readdir_at_task(void *arg) {
    at_task_t *t = arg;
    group_done(t->g, mdt_readdir_at_one(t->p, t->dir, 0, t->budget, &t->ents, &t->n, &t->total, &t->more));
}

/* the first page of every MDT in parallel (with each MDT's count): one
 * round trip says how big the directory is, and for a small one it is the
 * whole listing. ents[k]/n[k]/total[k]/more[k] per MDT; returns the MDT
 * count, or -errno (the pages fetched so far are freed). */
int mdt_readdir_first(const char *dir, uint32_t budget, dirent_t **ents, size_t *n,
                      uint64_t *total, int *more) {
    peer_t *peers[MAX_PEERS];
    int k = mdts_for_children(dir, peers);
    at_task_t tasks[MAX_PEERS];
    void *args[MAX_PEERS];
    group_t g;
    group_init(&g, k);
    for (int i = 0; i < k; i++) {
        tasks[i] = (at_task_t){&g, peers[i], dir, budget, NULL, 0, 0, 0};
        args[i] = &tasks[i];
    }
    int rc = run_all(readdir_at_task, args, k, &g);
    for (int i = 0; i < k; i++) {
        if (rc) {
            for (size_t j = 0; j < tasks[i].n; j++) free(tasks[i].ents[j].name);
            free(tasks[i].ents);
            continue;
        }
        ents[i] = tasks[i].ents;
        n[i] = tasks[i].n;
        total[i] = tasks[i].total;
        more[i] = tasks[i].more;
    }
    return rc ? rc : k;
}

static int mdt_child_count(const char *dir, uint64_t *n) {
    dir_task_t tasks[MAX_PEERS];
    int k;
    int rc = mdt_fan_out(dir, child_count_task, tasks, &k);
    if (rc) return rc;
    uint64_t total = 0;
    for (int i = 0; i < k; i++) total += tasks[i].count;
    *n = total;
    return 0;
}

/* ---------------------------------------------------------------- layout */
typedef struct { const uint8_t *data; size_t len; roce_mem_t *mem; } wseg_t;  /* mem: device memory, else NULL */

/* Erasure-coded files (ROCEPOOL_EC_K=k, for paths containing
 * ROCEPOOL_EC_MATCH): every k consecutive stripes are a group with one parity
 * stripe (their XOR), the k+1 of them on different servers, so the bytes of
 * a file survive one server. What the leading IO500 Production entries do
 * for bulk data (DAOS EC_16P1 on Aurora and SuperMUC-NG, 16+2 on WekaIO)
 * where their metadata and ior-hard are two copies. k is in the top byte of
 * the layout's stripe offset: the MDT keeps that number as it is, and every
 * client reads the same layout out of it. */
#define EC_K(a) ((int)((a)->so >> 24))
#define EC_SO(a) ((uint64_t)((a)->so & 0xffffffu))
static int g_ec_k;                 /* 0: off */
static char g_ec_match[256];
static int g_ec_order[MAX_PEERS];  /* position -> OST: consecutive positions are different hosts */
static pthread_once_t g_ec_once = PTHREAD_ONCE_INIT;
static atomic_ullong g_ec_parity_writes, g_ec_recomputed, g_ec_rebuilt_reads, g_ec_repaired;
static int g_ec_repair;  /* ROCEPOOL_EC_REPAIR=1: what a read had to rebuild is written back to its server */
static void ec_stats_print(void) {  /* ROCEPOOL_EC_STATS=1: at exit */
    fprintf(stderr, "rocepool: ec parity_writes=%llu recomputed=%llu rebuilt_reads=%llu repaired=%llu\n",
            (unsigned long long)atomic_load(&g_ec_parity_writes), (unsigned long long)atomic_load(&g_ec_recomputed),
            (unsigned long long)atomic_load(&g_ec_rebuilt_reads), (unsigned long long)atomic_load(&g_ec_repaired));
}
static void ec_init(void) {
    const char *e = getenv("ROCEPOOL_EC_K");
    int k = e ? atoi(e) : 0, n = cfg.nost, hosts = 0, host_of[MAX_PEERS], taken[MAX_PEERS] = {0};
    const char *m = getenv("ROCEPOOL_EC_MATCH");
    snprintf(g_ec_match, sizeof(g_ec_match), "%s", m && *m ? m : "/ior-easy");
    for (int i = 0; i < n; i++) g_ec_order[i] = i;
    /* the hosts, by the address up to its port (a pair: its first address) */
    for (int i = 0; i < n; i++) {
        size_t li = strcspn(cfg.ost[i], ",|"), hi = li;
        while (hi && cfg.ost[i][hi - 1] != ':') hi--;
        hi = hi ? hi - 1 : li;
        host_of[i] = -1;
        for (int j = 0; j < i && host_of[i] < 0; j++) {
            size_t lj = strcspn(cfg.ost[j], ",|"), hj = lj;
            while (hj && cfg.ost[j][hj - 1] != ':') hj--;
            hj = hj ? hj - 1 : lj;
            if (hi == hj && !memcmp(cfg.ost[i], cfg.ost[j], hi)) host_of[i] = host_of[j];
        }
        if (host_of[i] < 0) host_of[i] = hosts++;
    }
    const char *dom = getenv("ROCEPOOL_EC_DOMAIN");
    int domains = hosts;
    if (hosts < 2 || (dom && !strcmp(dom, "ost"))) {
        domains = n;  /* one host (a test), or asked for: every OST its own failure domain */
    } else {          /* round the hosts: one OST of each in turn */
        int pos = 0;
        while (pos < n)
            for (int h = 0; h < hosts && pos < n; h++)
                for (int i = 0; i < n; i++)
                    if (host_of[i] == h && !taken[i]) { taken[i] = 1; g_ec_order[pos++] = i; break; }
    }
    if (k > 63) k = 63;
    if (k > domains - 1) k = domains - 1;
    if (k > 0 && n % domains && domains != n) k = 0;  /* hosts with different numbers of OSTs: no rotation that keeps a group apart */
    g_ec_k = k > 0 ? k : 0;
    const char *rp = getenv("ROCEPOOL_EC_REPAIR");
    g_ec_repair = g_ec_k && rp && atoi(rp) > 0;
    const char *rb = getenv("ROCEPOOL_EC_REBUILT");
    if (g_ec_k && rb && atoi(rb) > 0) {  /* tools/ec_repair.py, after a pass without an error: the servers have it all again */
        int ok = 0;
        for (int i = 0; i < n; i++) ok += rp_ost_put(&g_osts[i], ".rocepool-ec-rebuilt", (const uint8_t *)"1", 1, -1, NULL) == 0;
        fprintf(stderr, "rocepool: ec rebuilt told to %d of %d servers\n", ok, n);
    }
    if (g_ec_k && getenv("ROCEPOOL_EC_STATS")) atexit(ec_stats_print);
    if (e && atoi(e) > 0)
        fprintf(stderr, "rocepool: erasure coding %d+1 over %d %s for paths with \"%s\"%s\n", g_ec_k, domains,
                domains == n ? "OSTs" : "hosts", g_ec_match, g_ec_k ? "" : " -- OFF: needs k+1 failure domains");
}
static int ec_pos(const attr_t *a, uint64_t g, int i) {
    pthread_once(&g_ec_once, ec_init);
    return g_ec_order[(EC_SO(a) + g * (uint64_t)(EC_K(a) + 1) + (uint64_t)i) % (uint64_t)cfg.nost];
}

int ost_for_stripe(const attr_t *a, uint64_t idx) {
    int k = EC_K(a);
    if (k) return ec_pos(a, idx / (uint64_t)k, (int)(idx % (uint64_t)k));
    uint64_t obj = idx % a->sc;
    return (int)((a->so + obj) % (uint64_t)cfg.nost);
}

void stripe_key(char *out, size_t n, const char *path, uint64_t idx) {
    snprintf(out, n, "%s.stripe.%08llu", path, (unsigned long long)idx);
}
static void parity_key(char *out, size_t n, const char *path, uint64_t g) {
    snprintf(out, n, "%s.parity.%08llu", path, (unsigned long long)g);
}

static void ec_xor(uint8_t *dst, const uint8_t *src, size_t n) {
    size_t i = 0;
    for (; i + 8 <= n; i += 8) {
        uint64_t x, y;
        memcpy(&x, dst + i, 8);
        memcpy(&y, src + i, 8);
        x ^= y;
        memcpy(dst + i, &x, 8);
    }
    for (; i < n; i++) dst[i] ^= src[i];
}

/* a server that did not answer a read: its stripes come from their groups
 * for a while, without asking it again each time */
static atomic_llong g_ec_down_until[MAX_PEERS];
static long long ec_now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}
static int ec_down(int ost) { return atomic_load(&g_ec_down_until[ost]) > ec_now_ms(); }
static int ec_any_down(void) {
    for (int i = 0; i < cfg.nost; i++) if (ec_down(i)) return 1;
    return 0;
}
/* one whole stripe (or the parity of group g when idx < 0) into buf[ss],
 * zeros where it has no bytes; 0, or the error of a server that is away */
static int ec_fetch(const char *path, const attr_t *a, int64_t idx, uint64_t g, uint8_t *buf) {
    char key[4200];
    int ost;
    if (idx < 0) { parity_key(key, sizeof(key), path, g); ost = ec_pos(a, g, EC_K(a)); }
    else { stripe_key(key, sizeof(key), path, (uint64_t)idx); ost = ost_for_stripe(a, (uint64_t)idx); }
    memset(buf, 0, a->ss);
    if (ec_down(ost)) return -EHOSTDOWN;
    rp_resp_t r;
    uint64_t ver;
    int rc = rp_ost_read_at(&g_osts[ost], key, 0, (uint32_t)a->ss, 0, &ver, &r);
    if (rc == -ENOENT) return 0;
    if (rc == -ENODATA) return rc;  /* the server is there and says it may have lost this one */
    if (rc) { atomic_store(&g_ec_down_until[ost], ec_now_ms() + 5000); return rc; }
    size_t got = r.vlen >= 8 ? r.vlen - 8 : 0;
    if (got > a->ss) got = a->ss;
    memcpy(buf, r.val + 8, got);
    rp_resp_free(&r);
    return 0;
}

static int ec_put_parity(const char *path, const attr_t *a, uint64_t g, const uint8_t *par) {
    char key[4200];
    parity_key(key, sizeof(key), path, g);
    atomic_fetch_add(&g_ec_parity_writes, 1);
    return rp_ost_put(&g_osts[ec_pos(a, g, EC_K(a))], key, par, a->ss, -1, NULL);
}

/* the parity of group g from its stripes as the servers have them */
static int ec_recompute(const char *path, const attr_t *a, uint64_t g) {
    int k = EC_K(a), rc = 0;
    uint8_t *par = xmalloc(a->ss), *buf = xmalloc(a->ss);
    memset(par, 0, a->ss);
    for (int i = 0; i < k && !rc; i++) {
        uint64_t idx = g * (uint64_t)k + (uint64_t)i;
        rc = ec_fetch(path, a, (int64_t)idx, g, buf);
        if (rc) {  /* its server is away or not whole: past the end of the file there is nothing it could have had */
            attr_t cur;
            if (fs_getattr(path, &cur) == 0 && idx * a->ss >= cur.size) { rc = 0; continue; }
        }
        if (!rc) ec_xor(par, buf, a->ss);
    }
    if (!rc) rc = ec_put_parity(path, a, g, par);
    atomic_fetch_add(&g_ec_recomputed, 1);
    free(par);
    free(buf);
    return rc;
}

/* The groups being written. In a file this process has written from empty,
 * a group that gets whole stripes, each once, in any order (the write-behind
 * sends them in parallel) has its parity folded as the bytes go by: no read
 * back. Anything else -- a part of a stripe, a stripe again, bytes in device
 * memory, a group whose parity went out already, a file that had bytes
 * before -- marks the group, and its parity is made from the stripes at the
 * next flush. Several processes writing one coded file each make the parity
 * of what they touched at their flush; the last flush leaves it right. */
static pthread_mutex_t g_ecg_lk = PTHREAD_MUTEX_INITIALIZER;
typedef struct ecf {
    struct ecf *next;
    char *path;
    int pristine;        /* empty when this process first wrote it */
    uint64_t *closed;    /* bit per group: its parity went out */
    uint64_t nwords;
    int pend;            /* parities of this file on their way in the background */
    int err;             /* the first one that failed: the next flush reports it */
} ecf_t;
static ecf_t *g_ecf[256];
static ecf_t *ecf_get(const char *path, uint64_t size_now, int create) {  /* g_ecg_lk held */
    ecf_t **b = &g_ecf[sha256_u64(path) % 256];
    for (ecf_t *f = *b; f; f = f->next)
        if (!strcmp(f->path, path)) return f;
    if (!create) return NULL;
    ecf_t *f = calloc(1, sizeof(*f));
    f->path = strdup(path);
    f->pristine = size_now == 0;
    f->next = *b;
    *b = f;
    return f;
}
static int ecf_closed(ecf_t *f, uint64_t g, int set) {  /* g_ecg_lk held */
    if (g / 64 >= f->nwords) {
        if (!set) return 0;
        uint64_t n = g / 64 + 64;
        f->closed = realloc(f->closed, n * 8);
        memset(f->closed + f->nwords, 0, (n - f->nwords) * 8);
        f->nwords = n;
    }
    int was = (int)(f->closed[g / 64] >> (g % 64) & 1);
    if (set) f->closed[g / 64] |= 1ull << (g % 64);
    return was;
}
typedef struct ecg {
    struct ecg *next;
    char *path;
    uint64_t g, mask;
    attr_t a;
    uint8_t *par;
    int dirty;
    int healed;  /* its members were looked at before this process changed it in place */
} ecg_t;
#define ECG_BUCKETS 256
static ecg_t *g_ecg[ECG_BUCKETS];
static ecg_t *ecg_get(const char *path, const attr_t *a, uint64_t g, int fresh) {  /* g_ecg_lk held */
    ecg_t **b = &g_ecg[(sha256_u64(path) + g) % ECG_BUCKETS];
    for (ecg_t *e = *b; e; e = e->next)
        if (e->g == g && !strcmp(e->path, path)) return e;
    ecg_t *e = calloc(1, sizeof(*e));
    e->path = strdup(path);
    e->g = g;
    e->a = *a;
    e->dirty = !fresh;
    e->next = *b;
    *b = e;
    return e;
}
static void ecg_drop(ecg_t *e) {  /* g_ecg_lk held */
    ecg_t **b = &g_ecg[(sha256_u64(e->path) + e->g) % ECG_BUCKETS];
    while (*b && *b != e) b = &(*b)->next;
    if (*b) *b = e->next;
    free(e->par);
    free(e->path);
    free(e);
}

/* The parity of a whole group goes out behind the writer's back: the writer
 * folds it and goes on with the next group; a few threads send. The queue is
 * short, so a writer that outruns them waits here instead of filling memory.
 * fsync/close wait for the file's parities and report what failed.
 * ROCEPOOL_EC_SENDERS=0: the writer sends each itself, as before. */
/* parity buffers go round: a fresh megabyte from the allocator each group is
 * a mapping made, faulted in page by page and unmapped again */
static uint8_t *g_ecb[32];
static int g_ecb_n;
static size_t g_ecb_ss;
static uint8_t *ecb_get(size_t ss) {  /* g_ecg_lk held; not zeroed */
    if (g_ecb_n && g_ecb_ss == ss) return g_ecb[--g_ecb_n];
    return xmalloc(ss);
}
static void ecb_put(uint8_t *b, size_t ss) {  /* g_ecg_lk held */
    if (!b) return;
    if (g_ecb_ss != ss) { while (g_ecb_n) free(g_ecb[--g_ecb_n]); g_ecb_ss = ss; }
    if (g_ecb_n < 32) g_ecb[g_ecb_n++] = b; else free(b);
}
typedef struct ecq { struct ecq *next; char *path; attr_t a; uint64_t g; uint8_t *par; } ecq_t;
static ecq_t *g_ecq_head, *g_ecq_tail;
static int g_ecq_n, g_ecq_cap, g_ec_senders = -1;
static pthread_cond_t g_ecq_more = PTHREAD_COND_INITIALIZER, g_ecq_done = PTHREAD_COND_INITIALIZER;
static void *ecq_main(void *arg) {
    (void)arg;
    for (;;) {
        pthread_mutex_lock(&g_ecg_lk);
        while (!g_ecq_head) pthread_cond_wait(&g_ecq_more, &g_ecg_lk);
        ecq_t *q = g_ecq_head;
        g_ecq_head = q->next;
        if (!g_ecq_head) g_ecq_tail = NULL;
        pthread_mutex_unlock(&g_ecg_lk);
        int rc = ec_put_parity(q->path, &q->a, q->g, q->par);
        pthread_mutex_lock(&g_ecg_lk);
        g_ecq_n--;
        ecf_t *f = ecf_get(q->path, 1, 0);
        if (f) { f->pend--; if (rc && !f->err) f->err = rc; }
        ecb_put(q->par, q->a.ss);
        pthread_cond_broadcast(&g_ecq_done);
        pthread_mutex_unlock(&g_ecg_lk);
        free(q->path);
        free(q);
    }
    return NULL;
}
/* takes par; 0 when it is on its way (or went out: no sender threads) */
static int ec_send_parity(const char *path, const attr_t *a, uint64_t g, uint8_t *par) {
    pthread_mutex_lock(&g_ecg_lk);
    if (g_ec_senders < 0) {
        const char *e = getenv("ROCEPOOL_EC_SENDERS");
        int n = e ? atoi(e) : 2, made = 0;
        if (n > 16) n = 16;
        for (int i = 0; i < n; i++) {
            pthread_t t;
            pthread_attr_t at;
            pthread_attr_init(&at);
            pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
            if (!pthread_create(&t, &at, ecq_main, NULL)) made++;
            pthread_attr_destroy(&at);
        }
        g_ec_senders = made;
        g_ecq_cap = made * 4;
    }
    if (!g_ec_senders) {
        pthread_mutex_unlock(&g_ecg_lk);
        int rc = ec_put_parity(path, a, g, par);
        pthread_mutex_lock(&g_ecg_lk);
        ecb_put(par, a->ss);
        pthread_mutex_unlock(&g_ecg_lk);
        return rc;
    }
    while (g_ecq_n >= g_ecq_cap) pthread_cond_wait(&g_ecq_done, &g_ecg_lk);
    ecq_t *q = calloc(1, sizeof(*q));
    q->path = strdup(path);
    q->a = *a;
    q->g = g;
    q->par = par;
    if (g_ecq_tail) g_ecq_tail->next = q; else g_ecq_head = q;
    g_ecq_tail = q;
    g_ecq_n++;
    ecf_get(path, 1, 1)->pend++;
    pthread_cond_signal(&g_ecq_more);
    pthread_mutex_unlock(&g_ecg_lk);
    return 0;
}
/* g_ecg_lk held: the file's parities that are on their way have arrived; the error of one that did not */
static int ecf_settle(const char *path) {
    ecf_t *f;
    while ((f = ecf_get(path, 1, 0)) && f->pend > 0) pthread_cond_wait(&g_ecq_done, &g_ecg_lk);
    int rc = f ? f->err : 0;
    if (f) f->err = 0;
    return rc;
}

/* [off, off+len) of the file was written (segs: its bytes; NULL: not at hand) */
static int ec_wrote(const char *path, const attr_t *a, uint64_t off, const wseg_t *segs, int nsegs, size_t len) {
    int k = EC_K(a), rc = 0;
    if (!k || !len) return 0;
    uint64_t ss = a->ss, first = off / ss, last = (off + len - 1) / ss;
    int host = segs != NULL;
    for (int i = 0; host && i < nsegs; i++) if (segs[i].mem) host = 0;
    for (uint64_t idx = first; idx <= last; idx++) {
        uint64_t g = idx / (uint64_t)k, s0 = idx * ss;
        int whole = off <= s0 && off + len >= s0 + ss;
        uint8_t *full = NULL;
        pthread_mutex_lock(&g_ecg_lk);
        ecf_t *f = ecf_get(path, a->size, 1);
        ecg_t *e = ecg_get(path, a, g, f->pristine && !ecf_closed(f, g, 0));
        uint64_t bit = 1ull << (idx % (uint64_t)k);
        if (e->dirty || !whole || !host || (e->mask & bit)) {
            e->dirty = 1;
        } else {
            int first_in = !e->par;  /* the group's first stripe is its parity so far: copied, not folded into zeros */
            if (first_in) e->par = ecb_get(ss);
            uint64_t at = off;  /* the stripe's bytes, out of the segments */
            for (int i = 0; i < nsegs; i++) {
                uint64_t lo = at > s0 ? at : s0, hi = at + segs[i].len < s0 + ss ? at + segs[i].len : s0 + ss;
                if (lo < hi && first_in) memcpy(e->par + (lo - s0), segs[i].data + (lo - at), (size_t)(hi - lo));
                else if (lo < hi) ec_xor(e->par + (lo - s0), segs[i].data + (lo - at), (size_t)(hi - lo));
                at += segs[i].len;
            }
            e->mask |= bit;
            if (e->mask == (k == 64 ? ~0ull : (1ull << k) - 1)) {  /* the group is whole: its parity goes out now */
                full = e->par;
                e->par = NULL;
                ecf_closed(f, g, 1);
                ecg_drop(e);
            }
        }
        pthread_mutex_unlock(&g_ecg_lk);
        if (full) {
            int r2 = ec_send_parity(path, a, g, full);
            if (r2 && !rc) rc = r2;
        }
    }
    return rc;
}

static void ecf_forget(const char *path) {  /* truncated or removed: what this process knew of it is over */
    if (!g_ec_k) return;
    pthread_mutex_lock(&g_ecg_lk);
    ecf_settle(path);  /* a parity still on its way would land after the delete */
    ecf_t **b = &g_ecf[sha256_u64(path) % 256];
    while (*b && strcmp((*b)->path, path)) b = &(*b)->next;
    if (*b) {
        ecf_t *f = *b;
        *b = f->next;
        free(f->closed);
        free(f->path);
        free(f);
    }
    pthread_mutex_unlock(&g_ecg_lk);
}

/* fsync/close: the parity of every group of the file that is still open */
static int ec_flush(const char *path) {
    if (!g_ec_k) return 0;
    pthread_mutex_lock(&g_ecg_lk);
    int rc = ecf_settle(path);  /* before a group is made again from its stripes: an older parity of it must not land after */
    pthread_mutex_unlock(&g_ecg_lk);
    for (;;) {
        ecg_t *e = NULL;
        uint8_t *par = NULL;
        uint64_t g = 0;
        attr_t a;
        int dirty = 0;
        pthread_mutex_lock(&g_ecg_lk);
        for (int b = 0; b < ECG_BUCKETS && !e; b++)
            for (ecg_t *x = g_ecg[b]; x; x = x->next)
                if (!strcmp(x->path, path)) { e = x; break; }
        if (e) {
            g = e->g;
            a = e->a;
            dirty = e->dirty;
            par = e->par;
            e->par = NULL;
            ecf_closed(ecf_get(path, 1, 1), g, 1);  /* what comes to this group after this marks it */
            ecg_drop(e);
        }
        pthread_mutex_unlock(&g_ecg_lk);
        if (!e) break;
        int r2 = dirty || !par ? ec_recompute(path, &a, g) : ec_put_parity(path, &a, g, par);
        if (r2 && !rc) rc = r2;
        free(par);
    }
    pthread_mutex_lock(&g_ecg_lk);
    int r3 = ecf_settle(path);
    pthread_mutex_unlock(&g_ecg_lk);
    return rc ? rc : r3;
}

/* stripe idx from the others of its group and their parity, into acc[ss] */
static int ec_rebuild(const char *path, const attr_t *a, uint64_t idx, uint8_t *acc, uint8_t *buf) {
    int k = EC_K(a);
    uint64_t g = idx / (uint64_t)k;
    int rc = ec_fetch(path, a, -1, g, acc);
    for (int i = 0; i < k && !rc; i++) {
        uint64_t o = g * (uint64_t)k + (uint64_t)i;
        if (o == idx) continue;
        rc = ec_fetch(path, a, (int64_t)o, g, buf);
        if (!rc) ec_xor(acc, buf, a->ss);
    }
    return rc;
}

/* Before bytes of a coded file are changed in place: a group with a member
 * its server does not have (a replacement not rebuilt yet, a standby that
 * took over) can give that member back only while its parity matches the
 * other members -- and the write is about to change one of them. So the
 * member is rebuilt and put back on its server first. Where that cannot be
 * done (the server is away, or two are), the write is refused: gone through,
 * it would have cost the bytes of the missing member for good. Groups this
 * process writes for the first time in a file it made are not looked at. */
static int ec_heal_before(const char *path, const attr_t *a, uint64_t off, size_t len) {
    int k = EC_K(a), rc = 0;
    if (!k || !len || !a->size) return 0;
    uint64_t ss = a->ss, gs = ss * (uint64_t)k;
    uint8_t *acc = NULL, *buf = NULL;
    for (uint64_t g = off / gs; g * gs < off + len && g * gs < a->size && !rc; g++) {
        pthread_mutex_lock(&g_ecg_lk);
        ecf_t *f = ecf_get(path, a->size, 1);
        int skip = f->pristine && !ecf_closed(f, g, 0);
        if (!skip) {
            ecg_t *e = ecg_get(path, a, g, 0);
            e->dirty = 1;
            skip = e->healed;
            e->healed = 1;
        }
        pthread_mutex_unlock(&g_ecg_lk);
        if (skip) continue;
        for (int i = 0; i < k && !rc; i++) {
            uint64_t idx = g * (uint64_t)k + (uint64_t)i;
            if (idx * ss >= a->size) break;
            char key[4200];
            stripe_key(key, sizeof(key), path, idx);
            int ost = ost_for_stripe(a, idx);
            rp_resp_t r;
            uint64_t ver;
            int r1 = rp_ost_read_at(&g_osts[ost], key, 0, 1, 0, &ver, &r);
            if (!r1) { rp_resp_free(&r); continue; }
            if (r1 == -ENOENT) continue;  /* a hole, on a server that has all it should */
            if (!acc) { acc = xmalloc(ss); buf = xmalloc(ss); }
            rc = ec_rebuild(path, a, idx, acc, buf);
            size_t have = a->size - idx * ss < ss ? (size_t)(a->size - idx * ss) : (size_t)ss;
            int any = 0;
            for (size_t j = 0; j < have && !any; j++) any = acc[j] != 0;
            if (!rc && any) rc = rp_ost_put(&g_osts[ost], key, acc, have, -1, NULL);
            if (!rc) atomic_fetch_add(&g_ec_repaired, 1);
            if (rc) rc = -EIO;
        }
    }
    free(acc);
    free(buf);
    return rc;
}

/* [off, off+len) of an erasure-coded file, a stripe at a time, every stripe
 * of a server that is away -- or that says it may have lost it -- from the
 * rest of its group. With ROCEPOOL_EC_REPAIR=1 what was rebuilt is written
 * back, and a group's parity that is not there is made again: reading every
 * file through once is the rebuild of a replaced server
 * (tools/ec_repair.py). */
static int ec_read(const char *path, const attr_t *a, uint64_t off, size_t len, uint8_t *out) {
    pthread_mutex_lock(&g_ecg_lk);
    ecf_settle(path);  /* a group is rebuilt from its parity: the ones this process still has on their way first */
    pthread_mutex_unlock(&g_ecg_lk);
    int k = EC_K(a), rc = 0;
    uint64_t ss = a->ss, end = off + len;
    uint8_t *buf = xmalloc(ss), *acc = xmalloc(ss);
    for (uint64_t idx = off / ss; idx * ss < end && !rc; idx++) {
        uint64_t s0 = idx * ss, lo = off > s0 ? off : s0, hi = end < s0 + ss ? end : s0 + ss, g = idx / (uint64_t)k;
        rc = ec_fetch(path, a, (int64_t)idx, g, acc);
        if (rc) {  /* the others of its group and their parity */
            atomic_fetch_add(&g_ec_rebuilt_reads, 1);
            rc = ec_rebuild(path, a, idx, acc, buf);
            size_t have = s0 >= a->size ? 0 : a->size - s0 < ss ? (size_t)(a->size - s0) : (size_t)ss;
            int any = 0;
            for (size_t i = 0; i < have && !any; i++) any = acc[i] != 0;
            if (!rc && g_ec_repair && any) {  /* back where it belongs (a hole stays a hole) */
                char key[4200];
                stripe_key(key, sizeof(key), path, idx);
                if (rp_ost_put(&g_osts[ost_for_stripe(a, idx)], key, acc, have, -1, NULL) == 0)
                    atomic_fetch_add(&g_ec_repaired, 1);
            }
        }
        if (!rc) memcpy(out + (lo - off), acc + (lo - s0), (size_t)(hi - lo));
        if (!rc && g_ec_repair && ((idx + 1) % (uint64_t)k == 0 || (idx + 1) * ss >= a->size)) {
            if (ec_fetch(path, a, -1, g, buf) != 0 && ec_recompute(path, a, g) == 0)  /* the group's parity was the lost one */
                atomic_fetch_add(&g_ec_repaired, 1);
        }
    }
    free(buf);
    free(acc);
    return rc;
}

static void choose_layout(const char *path, attr_t *lay) {
    memset(lay, 0, sizeof(*lay));
    int count = cfg.stripe_count <= 0 ? cfg.nost : (cfg.stripe_count > cfg.nost ? cfg.nost : cfg.stripe_count);
    lay->has_layout = 1;
    lay->sc = (uint32_t)count;
    lay->ss = cfg.stripe_size;
    lay->so = (uint32_t)(sha256_u64(path) % (uint64_t)cfg.nost);
    pthread_once(&g_ec_once, ec_init);
    if (g_ec_k && strstr(path, g_ec_match)) {
        lay->sc = (uint32_t)cfg.nost;
        lay->so |= (uint32_t)g_ec_k << 24;
    }
}

/* ---------------------------------------------------------------- namespace */
/* ------------------------------------------------------------ stat-ahead
 * A thread that asks for the attributes of names ending in consecutive
 * numbers -- data.17, data.18, data.19: a job walking its own output, an
 * image set, mdtest's file.mdtest.3.<i> -- will ask for the next ones. From
 * the third in a row the lookups for the following names go out together,
 * one batch (MDT op 16 of lookups) to each MDT that holds some of them, and
 * the answers wait in the attribute cache exactly as a lookup's own does
 * (ROCEPOOL_ATTR_TTL; no attribute cache, no stat-ahead). The window starts
 * at 16 names and doubles to ROCEPOOL_STATAHEAD_MAX (256; 0 = off) while
 * the names it guessed exist; a batch that found none of them ends it.
 *
 * 2 x hpc6id.32xlarge: a lookup is ~85 us for a rank and 2.2 us of handler
 * on its MDT, and mdtest's two stat phases are one lookup per file. */
#define SA_START 16
#define MDT_BATCH_NAMES 1024   /* the MDT's limit on one batch (MDT_BATCH_MAX) */
static int g_sa_max = -1;                    /* names per window; 0 = off */
static _Atomic int g_sa_unsupported;         /* an MDT that does not take lookups in a batch */
static atomic_ullong g_sa_batches, g_sa_names, g_sa_found;
static __thread struct {
    char prefix[4096];     /* the path up to the trailing number */
    size_t plen;
    uint64_t last, end;    /* the last number missed; the last one fetched ahead */
    int run, window;
} tl_sa;

void rp_statahead_stats(uint64_t *batches, uint64_t *names, uint64_t *found) {
    *batches = atomic_load(&g_sa_batches);
    *names = atomic_load(&g_sa_names);
    *found = atomic_load(&g_sa_found);
}

/* path = prefix + decimal number (no leading zeros): 1 and the split */
static int sa_split(const char *path, size_t *plen, uint64_t *num) {
    size_t n = strlen(path), i = n;
    while (i > 0 && path[i - 1] >= '0' && path[i - 1] <= '9') i--;
    if (i == n || n - i > 18 || i == 0 || n >= 4000) return 0;
    if (path[i] == '0' && n - i > 1) return 0;
    *plen = i;
    *num = strtoull(path + i, NULL, 10);
    return 1;
}

/* the lookups of prefix<first> .. prefix<first+count-1>, batched per MDT;
 * what exists goes into the attribute cache. Returns the first one's own
 * result (0 / -ENOENT / an error) in *rc0 and a; -1 when nothing was sent
 * (the caller looks the one name up itself). *found: how many of the others exist. */
static int sa_fetch(const char *prefix, size_t plen, uint64_t first, int count, attr_t *a, int *rc0, int *found) {
    char path[4128];
    memcpy(path, prefix, plen);
    int *mi = xmalloc((size_t)count * sizeof(int));
    for (int i = 0; i < count; i++) {
        snprintf(path + plen, sizeof(path) - plen, "%llu", (unsigned long long)(first + (uint64_t)i));
        mi[i] = (int)(mdt_for(path) - g_mdts);
    }
    *found = 0;
    *rc0 = -EIO;
    int sent = 0;
    size_t cap = (size_t)count * (plen + 32) + 16;
    uint8_t *req = xmalloc(cap);
    for (int pass = 0; pass < cfg.nmdt; pass++) {
        int m = (mi[0] + pass) % cfg.nmdt;   /* the asked name's MDT first */
        size_t o = 5;
        uint32_t cnt = 0;
        for (int i = 0; i < count; i++) {
            if (mi[i] != m) continue;
            int kl = snprintf(path + plen, sizeof(path) - plen, "%llu", (unsigned long long)(first + (uint64_t)i)) + (int)plen;
            uint32_t k32 = (uint32_t)kl, v32 = 1;
            memcpy(req + o, &k32, 4);
            memcpy(req + o + 4, &v32, 4);
            memcpy(req + o + 8, path, (size_t)kl);
            req[o + 8 + kl] = 1;   /* lookup */
            o += 8 + (size_t)kl + 1;
            cnt++;
        }
        if (!cnt) continue;
        req[0] = 16;
        memcpy(req + 1, &cnt, 4);
        resp_t r;
        int rc = mdt_rpc(&g_mdts[m], "", req, o, NULL, 0, &r);
        if (rc || r.op != OP_MDT_OK) {
            if (!rc) resp_free(&r);
            if (pass == 0) { free(req); free(mi); return -1; }
            continue;   /* the others' answers stay; these names are looked up one by one */
        }
        sent = 1;
        atomic_fetch_add(&g_sa_batches, 1);
        atomic_fetch_add(&g_sa_names, cnt);
        size_t q = 0;
        for (int i = 0; i < count && q + 5 <= r.vlen; i++) {
            if (mi[i] != m) continue;
            uint8_t st = r.val[q];
            uint32_t len;
            memcpy(&len, r.val + q + 1, 4);
            if (len > r.vlen - q - 5) break;
            const uint8_t *b = r.val + q + 5;
            q += 5 + len;
            attr_t e;
            if (st == 0 && decode_entry(b, len, &e)) {
                snprintf(path + plen, sizeof(path) - plen, "%llu", (unsigned long long)(first + (uint64_t)i));
                if (i == 0) { *a = e; *rc0 = 0; }
                else { ac_put(path, &e); (*found)++; }
            } else if (st == 1 && len >= 14 && !memcmp(b, "UNSUPPORTED_OP", 14)) {
                atomic_store(&g_sa_unsupported, 1);   /* an older MDT: never again */
                resp_free(&r);
                free(req);
                free(mi);
                return -1;
            } else if (i == 0) {
                *rc0 = st == 1 ? mdt_errno((const char *)b) : -EIO;
            }
        }
        resp_free(&r);
    }
    free(req);
    free(mi);
    atomic_fetch_add(&g_sa_found, (unsigned long long)*found);
    return sent ? 0 : -1;
}

/* a cache miss for path: 1 when stat-ahead answered it (*rc and a set) */
static int sa_miss(const char *path, attr_t *a, int *rc) {
    if (g_sa_max < 0) {
        const char *v = getenv("ROCEPOOL_STATAHEAD_MAX");
        int n = v && *v ? atoi(v) : 256;
        g_sa_max = n < 0 ? 0 : n > MDT_BATCH_NAMES ? MDT_BATCH_NAMES : n;
    }
    if (!g_sa_max || cfg.attr_ttl <= 0 || atomic_load(&g_sa_unsupported)) return 0;
    size_t plen;
    uint64_t num;
    if (!sa_split(path, &plen, &num)) { tl_sa.run = 0; return 0; }
    int same = tl_sa.run && plen == tl_sa.plen && !memcmp(path, tl_sa.prefix, plen);
    /* the next one, or one inside the window fetched ahead (it did not
     * exist then, or the cache was emptied since) */
    if (same && num > tl_sa.last && num <= (tl_sa.end > tl_sa.last ? tl_sa.end : tl_sa.last) + 1) {
        tl_sa.run++;
    } else {
        memcpy(tl_sa.prefix, path, plen);
        tl_sa.plen = plen;
        tl_sa.run = 1;
        tl_sa.window = SA_START;
        tl_sa.end = 0;
    }
    tl_sa.last = num;
    if (tl_sa.run < 3) return 0;
    int w = tl_sa.window > g_sa_max ? g_sa_max : tl_sa.window;
    if (w < 2) return 0;
    int found = 0;
    dc_flush_all();
    if (sa_fetch(tl_sa.prefix, plen, num, w, a, rc, &found)) return 0;
    tl_sa.end = num + (uint64_t)w - 1;
    if (found == 0) tl_sa.run = 0;                      /* nothing ahead: the end of the series */
    else if (found >= w - 1 && tl_sa.window < g_sa_max) tl_sa.window *= 2;
    return 1;
}

int fs_getattr(const char *path, attr_t *a) {
    if (!*path) {
        memset(a, 0, sizeof(*a));
        a->is_dir = 1;
        return 0;
    }
    int neg = 0;
    if (ac_get(path, a, &neg)) return neg ? -ENOENT : 0;
    int rc;
    if (!sa_miss(path, a, &rc)) rc = mdt_lookup(path, a);
    if (rc == 0) ac_put(path, a);
    else if (rc == -ENOENT) ac_put(path, NULL);
    return rc;
}

static int require_parent_dir(const char *path) {
    char par[4096];
    attr_t pa;
    int rc = fs_getattr(parent_of(path, par, sizeof(par)), &pa);
    if (rc == -ENOENT) {
        /* maybe only this client's cached "not there": another client can
         * have created the directory since (two nodes doing mkdir -p of the
         * same tree). Ask the MDT before refusing. */
        ac_del(par);
        rc = fs_getattr(par, &pa);
    }
    if (rc) return rc;
    return pa.is_dir ? 0 : -ENOTDIR;
}

int fs_mkdir(const char *path, attr_t *a) {
    int rc = require_parent_dir(path);
    if (rc) return rc;
    rc = mdt_create(path, 1, 1, NULL, a);
    if (rc == 0) ac_put(path, a);
    else if (rc == -EEXIST) ac_del(path);  /* the MDT says it exists: a cached "not there" is stale */
    return rc;
}

int fs_create_file_excl(const char *path, int exclusive, attr_t *a) {
    int rc = require_parent_dir(path);
    if (rc) return rc;
    attr_t lay;
    choose_layout(path, &lay);
    rc = mdt_create(path, 0, exclusive, &lay, a);
    if (rc == -EEXIST) ac_del(path);  /* it exists: a cached "not there" is stale */
    if (rc == -EEXIST && !exclusive) return -EISDIR;  /* exists as a directory */
    if (rc == 0) ac_put(path, a);
    return rc;
}

int fs_create_file(const char *path, attr_t *a) { return fs_create_file_excl(path, 0, a); }

/* open(O_CREAT) without O_EXCL / O_TRUNC / O_APPEND (deferred creates,
 * above): 0 and the attributes the file will have when created, sending
 * nothing -- or, deferral off, the ordinary create */
int fs_create_deferred(const char *path, attr_t *a) {
    if (!g_defer_create) return fs_create_file_excl(path, 0, a);
    int rc = require_parent_dir(path);  /* answered from the cache in a directory already seen */
    if (rc) return rc;
    attr_t lay;
    memset(&lay, 0, sizeof(lay));
    choose_layout(path, &lay);
    pthread_mutex_lock(&g_dc_lk);
    int dup = 0;
    for (size_t i = 0; i < g_dc_n && !dup; i++) dup = !strcmp(g_dc[i].path, path);
    if (!dup) {
        if (g_dc_n == g_dc_cap) {
            g_dc_cap = g_dc_cap ? 2 * g_dc_cap : 8;
            g_dc = xrealloc(g_dc, g_dc_cap * sizeof(*g_dc));
        }
        g_dc[g_dc_n].path = strdup(path);
        g_dc[g_dc_n].lay = lay;
        g_dc_n++;
        atomic_fetch_add(&g_dc_count, 1);
    }
    pthread_mutex_unlock(&g_dc_lk);
    ac_del(path);  /* a cached "not there" is about to be wrong */
    memset(a, 0, sizeof(*a));
    a->has_layout = lay.has_layout;
    a->sc = lay.sc;
    a->ss = lay.ss;
    a->so = lay.so;
    a->inl = cfg.inline_ok;
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    a->mtime = a->ctime = (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
    return 0;
}

/* a file's pending create, if it has one, sent now as an ordinary one (a
 * close of a file never written: it must exist after the close) */
int fs_create_pending(const char *path) {
    attr_t lay, a;
    if (!dc_take(path, &lay)) return 0;
    int rc = mdt_create(path, 0, 0, &lay, &a);
    atomic_fetch_add(&g_dc_plain, 1);
    if (rc == 0) ac_put(path, &a);
    return rc == -EEXIST ? -EISDIR : rc;
}

int fs_rmdir(const char *path) {
    /* its children's unlinks (on every MDT) durable before the directory's */
    int rc = rpfs_commit();
    if (rc) return rc;
    attr_t a;
    rc = fs_getattr(path, &a);
    if (rc) return rc;
    if (!a.is_dir) return -ENOTDIR;
    uint64_t n = 0;
    rc = mdt_child_count(path, &n);
    if (rc) return rc;
    if (n) return -ENOTEMPTY;
    rc = mdt_unlink(path, 1, &a);
    if (rc == 0 || rc == -ENOENT) ac_put(path, NULL);
    return rc;
}

/* ---------------------------------------------------------------- OST commits
 * ROCEPOOL_OST_ASYNC=1: stripe writes go flagged RQF_ASYNC, and a durable
 * OST replies once the bytes are on its tier and the log record appended,
 * with its epoch and the record's log position (rocepool_servers.c
 * ost_async). Per OST this process keeps the highest such position and the
 * epoch; fsync, close and exit send OP_OST_COMMIT to each OST with one
 * (rpfs_ost_commit), replied to once its log is durable through it. A changed
 * epoch -- the OST restarted with this process's writes maybe not on disk --
 * fails that fsync / close with EIO. */
typedef struct {
    pthread_mutex_t lk;
    uint64_t epoch, pending;  /* pending: highest log position not known durable; 0 none */
    int lost;
} ost_track_t;
static ost_track_t g_ot[MAX_PEERS];
static int g_ost_async;
static atomic_ullong g_ost_async_writes, g_ost_barriers, g_ost_lost;

static void ot_note(int i, uint64_t epoch, uint64_t lsn) {
    ost_track_t *t = &g_ot[i];
    pthread_mutex_lock(&t->lk);
    if (t->pending && t->epoch != epoch) t->lost = 1;  /* restarted since an earlier write */
    t->epoch = epoch;
    if (lsn > t->pending) t->pending = lsn;
    pthread_mutex_unlock(&t->lk);
    atomic_fetch_add(&g_ost_async_writes, 1);
}

static int ot_barrier(int i) {
    ost_track_t *t = &g_ot[i];
    pthread_mutex_lock(&t->lk);
    uint64_t want = t->pending, ep = t->epoch;
    int lost = t->lost;
    t->lost = 0;
    pthread_mutex_unlock(&t->lk);
    if (lost) {
        atomic_fetch_add(&g_ost_lost, 1);
        return -EIO;
    }
    if (!want) return 0;
    rp_resp_t r;
    int rc = rp_rpc(&g_osts[i], RP_OST_COMMIT, "", NULL, 0, NULL, 0, &r);
    atomic_fetch_add(&g_ost_barriers, 1);
    if (rc) return -EIO;
    uint64_t rep = 0, upto = 0;
    if (r.op == RP_OST_COMMIT_OK && r.vlen >= 16) {
        memcpy(&rep, r.val, 8);
        memcpy(&upto, r.val + 8, 8);
    } else {
        rc = -EIO;
    }
    rp_resp_free(&r);
    if (rc) return rc;
    pthread_mutex_lock(&t->lk);
    if (rep != ep || t->epoch != ep) {  /* this OST restarted: what it acknowledged early may be gone */
        t->pending = 0;
        t->lost = 0;
        rc = -EIO;
    } else if (t->pending <= upto) {
        t->pending = 0;  /* else a write noted meanwhile: the next barrier */
    }
    pthread_mutex_unlock(&t->lk);
    if (rc) atomic_fetch_add(&g_ost_lost, 1);
    return rc;
}

/* every OST this process has early-acknowledged writes on (all: every OST) */
int rpfs_ost_commit(int all) {
    if (!g_ost_async) return 0;
    int err = 0;
    for (int i = 0; i < cfg.nost; i++) {
        pthread_mutex_lock(&g_ot[i].lk);
        int any = g_ot[i].pending || g_ot[i].lost;
        pthread_mutex_unlock(&g_ot[i].lk);
        if (!any && !all) continue;
        if (!any) {  /* sync(): a barrier there all the same (other processes' writes) */
            rp_resp_t r;
            if (rp_rpc(&g_osts[i], RP_OST_COMMIT, "", NULL, 0, NULL, 0, &r) == 0) rp_resp_free(&r);
            else if (!err) err = -EIO;
            continue;
        }
        int rc = ot_barrier(i);
        if (rc && !err) err = rc;
    }
    return err;
}

void rpfs_ost_commit_stats(unsigned long long *writes, unsigned long long *barriers, unsigned long long *lost) {
    *writes = atomic_load(&g_ost_async_writes);
    *barriers = atomic_load(&g_ost_barriers);
    *lost = atomic_load(&g_ost_lost);
}

/* ---------------------------------------------------------------- striped data
 * A write is a list of segments, contiguous in file order: the kernel's
 * WRITE requests as they sit in their arena buffers (rocepool_client.h
 * rp_bulk_*), so a stripe assembled from up to 4 of them goes out with no
 * copy at all -- the OST RDMA READs each segment where it is. More pieces
 * than that (ior-hard: 22 x 47 KB per stripe) are gathered once into an
 * arena buffer, which is still read in place by the OST. */
#define WSEG_MAX 4

typedef struct {
    group_t *g;
    const char *path;
    const attr_t *a;
    uint64_t idx;
    uint64_t lo, hi;       /* within the stripe */
    rp_seg_t seg[WSEG_MAX];
    int nseg;
    uint8_t *gathered;     /* arena copy when the stripe had more than WSEG_MAX pieces */
} stripe_io_t;

static void stripe_write_task(void *arg) {
    stripe_io_t *t = arg;
    char key[4200];
    stripe_key(key, sizeof(key), t->path, t->idx);
    int oi = ost_for_stripe(t->a, t->idx);
    peer_t *p = &g_osts[oi];
    int rc;
    if (g_ost_async) rp_next_flags = RP_RQF_ASYNC;  /* durable at fsync / close (rpfs_ost_commit) */
    if (t->lo == 0 && t->hi == t->a->ss)
        rc = rp_ost_put_v(p, key, t->seg, t->nseg, -1, NULL);  /* whole stripe: blind PUT */
    else  /* one atomic WRITE_AT (was: stat/get/stat + CAS put, retried) */
        rc = rp_ost_write_at_v(p, key, t->lo, t->seg, t->nseg, NULL, NULL);
    rp_next_flags = 0;
    if (!rc && rp_last_tx_lsn) ot_note(oi, rp_last_tx_epoch, rp_last_tx_lsn);
    rp_bulk_free(t->gathered);
    group_done(t->g, rc);
}

/* the segments of a stripe's [lo, hi) (file offsets) out of the write's
 * segment list; gathers into arena memory when there are too many */
static void stripe_segments(stripe_io_t *t, uint64_t s_lo, uint64_t s_hi, const wseg_t *segs, int nsegs,
                            uint64_t off) {
    uint64_t pos = off;
    int n = 0, over = 0;
    for (int i = 0; i < nsegs; i++) {
        uint64_t a = pos, b = pos + segs[i].len;
        pos = b;
        if (b <= s_lo || a >= s_hi) continue;
        uint64_t lo = a > s_lo ? a : s_lo, hi = b < s_hi ? b : s_hi;
        if (n == WSEG_MAX) { over = 1; break; }
        t->seg[n++] = (rp_seg_t){ segs[i].data + (lo - a), (size_t)(hi - lo), segs[i].mem };
    }
    if (!over) { t->nseg = n; return; }
    size_t total = (size_t)(s_hi - s_lo);
    t->gathered = rp_bulk_alloc(total);
    if (!t->gathered) t->gathered = xmalloc(total);
    pos = off;
    for (int i = 0; i < nsegs; i++) {
        uint64_t a = pos, b = pos + segs[i].len;
        pos = b;
        if (b <= s_lo || a >= s_hi) continue;
        uint64_t lo = a > s_lo ? a : s_lo, hi = b < s_hi ? b : s_hi;
        memcpy(t->gathered + (lo - s_lo), segs[i].data + (lo - a), (size_t)(hi - lo));
    }
    t->seg[0] = (rp_seg_t){ t->gathered, total, NULL };
    t->nseg = 1;
}

/* One BATCH frame per OST, all OSTs in parallel. ok_missing: NOT_FOUND
 * sub-replies are fine (holes). */
typedef struct {
    group_t *g;
    int ost;
    rp_batch_t *b;
    int ok_missing;
    size_t limit;  /* bytes per frame; 0: half a frame */
    size_t from, to;  /* the items of b this task sends (to 0: all of them) */
    int async;     /* stripe writes: durable at fsync / close (RQF_ASYNC), as stripe_write_task's */
} batch_task_t;

/* a BATCH's reply, freed here: 0 or the first item's error */
static int batch_reply(int ost, rp_resp_t *r, int ok_missing, int async) {
    if (async && rp_last_tx_lsn) ot_note(ost, rp_last_tx_epoch, rp_last_tx_lsn);
    size_t pos = 0;
    uint8_t op;
    const uint8_t *v;
    uint32_t vl;
    char code[32];
    int rc = 0;
    while (rp_batch_next(r, &pos, &op, &v, &vl, code, sizeof(code)) == 0)
        if (op == RP_ERROR && !(ok_missing && !strcmp(code, "NOT_FOUND"))) {
            rc = !strcmp(code, "NO_SPACE") ? -ENOSPC : -EIO;  /* a full tier is ENOSPC, as on a disk */
            break;
        }
    rp_resp_free(r);
    return rc;
}

static void batch_task(void *arg) {
    batch_task_t *t = arg;
    /* A huge file's truncate/unlink can list more stripes than fit in one
     * frame: send the items in chunks of at most half a frame each. */
    size_t limit = t->limit && t->limit < rp_frame_bytes / 2 ? t->limit : rp_frame_bytes / 2;
    size_t off = t->to ? t->from : 4, end = t->to ? t->to : t->b->len;
    int rc = 0;
    while (off < end && !rc) {
        rp_batch_t c;
        rp_batch_init(&c);
        while (off < end) {
            uint32_t kl, vl;
            memcpy(&kl, t->b->buf + off + 1, 4);
            memcpy(&vl, t->b->buf + off + 5, 4);
            size_t item = 9 + (size_t)kl + vl;
            if (c.n && c.len + item > limit) break;
            if (c.len + item > c.cap) {
                while (c.cap < c.len + item) c.cap *= 2;
                c.buf = xrealloc(c.buf, c.cap);
            }
            memcpy(c.buf + c.len, t->b->buf + off, item);
            c.len += item;
            c.n++;
            off += item;
        }
        rp_resp_t r;
        if (t->async) rp_next_flags = RP_RQF_ASYNC;
        rc = rp_batch_send(&g_osts[t->ost], &c, &r);
        rp_next_flags = 0;
        rp_batch_free(&c);
        if (!rc) rc = batch_reply(t->ost, &r, t->ok_missing, t->async);
    }
    group_done(t->g, rc);
}

static int run_batches_lim(rp_batch_t *per_ost, int ok_missing, size_t limit);
static int run_batches(rp_batch_t *per_ost, int ok_missing) { return run_batches_lim(per_ost, ok_missing, 0); }

/* ROCEPOOL_WRITE_BATCH_LANES: frames of small stripe writes a flush has in
 * flight per OST (default 1: one after the other, as #133 measured). A
 * rank's flush holds several frames' worth per OST -- 16 MiB dirty over 4
 * OSTs is 4 frames each -- and waited for each one's reply before sending
 * the next: on 2 x hpc6id.32xlarge (gh-50615975314) a frame took ~15 ms
 * (queue 1.9, pull 3.7, handler 2.9, the commit after it ~6). */
static int g_write_batch_lanes = 1;

static int run_batches_opt(rp_batch_t *per_ost, int ok_missing, size_t limit, int lanes, int async) {
    /* every OST's items cut into at most `lanes` runs of whole frames */
    size_t cap = (size_t)cfg.nost * (size_t)(lanes > 1 ? lanes : 1);
    batch_task_t *tasks = calloc(cap, sizeof(*tasks));
    void **args = xmalloc(cap * sizeof(void *));
    int n = 0;
    group_t g;
    for (int i = 0; i < cfg.nost; i++) {
        rp_batch_t *b = &per_ost[i];
        if (!b->n) continue;
        if (lanes <= 1 || !limit || b->len <= limit + 4) {
            tasks[n] = (batch_task_t){&g, i, b, ok_missing, limit, 0, 0, async};
            args[n] = &tasks[n]; n++;
            continue;
        }
        size_t share = (b->len - 4 + (size_t)lanes - 1) / (size_t)lanes;
        if (share < limit) share = limit;
        size_t off = 4, from = 4;
        while (off < b->len) {
            uint32_t kl, vl;
            memcpy(&kl, b->buf + off + 1, 4);
            memcpy(&vl, b->buf + off + 5, 4);
            off += 9 + (size_t)kl + vl;
            if (off - from >= share || off >= b->len) {
                tasks[n] = (batch_task_t){&g, i, b, ok_missing, limit, from, off, async};
                args[n] = &tasks[n]; n++;
                from = off;
            }
        }
    }
    int rc = 0;
    if (n) {
        group_init(&g, n);
        rc = run_all(batch_task, args, n, &g);
    }
    free(tasks);
    free(args);
    return rc;
}

/* BATCH frames assembled as they are sent: per OST a list, in arena memory.
 * What went through a growing list of items, the frames cut from it, the
 * request's head and the transport's buffer was copied five times. */
typedef struct { rp_batch_t *f; int n, cap; } frames_t;

typedef struct { group_t *g; int ost; frames_t *l; int from, step, async; } frames_task_t;

static void frames_task(void *arg) {
    frames_task_t *t = arg;
    int rc = 0;
    for (int i = t->from; i < t->l->n && !rc; i += t->step) {
        rp_resp_t r;
        if (t->async) rp_next_flags = RP_RQF_ASYNC;
        rc = rp_batch_send(&g_osts[t->ost], &t->l->f[i], &r);
        rp_next_flags = 0;
        rp_batch_free(&t->l->f[i]);
        if (!rc) rc = batch_reply(t->ost, &r, 0, t->async);
    }
    group_done(t->g, rc);
}

/* a WRITE_AT of t's bytes into its OST's current frame */
static void frames_add(frames_t *l, size_t limit, const char *key, const stripe_io_t *t) {
    size_t len = (size_t)(t->hi - t->lo), item = 9 + strlen(key) + 8 + len;
    rp_batch_t *b = l->n ? &l->f[l->n - 1] : NULL;
    if (!b || (b->n && b->len + item > limit)) {
        if (l->n == l->cap) { l->cap = l->cap ? 2 * l->cap : 8; l->f = xrealloc(l->f, (size_t)l->cap * sizeof(*l->f)); }
        b = &l->f[l->n++];
        rp_batch_init_bulk(b, limit > item + 4 ? limit : item + 4);
    }
    uint64_t lo = t->lo;
    if (t->nseg == 1) { rp_batch_add(b, RP_WRITE_AT, key, &lo, 8, t->seg[0].data, t->seg[0].len); return; }
    uint8_t *tmp = xmalloc(len);
    size_t o = 0;
    for (int k = 0; k < t->nseg; k++) { memcpy(tmp + o, t->seg[k].data, t->seg[k].len); o += t->seg[k].len; }
    rp_batch_add(b, RP_WRITE_AT, key, &lo, 8, tmp, len);
    free(tmp);
}

/* sends every OST's frames, `lanes` at a time, and frees them */
static int frames_run(frames_t *per, int lanes, int async) {
    if (lanes < 1) lanes = 1;
    frames_task_t *tasks = calloc((size_t)cfg.nost * (size_t)lanes, sizeof(*tasks));
    void **args = xmalloc((size_t)cfg.nost * (size_t)lanes * sizeof(void *));
    int n = 0, rc = 0;
    group_t g;
    for (int i = 0; i < cfg.nost; i++)
        for (int k = 0; k < lanes && k < per[i].n; k++) {
            tasks[n] = (frames_task_t){&g, i, &per[i], k, lanes, async};
            args[n] = &tasks[n]; n++;
        }
    if (n) {
        group_init(&g, n);
        rc = run_all(frames_task, args, n, &g);
    }
    for (int i = 0; i < cfg.nost; i++) {
        for (int k = 0; k < per[i].n; k++) if (per[i].f[k].buf) rp_batch_free(&per[i].f[k]);  /* not sent: an error before */
        free(per[i].f);
    }
    free(tasks);
    free(args);
    return rc;
}

static int run_batches_lim(rp_batch_t *per_ost, int ok_missing, size_t limit) {
    return run_batches_opt(per_ost, ok_missing, limit, 1, 0);
}

static uint64_t inline_hint(const attr_t *a) {
    static long lim = -1;
    if (lim < 0) {
        const char *v = getenv("ROCEPOOL_INLINE_MAX");
        lim = v && *v ? atol(v) : 32768;
        if (lim < 0) lim = 0;
    }
    return a->ss && a->ss < (uint64_t)lim ? a->ss : (uint64_t)lim;
}

/* Move an inline file to its stripes (protocol: fs/mdt_wire.py). Any number
 * of clients may run this at once, or finish a spill another one began. */
int fs_spill(const char *path) {
    int done = 0;
    for (int i = 0; i < CAS_MAX_ATTEMPTS && !done; i++) {
        attr_t a;
        resp_t r;
        const uint8_t *d;
        size_t n;
        int rc = mdt_inline_read(path, 1, 0, 0, &a, &r, &d, &n);
        if (rc) return rc;
        resp_free(&r);
        if (!a.inl) { done = 1; break; }  /* someone committed already */
        /* Frozen and empty: no inline bytes to move, so no stripe-0 PUT
         * (and no version token for one) -- commit straight away. A new file
         * whose first flush is above the inline limit (every shuffle output,
         * every file over 32 KiB) took 3 MDT + 2 OST round trips here for
         * nothing; frozen means no one can add inline bytes meanwhile. */
        if (a.size == 0 && n == 0) { done = 1; break; }
        char key[4200];
        stripe_key(key, sizeof(key), path, 0);
        peer_t *p = &g_osts[ost_for_stripe(&a, 0)];
        /* a version TOKEN, not "expected 0 = absent": a plain CAS could land
         * after this file was truncated/unlinked (stripe deleted -> absent
         * again) and recreated in between -- ABA */
        uint64_t v0 = 0;
        rc = rp_ost_vtoken(p, key, &v0);
        if (rc) return rc;
        rc = mdt_inline_read(path, 1, 0, 0, &a, &r, &d, &n);  /* still frozen AFTER reading v0? */
        if (rc) return rc;
        if (!a.inl) { resp_free(&r); done = 1; break; }
        rc = rp_ost_put_token(p, key, d, n, v0, NULL);
        resp_free(&r);
        if (rc == 0) done = 1;
        else if (rc != -EAGAIN) return rc;
    }
    /* Never commit without our PUT (or someone's commit) behind it: that
     * would publish a striped file whose stripe 0 lacks the inline bytes. */
    if (!done) return -EIO;
    attr_t a;
    int rc = mdt_spill_commit(path, &a);
    if (rc == 0) ac_put(path, &a);
    return rc;
}

/* the stripes [off, off+len) of a file falls in, written together (by
 * layout; the file's entry is not touched) */
static int write_stripes(const char *path, const attr_t *a, uint64_t off, const wseg_t *segs, int nsegs) {
    size_t len = 0;
    for (int i = 0; i < nsegs; i++) len += segs[i].len;
    if (!len) return 0;
    if (!a->has_layout || !a->sc || !a->ss) return -EIO;
    uint64_t end = off + len, first = off / a->ss, last = (end - 1) / a->ss;
    int n = (int)(last - first + 1);
    stripe_io_t *tasks = calloc((size_t)n, sizeof(*tasks));
    void **args = xmalloc((size_t)n * sizeof(void *));
    group_t g;
    group_init(&g, n);
    for (int i = 0; i < n; i++) {
        uint64_t idx = first + (uint64_t)i, s0 = idx * a->ss;
        uint64_t lo = off > s0 ? off : s0, hi = end < s0 + a->ss ? end : s0 + a->ss;
        tasks[i] = (stripe_io_t){.g = &g, .path = path, .a = a, .idx = idx, .lo = lo - s0, .hi = hi - s0};
        stripe_segments(&tasks[i], lo, hi, segs, nsegs, off);
        args[i] = &tasks[i];
    }
    int rc = run_all(stripe_write_task, args, n, &g);
    free(tasks);
    free(args);
    return rc;
}

static int segs_on_device(const wseg_t *segs, int nsegs) {
    for (int i = 0; i < nsegs; i++)
        if (segs[i].mem && roce_mem_is_device(segs[i].mem)) return 1;
    return 0;
}

/* 0 once an MDT answered UNSUPPORTED_OP to spill_set_size (an older server) */
static _Atomic int g_spill_set_size_ok = 1;

static int fs_write_segs(const char *path, uint64_t off, const wseg_t *segs, int nsegs) {
    size_t len = 0;
    for (int i = 0; i < nsegs; i++) len += segs[i].len;
    if (!len) return 0;
    attr_t a;
    int rc;
    attr_t lay;
    if (atomic_load(&g_dc_count) && dc_take(path, &lay)) {  /* a deferred create: with this write if it fits */
        int device = 0;
        for (int i = 0; i < nsegs; i++) if (segs[i].mem && roce_mem_is_device(segs[i].mem)) device = 1;
        if (cfg.inline_ok && !device && off + len <= inline_hint(&lay)) {
            attr_t na;
            if (nsegs == 1) {
                rc = mdt_create_write(path, lay.has_layout ? &lay : NULL, off, segs[0].data, len, &na);
            } else {
                uint8_t *tmp = xmalloc(len);
                size_t o = 0;
                for (int i = 0; i < nsegs; i++) { memcpy(tmp + o, segs[i].data, segs[i].len); o += segs[i].len; }
                rc = mdt_create_write(path, lay.has_layout ? &lay : NULL, off, tmp, len, &na);
                free(tmp);
            }
            if (rc == 0) {
                atomic_fetch_add(&g_dc_combined, 1);
                ac_put(path, &na);
                return 0;
            }
            /* nothing was created (all or nothing): as before, below */
            if (rc != E_NOT_INLINE && rc != E_INLINE_FULL && rc != E_FROZEN && rc != E_UNSUPPORTED) return rc;
        }
        rc = mdt_create(path, 0, 0, &lay, &a);
        atomic_fetch_add(&g_dc_plain, 1);
        if (rc == -EEXIST) return -EISDIR;
        if (rc) return rc;
        ac_put(path, &a);
    }
    rc = fs_getattr(path, &a);
    if (rc == -ENOENT) rc = fs_create_file(path, &a);
    if (rc) return rc;
    if (a.is_dir) return -EISDIR;
    if (a.inl && a.size == 0 && a.has_layout && a.sc && a.ss && off + len > inline_hint(&a) && g_spill_set_size_ok && !segs_on_device(segs, nsegs)) {
        /* A new, empty file whose first write is past the inline limit (every
         * shuffle output; every file over 32 KiB): stripes first, then one MDT
         * op makes it striped at its size -- 2 round trips where the spill
         * took 7. Anything else (inline bytes appeared, a spill under way, an
         * older MDT) falls through to the spill path, which writes again. */
        rc = ec_heal_before(path, &a, off, len);
        if (!rc) rc = write_stripes(path, &a, off, segs, nsegs);
        if (!rc) rc = ec_wrote(path, &a, off, segs, nsegs, len);
        if (rc) return rc;
        attr_t na;
        rc = mdt_spill_set_size(path, off + len, &na);
        if (rc == 0) { ac_put_grow(path, &na); return 0; }  /* replies to concurrent writers arrive in any order */
        if (rc == E_UNSUPPORTED) g_spill_set_size_ok = 0;
        else if (rc != E_NOT_EMPTY && rc != E_FROZEN && rc != E_NOT_INLINE) return rc;
        ac_del(path);
        rc = fs_getattr(path, &a);
        if (rc) return rc;
        if (a.is_dir) return -EISDIR;
    }
    while (a.inl) {  /* one MDT round trip, no OST at all */
        attr_t na;
        /* Only offer the MDT what could fit: a write ending past the inline
         * limit (same ROCEPOOL_INLINE_MAX rule as the servers, never more
         * than a stripe) spills first instead of shipping the data to the
         * MDT just to hear INLINE_FULL -- that doubled the bytes of every
         * new large file, and a run over one frame failed with EFBIG. */
        int device = 0;
        for (int i = 0; i < nsegs; i++) if (segs[i].mem && roce_mem_is_device(segs[i].mem)) device = 1;
        if (off + len > inline_hint(&a) || device) {  /* device memory: never through the CPU */
            rc = E_INLINE_FULL;
        } else if (nsegs == 1) {
            rc = mdt_write_inline(path, off, segs[0].data, len, &na);
        } else {  /* small (inline-sized): gather */
            uint8_t *tmp = xmalloc(len);
            size_t o = 0;
            for (int i = 0; i < nsegs; i++) { memcpy(tmp + o, segs[i].data, segs[i].len); o += segs[i].len; }
            rc = mdt_write_inline(path, off, tmp, len, &na);
            free(tmp);
        }
        if (rc == 0) { ac_put(path, &na); return 0; }
        if (rc == E_INLINE_FULL || rc == E_FROZEN) {
            rc = fs_spill(path);  /* its commit caches the striped attributes: no lookup again */
            if (rc) return rc;
        } else if (rc != E_NOT_INLINE) {
            return rc;
        } else {
            ac_del(path);
        }
        rc = fs_getattr(path, &a);
        if (rc) return rc;
    }
    if (!a.has_layout || !a.sc || !a.ss) return -EIO;
    uint64_t end = off + len;
    rc = ec_heal_before(path, &a, off, len);
    if (!rc) rc = write_stripes(path, &a, off, segs, nsegs);
    if (!rc) rc = ec_wrote(path, &a, off, segs, nsegs, len);  /* before the size: who sees it grown finds the group */
    if (rc) return rc;
    if (end > a.size) {
        attr_t na;
        rc = mdt_set_size(path, end, 0, &na);
        if (rc == E_INLINE || rc == E_FROZEN) {
            /* cached attributes said "striped" but the file is inline
             * (recreated by another client) or mid-spill: finish any spill,
             * then redo the write where the file now lives */
            if (rc == E_FROZEN && (rc = fs_spill(path)) != 0) return rc;
            ac_del(path);
            return fs_write_segs(path, off, segs, nsegs);
        }
        if (rc == 0) ac_update_size(path, na.size, 0);
    }
    return rc;
}

/* Several non-overlapping runs of one file in one go: every run's stripe
 * writes in flight together, then one MDT size update for the furthest
 * end. A flush of strided writes (IOR hard: 47008-byte pieces, nranks
 * apart, so every piece is its own run) used to send them one at a time,
 * each a WRITE_AT plus an MDT set-size round trip: 0.68 GiB/s on 2 EFA
 * hosts whose network and NVMe did 5-8 GiB/s (2026-10-25). An inline file
 * (or one that turns out inline / mid-spill) goes run by run as before. */
typedef struct { uint64_t off; const wseg_t *segs; int nsegs; } wrun_t;
#define WRUNS_INFLIGHT 256  /* stripe writes per wave */
#define WRITE_BATCH_PIECE_MAX (256u << 10)  /* a piece above this is a request of its own */
/* env ROCEPOOL_WRITE_BATCH_KIB: bytes of small pieces per BATCH frame to an
 * OST (0: off, every piece its own request) */
int g_write_batch_kib = 1024;
static atomic_ullong g_write_batched;

static int fs_write_runs(const char *path, const wrun_t *runs, int nruns) {
    if (nruns <= 0) return 0;
    if (nruns == 1) return fs_write_segs(path, runs[0].off, runs[0].segs, runs[0].nsegs);
    attr_t a;
    int rc = fs_getattr(path, &a);
    if (rc == 0 && !a.is_dir && a.inl) {
        /* a new (inline) file: the first run decides -- it stays inline, or
         * spills to stripes and the rest go together */
        if ((rc = fs_write_segs(path, runs[0].off, runs[0].segs, runs[0].nsegs)) != 0) return rc;
        rc = fs_getattr(path, &a);
        if (rc == 0 && !a.inl) return fs_write_runs(path, runs + 1, nruns - 1);
        runs++;
        nruns--;
    }
    int seq = rc != 0 || a.is_dir || a.inl || !a.has_layout || !a.sc || !a.ss;
    for (int r = 0; !seq && r < nruns; r++)
        for (int i = 0; i < runs[r].nsegs; i++)
            if (runs[r].segs[i].mem && roce_mem_is_device(runs[r].segs[i].mem)) seq = 1;
    if (seq) {
        for (int r = 0; r < nruns; r++)
            if ((rc = fs_write_segs(path, runs[r].off, runs[r].segs, runs[r].nsegs)) != 0) return rc;
        return 0;
    }
    size_t ntask = 0;
    uint64_t max_end = 0;
    for (int r = 0; r < nruns; r++) {
        size_t len = 0;
        for (int i = 0; i < runs[r].nsegs; i++) len += runs[r].segs[i].len;
        if (!len) continue;
        uint64_t end = runs[r].off + len;
        ntask += (size_t)((end - 1) / a.ss - runs[r].off / a.ss + 1);
        if (end > max_end) max_end = end;
    }
    for (int r = 0; EC_K(&a) && r < nruns; r++) {
        size_t len = 0;
        for (int i = 0; i < runs[r].nsegs; i++) len += runs[r].segs[i].len;
        if ((rc = ec_heal_before(path, &a, runs[r].off, len)) != 0) return rc;
    }
    stripe_io_t *tasks = calloc(ntask ? ntask : 1, sizeof(*tasks));
    if (!tasks) return -ENOMEM;
    size_t k = 0;
    for (int r = 0; r < nruns; r++) {
        size_t len = 0;
        for (int i = 0; i < runs[r].nsegs; i++) len += runs[r].segs[i].len;
        if (!len) continue;
        uint64_t off = runs[r].off, end = off + len;
        for (uint64_t idx = off / a.ss; idx <= (end - 1) / a.ss; idx++) {
            uint64_t s0 = idx * a.ss, lo = off > s0 ? off : s0, hi = end < s0 + a.ss ? end : s0 + a.ss;
            tasks[k] = (stripe_io_t){.path = path, .a = &a, .idx = idx, .lo = lo - s0, .hi = hi - s0};
            stripe_segments(&tasks[k], lo, hi, runs[r].segs, runs[r].nsegs, off);
            k++;
        }
    }
    /* Small pieces (IOR hard: every 47008-byte piece its own stripe write)
     * go as one BATCH frame per OST instead of one request each: on 3 x
     * i3en.12xlarge a piece cost 519 us of rank CPU and ~250 us of server
     * CPU, nearly all of it per request, not per byte (gh-47729897524).
     * Whole stripes and large pieces stay requests of their own (read in
     * place by the OST, no copy into a frame). */
    if (g_write_batch_kib && ntask > 1) {
        frames_t *per = calloc((size_t)cfg.nost, sizeof(*per));
        size_t w = 0, nb = 0, limit = (size_t)g_write_batch_kib << 10;
        if (limit > rp_frame_bytes / 2) limit = rp_frame_bytes / 2;
        for (size_t i = 0; per && i < ntask; i++) {
            stripe_io_t *t = &tasks[i];
            size_t len = (size_t)(t->hi - t->lo);
            if ((t->lo == 0 && t->hi == a.ss) || len > WRITE_BATCH_PIECE_MAX) { tasks[w++] = *t; continue; }
            int oi = ost_for_stripe(&a, t->idx);
            char key[4200];
            stripe_key(key, sizeof(key), path, t->idx);
            frames_add(&per[oi], limit, key, t);
            rp_bulk_free(t->gathered);
            nb++;
        }
        if (per) {
            if (nb) {
                rc = frames_run(per, g_write_batch_lanes, g_ost_async);
                atomic_fetch_add(&g_write_batched, nb);
            }
            free(per);
            ntask = w;  /* what is left: whole stripes and large pieces */
        }
    }
    void **args = xmalloc((ntask ? ntask : 1) * sizeof(void *));
    size_t ran = 0;  /* tasks handed out (each frees its own gather copy) */
    while (ran < ntask && rc == 0) {
        int n = (int)(ntask - ran < WRUNS_INFLIGHT ? ntask - ran : WRUNS_INFLIGHT);
        group_t g;
        group_init(&g, n);
        for (int i = 0; i < n; i++) { tasks[ran + i].g = &g; args[i] = &tasks[ran + i]; }
        rc = run_all(stripe_write_task, args, n, &g);
        ran += (size_t)n;
    }
    for (; ran < ntask; ran++) rp_bulk_free(tasks[ran].gathered);
    free(args);
    free(tasks);
    for (int r = 0; !rc && EC_K(&a) && r < nruns; r++) {
        size_t len = 0;
        for (int i = 0; i < runs[r].nsegs; i++) len += runs[r].segs[i].len;
        rc = ec_wrote(path, &a, runs[r].off, runs[r].segs, runs[r].nsegs, len);
    }
    if (rc) return rc;
    if (max_end > a.size) {
        attr_t na;
        rc = mdt_set_size(path, max_end, 0, &na);
        if (rc == E_INLINE || rc == E_FROZEN) {  /* not striped after all: as fs_write_segs does */
            if (rc == E_FROZEN && (rc = fs_spill(path)) != 0) return rc;
            ac_del(path);
            for (int r = 0; r < nruns; r++)
                if ((rc = fs_write_segs(path, runs[r].off, runs[r].segs, runs[r].nsegs)) != 0) return rc;
            return 0;
        }
        if (rc == 0) ac_update_size(path, na.size, 0);
    }
    return rc;
}

/* how much of an inline file an open for reading fetches with it */
#define OPEN_PREFETCH 8192

int fs_open_read(const char *path, attr_t *a, uint8_t **data, size_t *dlen) {
    *data = NULL;
    *dlen = 0;
    resp_t r;
    const uint8_t *d;
    size_t n;
    int rc = mdt_inline_read(path, 0, 0, OPEN_PREFETCH, a, &r, &d, &n);
    if (rc) return rc;
    ac_put(path, a);
    if (a->inl && n == a->size && n <= OPEN_PREFETCH) {
        *data = xmalloc(n ? n : 1);
        memcpy(*data, d, n);
        *dlen = n;
    }
    resp_free(&r);
    return 0;
}

int fs_write_range(const char *path, uint64_t off, const uint8_t *data, size_t len) {
    wseg_t seg = { data, len, NULL };
    return fs_write_segs(path, off, &seg, 1);
}

static int fs_truncate_plain(const char *path, uint64_t size) {
    attr_t a;
    int rc = fs_getattr(path, &a);
    if (rc) return rc;
    if (a.is_dir) return -EISDIR;
    while (a.inl) {
        attr_t na;
        rc = mdt_set_size(path, size, 1, &na);  /* resizes the inline bytes */
        if (rc == 0) { ac_put(path, &na); return 0; }
        if (rc == E_INLINE_FULL || rc == E_FROZEN) {
            rc = fs_spill(path);  /* its commit caches the striped attributes: no lookup again */
            if (rc) return rc;
        } else if (rc != E_NOT_INLINE) {
            return rc;
        } else {
            ac_del(path);
        }
        rc = fs_getattr(path, &a);
        if (rc) return rc;
    }
    if (size < a.size && a.has_layout && a.ss) {
        uint64_t ss = a.ss, last_old = (a.size - 1) / ss, first_gone = (size + ss - 1) / ss;
        uint64_t start = size % ss ? size / ss : first_gone;
        rp_batch_t *per = calloc((size_t)cfg.nost, sizeof(*per));
        for (int i = 0; i < cfg.nost; i++) rp_batch_init(&per[i]);
        for (uint64_t idx = start; idx <= last_old; idx++) {
            char key[4200];
            stripe_key(key, sizeof(key), path, idx);
            rp_batch_t *b = &per[ost_for_stripe(&a, idx)];
            if (idx >= first_gone) {
                rp_batch_add(b, RP_DELETE, key, NULL, 0, NULL, 0);
            } else {
                uint64_t keep = size - idx * ss;  /* server-side trim: no read-modify-write */
                rp_batch_add(b, RP_TRUNCATE, key, &keep, 8, NULL, 0);
            }
        }
        rc = run_batches(per, 1);
        for (int i = 0; i < cfg.nost; i++) rp_batch_free(&per[i]);
        free(per);
        if (rc) return rc;
    }
    attr_t na;
    rc = mdt_set_size(path, size, 1, &na);
    if (rc == 0) ac_update_size(path, na.size, 1);
    return rc;
}

/* an erasure-coded file: the parities past the new end go with the stripes,
 * and the group the end is in gets its parity from what is left of it */
int fs_truncate(const char *path, uint64_t size) {
    attr_t a;
    int ec = fs_getattr(path, &a) == 0 && !a.is_dir && !a.inl && a.has_layout && a.ss && EC_K(&a);
    if (ec) ec_flush(path);
    if (ec && size < a.size && size % ((uint64_t)EC_K(&a) * a.ss)) {  /* the group the end moves into is made again from its members */
        int rh = ec_heal_before(path, &a, size, 1);
        if (rh) return rh;
    }
    int rc = fs_truncate_plain(path, size);
    if (ec) ecf_forget(path);
    if (rc || !ec || size >= a.size) return rc;
    uint64_t gs = (uint64_t)EC_K(&a) * a.ss;
    for (uint64_t g = (size + gs - 1) / gs; g * gs < a.size; g++) {
        char key[4200];
        parity_key(key, sizeof(key), path, g);
        int r2 = rp_ost_delete(&g_osts[ec_pos(&a, g, EC_K(&a))], key);
        if (r2 && r2 != -ENOENT && !rc) rc = r2;
    }
    if (size % gs && !rc) rc = ec_recompute(path, &a, size / gs);
    return rc;
}

int fs_remove_file(const char *path) {
    /* No lookup first: the MDT's unlink answers NOT_FOUND / IS_DIR itself
     * and returns the entry (layout, size) the stripes are deleted by. The
     * lookup made every delete two MDT round trips -- mdtest's delete
     * phases ran at half the MDTs' request rate (2 x i3en, 2026-10-25). */
    attr_t e;
    int rc = mdt_unlink(path, 0, &e);
    if (rc == 0 || rc == -ENOENT) ac_put(path, NULL);
    ecf_forget(path);
    if (rc) return rc;
    if (e.inl && !e.frozen) return 0;  /* the bytes went away with the MDT entry */
    if ((e.size > 0 || e.frozen) && e.has_layout && e.ss) {
        uint64_t n = (e.size + e.ss - 1) / e.ss;
        if (!n) n = 1;
        rp_batch_t *per = calloc((size_t)cfg.nost, sizeof(*per));
        for (int i = 0; i < cfg.nost; i++) rp_batch_init(&per[i]);
        for (uint64_t idx = 0; idx < n; idx++) {  /* one BATCH per OST, not one request per stripe */
            char key[4200];
            stripe_key(key, sizeof(key), path, idx);
            rp_batch_add(&per[ost_for_stripe(&e, idx)], RP_DELETE, key, NULL, 0, NULL, 0);
        }
        for (uint64_t g = 0; EC_K(&e) && g * (uint64_t)EC_K(&e) < n; g++) {
            char key[4200];
            parity_key(key, sizeof(key), path, g);
            rp_batch_add(&per[ec_pos(&e, g, EC_K(&e))], RP_DELETE, key, NULL, 0, NULL, 0);
        }
        rc = run_batches(per, 1);
        for (int i = 0; i < cfg.nost; i++) rp_batch_free(&per[i]);
        free(per);
    }
    return rc;
}

/* ---- one-sided reads ----
 * A lease (rp_lease_t) per stripe object, in a direct-mapped cache keyed
 * by the stripe key; a read RDMA READs the bytes straight out of the OST's
 * registered copy and validates its seqlock. Anything stale (the object
 * rewritten, truncated, deleted, evicted) fails validation, the lease is
 * dropped and taken again once, then the read goes by RPC. The OST's CPU
 * sees one small LEASE request per stripe instead of every read. */
#define LEASE_SLOTS 65536
typedef struct { char *key; rp_lease_t l; } lease_slot_t;
static lease_slot_t g_lease[LEASE_SLOTS];
static pthread_mutex_t g_lease_lk[256];
static pthread_once_t g_lease_once = PTHREAD_ONCE_INIT;
static void lease_init(void) { for (int i = 0; i < 256; i++) pthread_mutex_init(&g_lease_lk[i], NULL); }
static uint32_t lease_idx(const char *key) { return strhash(key) & (LEASE_SLOTS - 1); }

static int lease_get(const char *key, rp_lease_t *out) {
    uint32_t i = lease_idx(key);
    pthread_mutex_lock(&g_lease_lk[i & 255]);
    int ok = g_lease[i].key && !strcmp(g_lease[i].key, key);
    if (ok) *out = g_lease[i].l;
    pthread_mutex_unlock(&g_lease_lk[i & 255]);
    return ok ? 0 : -ENOENT;
}
static void lease_put(const char *key, const rp_lease_t *l) {
    uint32_t i = lease_idx(key);
    pthread_mutex_lock(&g_lease_lk[i & 255]);
    if (!g_lease[i].key || strcmp(g_lease[i].key, key)) { free(g_lease[i].key); g_lease[i].key = xstrdup(key); }
    g_lease[i].l = *l;
    pthread_mutex_unlock(&g_lease_lk[i & 255]);
}
static void lease_drop(const char *key) {
    uint32_t i = lease_idx(key);
    pthread_mutex_lock(&g_lease_lk[i & 255]);
    if (g_lease[i].key && !strcmp(g_lease[i].key, key)) { free(g_lease[i].key); g_lease[i].key = NULL; }
    pthread_mutex_unlock(&g_lease_lk[i & 255]);
}

/* bytes [off, off+len) of the object into dst (arena memory): 0 and *got
 * (short at the object's end), -ENOENT (no such object), or -EAGAIN: no
 * one-sided path for this read, use the RPC */
static int direct_read_mem(rp_peer_t *p, const char *key, uint64_t off, size_t len, uint8_t *dst, roce_mem_t *dmem,
                           size_t *got);
static int direct_read(rp_peer_t *p, const char *key, uint64_t off, size_t len, uint8_t *dst, size_t *got) {
    return direct_read_mem(p, key, off, len, dst, NULL, got);
}
static int direct_read_mem(rp_peer_t *p, const char *key, uint64_t off, size_t len, uint8_t *dst, roce_mem_t *dmem,
                           size_t *got) {
    if (!cfg.direct_read || atomic_load(&p->no_lease)) return -EAGAIN;
    pthread_once(&g_lease_once, lease_init);
    rp_lease_t l;
    int have = lease_get(key, &l) == 0;
    for (int attempt = 0; attempt < 2; attempt++) {
        if (!have) {
            int rc = rp_ost_lease(p, key, &l);
            if (rc == -ENOTSUP) { atomic_store(&p->no_lease, 1); return -EAGAIN; }
            if (rc == -ENOENT) return -ENOENT;
            if (rc) return -EAGAIN;
            lease_put(key, &l);
            have = 1;
        }
        size_t n = off >= l.size ? 0 : (size_t)(l.size - off < len ? l.size - off : len);
        int rc = rp_ost_read_direct_mem(p, &l, off, n, dst, dmem);
        if (rc == 0) { *got = n; return 0; }
        if (rc != -EAGAIN) return -EAGAIN;
        lease_drop(key);
        have = 0;
    }
    return -EAGAIN;
}

/* Exact-range reads for non-sequential access (ior-hard: 47008-byte pieces
 * all over a shared file): READ_AT moves only the bytes asked for, instead
 * of whole 1 MiB stripes into a cache that the next read will not use. */
typedef struct {
    group_t *g;
    const char *path;
    const attr_t *a;
    uint64_t idx, lo, hi;
    uint8_t *dst;
} range_read_t;

static void range_read_task(void *arg) {
    range_read_t *t = arg;
    char key[4200];
    stripe_key(key, sizeof(key), t->path, t->idx);
    rp_resp_t r;
    uint64_t ver;
    size_t want = (size_t)(t->hi - t->lo), got = 0;
    rp_peer_t *peer = &g_osts[ost_for_stripe(t->a, t->idx)];
    int rc = -EAGAIN;
    uint8_t *tmp = cfg.direct_read ? rp_bulk_alloc(want) : NULL;
    if (tmp) {
        rc = direct_read(peer, key, t->lo, want, tmp, &got);
        if (rc == 0) memcpy(t->dst, tmp, got);
        rp_bulk_free(tmp);
    }
    if (rc == -EAGAIN) {
        got = 0;
        rc = rp_ost_read_at(peer, key, t->lo, (uint32_t)want, 0, &ver, &r);
        if (rc == 0) {
            got = r.vlen - 8 < want ? r.vlen - 8 : want;
            memcpy(t->dst, r.val + 8, got);
            rp_resp_free(&r);
        }
    }
    if (rc == -ENOENT) rc = 0;  /* a hole */
    if (got < want) memset(t->dst + got, 0, want - got);
    group_done(t->g, rc);
}

int fs_read_direct(const char *path, const attr_t *a, uint64_t off, size_t len, uint8_t *out) {
    uint64_t end = off + len, first = off / a->ss, last = (end - 1) / a->ss;
    int n = (int)(last - first + 1);
    range_read_t *tasks = calloc((size_t)n, sizeof(*tasks));
    void **args = xmalloc((size_t)n * sizeof(void *));
    group_t g;
    group_init(&g, n);
    for (int i = 0; i < n; i++) {
        uint64_t idx = first + (uint64_t)i, s0 = idx * a->ss;
        uint64_t lo = off > s0 ? off : s0, hi = end < s0 + a->ss ? end : s0 + a->ss;
        tasks[i] = (range_read_t){&g, path, a, idx, lo - s0, hi - s0, out + (lo - off)};
        args[i] = &tasks[i];
    }
    int rc = run_all(range_read_task, args, n, &g);
    free(tasks);
    free(args);
    return rc;
}

/* ---- stride readahead (Lustre's "stride read-ahead") ----
 * A reader that steps through a file in equal pieces at a constant stride
 * (IOR hard: 47008 bytes every nranks * 47008) asked for one piece at a time
 * and waited each one out: one request in flight per rank, so its rate was
 * one over the latency -- half of it when the pieces sit on the NVMe tier
 * instead of in OST memory. Once two steps in a row have the same stride
 * and length, the next g_stride_ra pieces are read by the pool while the
 * program copies the current one. Nothing is kept beyond the open file: the
 * pieces are read from the OSTs after the open, a write or truncate through
 * this fd (or any on this client) drops them, and a broken pattern ends it. */
#define RA_SLOTS 1024
/* More than 64 pieces only within this many bytes. A rank's rate is its
 * window over the round trip: with 64 (3 MB) and half of it asked for at a
 * time, a rank of 2 x hpc6id had 0.85 MB under way on average, 5.3 ms each:
 * 10.2 GiB/s of ior-hard-read from the drives, whether there were 4, 12 or
 * 24 of them (gh-51867326195). */
#define RA_WINDOW (16u << 20)
#define RA_BATCH_BYTES (1u << 20)
int g_stride_ra = -1;  /* env ROCEPOOL_STRIDE_RA: pieces read ahead, 0 = off; default 128 in batches, 16 one by one */
int g_stride_ra_batch = 1;  /* env ROCEPOOL_STRIDE_RA_BATCH=0: one request per piece, as before */
/* env ROCEPOOL_STRIDE_RA_FILL=1: the window grows with the OSTs until what is
 * asked for at a time (half of it) is a megabyte from each. A batch is cut
 * per OST, so with 128 pieces ahead and a quarter of them asked for at a time
 * a reply held 1.5 MB over the OSTs: 150 kB each with ten, 75 kB with twenty
 * (ThinkPad, 10 client nodes: 33000 replies between 64 kB and 1 MB a run and
 * 21 above). EFA moves a message with the device's RDMA read only from 1 MiB
 * up; below, packet by packet with a copy at the receiver. ROCEPOOL_STRIDE_RA_FILL_MIB
 * bounds the window (64). */
int g_stride_ra_fill = 0;
static size_t g_stride_ra_fill_max = 64u << 20;
static atomic_ullong g_ra_issued, g_ra_hits, g_ra_wasted, g_ra_batches;

typedef struct stride_ra stride_ra_t;
typedef struct {
    stride_ra_t *ra;
    const char *path;
    attr_t a;
    uint64_t off;
    size_t len, cap;
    uint8_t *buf;
    int busy, done, rc;
    int parts;             /* stripes of it still being read */
    unsigned gen;
} ra_slot_t;

struct stride_ra {
    pthread_mutex_t lk;
    pthread_cond_t cv;
    unsigned gen;
    int inflight;
    uint64_t last_off, next;
    size_t last_len;
    int64_t stride;
    int hits;
    ra_slot_t s[RA_SLOTS];
};

static void ra_task(void *arg) {
    ra_slot_t *s = arg;
    uint64_t end = s->off + s->len, first = s->off / s->a.ss, last = (end - 1) / s->a.ss;
    group_t g;
    group_init(&g, (int)(last - first + 1));
    /* the stripes one after another, here: a pool task must not wait on
     * tasks queued behind it */
    for (uint64_t idx = first; idx <= last; idx++) {
        uint64_t s0 = idx * s->a.ss, lo = s->off > s0 ? s->off : s0, hi = end < s0 + s->a.ss ? end : s0 + s->a.ss;
        range_read_t t = {&g, s->path, &s->a, idx, lo - s0, hi - s0, s->buf + (lo - s->off)};
        range_read_task(&t);
    }
    int rc = group_wait(&g);
    stride_ra_t *ra = s->ra;
    pthread_mutex_lock(&ra->lk);
    s->rc = rc;
    s->done = 1;
    ra->inflight--;
    pthread_cond_broadcast(&ra->cv);
    pthread_mutex_unlock(&ra->lk);
}

/* What one OST holds of the pieces being read ahead, as one BATCH of
 * READ_ATs. One request per piece cost a pool thread's wake-up, a request
 * and a reply for 47 KB -- on a node whose ranks keep every core busy that
 * was more than the waiting it saved. */
typedef struct { ra_slot_t *s; uint64_t idx, lo; uint32_t len; uint8_t *dst; } ra_part_t;
typedef struct { stride_ra_t *ra; int ost, n, cap; size_t bytes; ra_part_t *p; } ra_batch_t;

static void ra_batch_task(void *arg) {
    ra_batch_t *t = arg;
    stride_ra_t *ra = t->ra;
    char key[4200];
    rp_batch_t b;
    rp_batch_init(&b);
    for (int i = 0; i < t->n; i++) {
        uint8_t v[12];
        memcpy(v, &t->p[i].lo, 8);
        memcpy(v + 8, &t->p[i].len, 4);
        stripe_key(key, sizeof(key), t->p[i].s->path, t->p[i].idx);
        rp_batch_add(&b, RP_READ_AT, key, v, 12, NULL, 0);
    }
    rp_resp_t r;
    int rc = rp_batch_send(&g_osts[t->ost], &b, &r);
    rp_batch_free(&b);
    size_t pos = 0;
    int bad[RA_SLOTS] = {0};       /* per slot: an error to report with it */
    atomic_fetch_add(&g_ra_batches, 1);
    for (int i = 0; i < t->n; i++) {
        ra_part_t *q = &t->p[i];
        uint8_t op = 0;
        const uint8_t *val = NULL;
        uint32_t vlen = 0;
        char code[64] = "";
        size_t got = 0;
        int e = rc ? rc : rp_batch_next(&r, &pos, &op, &val, &vlen, code, sizeof(code)) ? -EIO : 0;
        if (!e && op == RP_READ_AT_OK && vlen >= 8) {
            got = vlen - 8 < q->len ? vlen - 8 : q->len;
            memcpy(q->dst, val + 8, got);
        } else if (!e && strcmp(code, "NOT_FOUND")) {  /* absent: a hole */
            e = -EIO;
        }
        if (got < q->len) memset(q->dst + got, 0, q->len - got);
        if (e) bad[q->s - ra->s] = e;
    }
    if (!rc) rp_resp_free(&r);
    pthread_mutex_lock(&ra->lk);
    for (int i = 0; i < t->n; i++) {
        ra_slot_t *s = t->p[i].s;
        if (bad[s - ra->s]) s->rc = bad[s - ra->s];  /* its reader reads it again by itself */
        if (--s->parts == 0) s->done = 1;
    }
    ra->inflight--;
    pthread_cond_broadcast(&ra->cv);
    pthread_mutex_unlock(&ra->lk);
    free(t->p);
    free(t);
}

/* caller holds ra->lk: the n pieces claimed, a batch per OST and RA_BATCH_BYTES */
static void ra_submit(stride_ra_t *ra, ra_slot_t **want, int n) {
    ra_batch_t **per = calloc((size_t)cfg.nost, sizeof(*per));
    if (!per) {
        for (int k = 0; k < n; k++) want[k]->busy = 0;
        return;
    }
    for (int k = 0; k < n; k++) {
        ra_slot_t *s = want[k];
        uint64_t end = s->off + s->len;
        s->parts = 0;
        for (uint64_t idx = s->off / s->a.ss; idx <= (end - 1) / s->a.ss; idx++) {
            uint64_t s0 = idx * s->a.ss, lo = s->off > s0 ? s->off : s0, hi = end < s0 + s->a.ss ? end : s0 + s->a.ss;
            int o = ost_for_stripe(&s->a, idx);
            ra_batch_t *t = per[o];
            if (!t) {
                t = per[o] = xmalloc(sizeof(*t));
                *t = (ra_batch_t){.ra = ra, .ost = o, .cap = 8, .p = xmalloc(8 * sizeof(ra_part_t))};
            }
            if (t->n == t->cap) {
                ra_part_t *p = xmalloc((size_t)t->cap * 2 * sizeof(*p));
                memcpy(p, t->p, (size_t)t->n * sizeof(*p));
                free(t->p);
                t->p = p;
                t->cap *= 2;
            }
            t->p[t->n++] = (ra_part_t){s, idx, lo - s0, (uint32_t)(hi - lo), s->buf + (lo - s->off)};
            s->parts++;
            if ((t->bytes += hi - lo) >= RA_BATCH_BYTES) {  /* its replies wait for ra->lk to count their parts */
                ra->inflight++;
                pool_submit(ra_batch_task, t);
                per[o] = NULL;
            }
        }
    }
    for (int o = 0; o < cfg.nost; o++)
        if (per[o]) {
            ra->inflight++;
            pool_submit(ra_batch_task, per[o]);
        }
    free(per);
}

/* every piece read so far is forgotten (a write, a truncate, a new pattern) */
static void ra_drop(stride_ra_t *ra) {
    if (!ra) return;
    pthread_mutex_lock(&ra->lk);
    ra->gen++;
    ra->hits = 0;
    ra->stride = 0;
    ra->last_len = 0;
    pthread_mutex_unlock(&ra->lk);
}

static void ra_free(stride_ra_t *ra) {
    if (!ra) return;
    pthread_mutex_lock(&ra->lk);
    while (ra->inflight) pthread_cond_wait(&ra->cv, &ra->lk);
    pthread_mutex_unlock(&ra->lk);
    for (int i = 0; i < RA_SLOTS; i++) {
        if (ra->s[i].busy && ra->s[i].gen == ra->gen) atomic_fetch_add(&g_ra_wasted, 1);
        free(ra->s[i].buf);
    }
    pthread_mutex_destroy(&ra->lk);
    pthread_cond_destroy(&ra->cv);
    free(ra);
}

uint64_t rp_stride_ra_batches(void) { return atomic_load(&g_ra_batches); }

void rp_stride_ra_stats(uint64_t *issued, uint64_t *hits, uint64_t *wasted) {
    *issued = atomic_load(&g_ra_issued);
    *hits = atomic_load(&g_ra_hits);
    *wasted = atomic_load(&g_ra_wasted);
}

/* caller holds h->lk; a is the file's current attributes, off + len <= a->size */
static int ra_read(handle_t *h, const attr_t *a, uint64_t off, size_t len, uint8_t *out) {
    if (g_stride_ra <= 0) return fs_read_direct(h->path, a, off, len, out);
    if (!h->ra) {
        stride_ra_t *n = calloc(1, sizeof(*n));
        if (!n) return fs_read_direct(h->path, a, off, len, out);
        pthread_mutex_init(&n->lk, NULL);
        pthread_cond_init(&n->cv, NULL);
        for (int i = 0; i < RA_SLOTS; i++) n->s[i].ra = n;
        h->ra = n;
    }
    stride_ra_t *ra = h->ra;
    int depth = g_stride_ra < RA_SLOTS ? g_stride_ra : RA_SLOTS;
    if (depth > 64 && (size_t)depth > RA_WINDOW / len) depth = RA_WINDOW / len > 64 ? (int)(RA_WINDOW / len) : 64;
    /* one-sided reads have no request to share; else a quarter of the window at a time */
    int batch = g_stride_ra_batch && !cfg.direct_read && depth >= 4;
    int fill = 0;
    if (batch && g_stride_ra_fill && len) {
        uint64_t need = 2ull * (uint64_t)cfg.nost * ((RA_BATCH_BYTES + len - 1) / len);
        if (need * len > g_stride_ra_fill_max) need = g_stride_ra_fill_max / len;
        if (need > RA_SLOTS) need = RA_SLOTS;
        if (need > (uint64_t)depth) { depth = (int)need; fill = 1; }
    }
    pthread_mutex_lock(&ra->lk);
    int64_t st = (int64_t)(off - ra->last_off);
    if (ra->last_len == len && st == ra->stride && st >= (int64_t)len) {
        ra->hits++;
    } else {
        if (ra->hits) ra->gen++;  /* a pattern ended: what it read ahead is not wanted */
        ra->hits = 0;
        ra->stride = ra->last_len == len && st >= (int64_t)len ? st : 0;
        ra->next = 0;
    }
    ra->last_off = off;
    ra->last_len = len;
    ra_slot_t *m = NULL;
    for (int i = 0; i < RA_SLOTS && !m; i++) {
        ra_slot_t *s = &ra->s[i];
        if (s->busy && s->gen == ra->gen && s->off == off && s->len >= len) m = s;
    }
    if (ra->hits >= 1) {
        uint64_t from = off + (uint64_t)ra->stride, lim = off + (uint64_t)depth * (uint64_t)ra->stride;
        if (ra->next < from) ra->next = from;
        for (int i = 0; i < RA_SLOTS; i++) {  /* pieces behind us, or of an old pattern, once their reads are back */
            ra_slot_t *s = &ra->s[i];
            if (s->busy && s != m && s->done && (s->gen != ra->gen || s->off <= off)) {
                if (s->gen == ra->gen) atomic_fetch_add(&g_ra_wasted, 1);
                s->busy = 0;
            }
        }
        ra_slot_t *want[RA_SLOTS];
        int nwant = 0;
        if (batch && ra->next > from && (ra->next - off) / (uint64_t)ra->stride > (uint64_t)(fill ? depth / 2 : depth - depth / 4)) lim = 0;
        for (int i = 0; i < RA_SLOTS && ra->next <= lim && ra->next < a->size; i++) {
            ra_slot_t *s = &ra->s[i];
            if (s->busy) continue;
            size_t n = a->size - ra->next < len ? (size_t)(a->size - ra->next) : len;
            if (s->cap < n) {
                uint8_t *b = realloc(s->buf, n);
                if (!b) break;
                s->buf = b;
                s->cap = n;
            }
            s->path = h->path;
            s->a = *a;
            s->off = ra->next;
            s->len = n;
            s->busy = 1;
            s->done = 0;
            s->rc = 0;
            s->gen = ra->gen;
            ra->next += (uint64_t)ra->stride;
            atomic_fetch_add(&g_ra_issued, 1);
            if (batch) { want[nwant++] = s; continue; }
            ra->inflight++;
            pool_submit(ra_task, s);
        }
        if (nwant) ra_submit(ra, want, nwant);
    }
    if (m) {
        while (!m->done) pthread_cond_wait(&ra->cv, &ra->lk);
        int rc = m->rc;
        if (!rc) memcpy(out, m->buf, len);
        m->busy = 0;
        pthread_mutex_unlock(&ra->lk);
        if (!rc) { atomic_fetch_add(&g_ra_hits, 1); return 0; }
        return fs_read_direct(h->path, a, off, len, out);  /* its error is this read's, read again */
    }
    pthread_mutex_unlock(&ra->lk);
    return fs_read_direct(h->path, a, off, len, out);
}

/* ---------------------------------------------------------------- device (GPU) memory
 * GPUDirect-Storage-style I/O: a file range straight into / out of device
 * memory. Every stripe goes one-sided (an OST lease + an RDMA READ that
 * lands in the GPU; the OST RDMA READs a write's data out of the GPU), all
 * stripes in parallel across the OSTs. What cannot go that way -- inline
 * files (bytes in the MDT entry), an OST without leases, a buffer the NIC
 * could not register -- bounces through host memory with the runtime's
 * copy (cuMemcpy), counted separately so a benchmark shows which it got. */
const char *roce_last_error(void);
static atomic_ullong g_dev_direct, g_dev_bounced;
/* the first reason a device read went through host memory: "L2, not L3" is
 * otherwise a silent fallback (GPUDirect hardware, every read bounced,
 * nothing said why) */
static char g_dev_why[512];
static atomic_int g_dev_why_once;
const char *fs_dev_why(void) { return g_dev_why; }
void fs_dev_why_set(const char *fmt, ...) {
    int no = 0;
    if (!atomic_compare_exchange_strong(&g_dev_why_once, &no, 1)) return;
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(g_dev_why, sizeof(g_dev_why), fmt, ap);
    va_end(ap);
}
void fs_dev_stats(uint64_t *direct, uint64_t *bounced) {
    *direct = atomic_load(&g_dev_direct);
    *bounced = atomic_load(&g_dev_bounced);
}

typedef struct {
    group_t *g;
    const char *path;
    const attr_t *a;
    uint64_t idx, lo, hi;
    const rp_devbuf_t *b;
    size_t boff;
} dev_read_t;

static void dev_read_task(void *arg) {
    dev_read_t *t = arg;
    char key[4200];
    stripe_key(key, sizeof(key), t->path, t->idx);
    rp_peer_t *peer = &g_osts[ost_for_stripe(t->a, t->idx)];
    size_t want = (size_t)(t->hi - t->lo), got = 0;
    uint8_t *dst = (uint8_t *)t->b->dev + t->boff;
    int rc = -EAGAIN;
    if (t->b->mem) {
        rc = direct_read_mem(peer, key, t->lo, want, dst, t->b->mem, &got);
        if (rc == 0) atomic_fetch_add(&g_dev_direct, got);
        else if (rc == -EAGAIN)
            fs_dev_why_set("direct read into device memory failed: %s",
                           !cfg.direct_read ? "direct reads are off"
                           : atomic_load(&peer->no_lease) ? "the OST grants no leases"
                           : (roce_last_error()[0] ? roce_last_error() : "no reason given by the transport"));
    }
    if (rc == -EAGAIN) {
        rp_resp_t r;
        uint64_t ver;
        got = 0;
        rc = rp_ost_read_at(peer, key, t->lo, (uint32_t)want, 0, &ver, &r);
        if (rc == 0) {
            got = r.vlen - 8 < want ? r.vlen - 8 : want;
            if (got) rc = t->b->ops->to_dev(dst, r.val + 8, got, t->b->ops->ctx);
            rp_resp_free(&r);
            atomic_fetch_add(&g_dev_bounced, got);
        }
    }
    if (rc == -ENOENT) rc = 0;  /* a hole */
    if (rc == 0 && got < want) rc = t->b->ops->zero(dst + got, want - got, t->b->ops->ctx);
    group_done(t->g, rc);
}

ssize_t fs_read_dev(const char *path, uint64_t off, size_t len, const rp_devbuf_t *b, size_t boff) {
    if (boff > b->len || len > b->len - boff) return -EINVAL;
    attr_t a;
    int rc = fs_getattr(path, &a);
    if (rc) return rc;
    if (a.is_dir) return -EISDIR;
    if (off >= a.size || !len) return 0;
    if (len > a.size - off) len = (size_t)(a.size - off);
    if (a.inl) {  /* Data-on-MDT: the bytes come with the entry, into host memory */
        rp_resp_t r;
        const uint8_t *d;
        size_t n;
        rc = mdt_inline_read(path, 0, off, (uint32_t)(len > UINT32_MAX ? UINT32_MAX : len), &a, &r, &d, &n);
        if (rc) return rc;
        if (a.inl) {
            if (n > len) n = len;
            rc = n ? b->ops->to_dev((uint8_t *)b->dev + boff, d, n, b->ops->ctx) : 0;
            rp_resp_free(&r);
            atomic_fetch_add(&g_dev_bounced, n);
            return rc ? rc : (ssize_t)n;
        }
        rp_resp_free(&r);  /* spilled meanwhile: read the stripes */
        ac_del(path);
        if ((rc = fs_getattr(path, &a)) != 0) return rc;
        if (off >= a.size) return 0;
        if (len > a.size - off) len = (size_t)(a.size - off);
    }
    if (!a.has_layout || !a.ss) return -EIO;
    uint64_t end = off + len, first = off / a.ss, last = (end - 1) / a.ss;
    int n = (int)(last - first + 1);
    dev_read_t *tasks = calloc((size_t)n, sizeof(*tasks));
    void **args = xmalloc((size_t)n * sizeof(void *));
    group_t g;
    group_init(&g, n);
    for (int i = 0; i < n; i++) {
        uint64_t idx = first + (uint64_t)i, s0 = idx * a.ss;
        uint64_t lo = off > s0 ? off : s0, hi = end < s0 + a.ss ? end : s0 + a.ss;
        tasks[i] = (dev_read_t){&g, path, &a, idx, lo - s0, hi - s0, b, boff + (size_t)(lo - off)};
        args[i] = &tasks[i];
    }
    rc = run_all(dev_read_task, args, n, &g);
    free(tasks);
    free(args);
    return rc ? rc : (ssize_t)len;
}

/* through host memory: the device range copied out in pieces, written as usual */
static ssize_t write_dev_bounced(const char *path, uint64_t off, size_t len, const rp_devbuf_t *b, size_t boff) {
    size_t chunk = 16u << 20, done = 0;
    uint8_t *tmp = rp_bulk_alloc(len < chunk ? len : chunk);
    if (!tmp) return -ENOMEM;
    int rc = 0;
    while (done < len && !rc) {
        size_t n = len - done < chunk ? len - done : chunk;
        rc = b->ops->from_dev(tmp, (const uint8_t *)b->dev + boff + done, n, b->ops->ctx);
        if (!rc) rc = fs_write_range(path, off + done, tmp, n);
        if (!rc) { done += n; atomic_fetch_add(&g_dev_bounced, n); }
    }
    rp_bulk_free(tmp);
    return rc ? rc : (ssize_t)len;
}

ssize_t fs_write_dev(const char *path, uint64_t off, size_t len, const rp_devbuf_t *b, size_t boff) {
    if (boff > b->len || len > b->len - boff) return -EINVAL;
    if (!len) return 0;
    attr_t a;
    int rc = fs_getattr(path, &a);
    if (rc == -ENOENT) rc = fs_create_file(path, &a);
    if (rc) return rc;
    if (a.is_dir) return -EISDIR;
    if (!b->mem || (a.inl && off + len <= inline_hint(&a)))
        return write_dev_bounced(path, off, len, b, boff);  /* small: into the MDT entry */
    /* striped: one segment per stripe, read by each OST out of the device
     * (fs_write_segs spills an inline file first: device bytes never go
     * through the CPU) */
    wseg_t seg = { (const uint8_t *)b->dev + boff, len, b->mem };
    rc = fs_write_segs(path, off, &seg, 1);
    if (rc == 0) { atomic_fetch_add(&g_dev_direct, len); return (ssize_t)len; }
    /* the NIC could not reach the device memory (its registration failed on
     * this host): the same bytes again through host memory -- rewriting the
     * range is idempotent */
    if (rc == -EIO || rc == -EFAULT) return write_dev_bounced(path, off, len, b, boff);
    return rc;
}

/* ---------------------------------------------------------------- stripe read cache
 * Per open file (fs/posix_api.py StripeReadCache): whole stripes, LRU, with
 * readahead into the stripes that follow. Refcounted: readahead tasks may
 * outlive the handle. clear() bumps the generation so in-flight fetches
 * from before a write are dropped. */

/* Replies kept as they arrived instead of copied: at most this many, they
 * are the transport's registered buffers (ROCE_BUFPOOL_MAX, 512) */
#define SC_KEEP_MAX 128
static atomic_int g_sc_kept;
/* how far a sequential reader is read ahead once it has shown to be one, in
 * bytes (Lustre: max_read_ahead_per_file_mb, 64) */
#define RA_SEQ_MAX (32u << 20)

static void sc_drop(sc_slot *s) {
    if (s->resp.raw) { resp_free(&s->resp); memset(&s->resp, 0, sizeof(s->resp)); atomic_fetch_sub(&g_sc_kept, 1); }
    else rp_bulk_free(s->data);
    s->data = NULL;
    s->len = 0;
    s->idx = -1;
    s->state = 0;
}
/* caller holds lk: done copying */
static void sc_unpin(sc_slot *s) {
    if (--s->pins == 0 && s->state == 3) sc_drop(s);
}

scache_t *sc_new(const char *path, const attr_t *a) {
    scache_t *c = calloc(1, sizeof(*c));
    pthread_mutex_init(&c->lk, NULL);
    pthread_cond_init(&c->cv, NULL);
    atomic_init(&c->refs, 1);
    c->n = cfg.scache_slots > 0 ? cfg.scache_slots : SCACHE_SLOTS;
    c->s = xmalloc(sizeof(sc_slot) * (size_t)c->n);
    memset(c->s, 0, sizeof(sc_slot) * (size_t)c->n);
    for (int i = 0; i < c->n; i++) c->s[i].idx = -1;
    c->path = xstrdup(path);
    c->a = *a;
    return c;
}

void sc_unref(scache_t *c) {
    if (atomic_fetch_sub(&c->refs, 1) != 1) return;
    for (int i = 0; i < c->n; i++) sc_drop(&c->s[i]);
    free(c->s);
    free(c->path);
    pthread_mutex_destroy(&c->lk);
    pthread_cond_destroy(&c->cv);
    free(c);
}

void sc_clear(scache_t *c) {
    pthread_mutex_lock(&c->lk);
    c->gen++;
    for (int i = 0; i < c->n; i++) {
        if (c->s[i].pins) { c->s[i].idx = -2; c->s[i].state = 3; }
        else sc_drop(&c->s[i]);
    }
    pthread_cond_broadcast(&c->cv);
    pthread_mutex_unlock(&c->lk);
}

static sc_slot *sc_find(scache_t *c, int64_t idx) {
    for (int i = 0; i < c->n; i++)
        if (c->s[i].idx == idx) return &c->s[i];
    return NULL;
}

/* caller holds lk: a slot to mark in flight for idx, evicting the LRU ready
 * one; NULL if every slot is in flight (then fetch without caching) */
static sc_slot *sc_claim(scache_t *c, int64_t idx) {
    sc_slot *victim = NULL;
    for (int i = 0; i < c->n; i++) {
        sc_slot *s = &c->s[i];
        if (s->idx == -1) { victim = s; break; }
        if (s->state == 2 && !s->pins && (!victim || s->lru < victim->lru)) victim = s;
    }
    if (!victim) return NULL;
    sc_drop(victim);
    victim->idx = idx;
    victim->state = 1;
    victim->gen = c->gen;
    return victim;
}

/* fetch stripe idx of path (hole -> empty) */
static int fetch_stripe(const char *path, const attr_t *a, uint64_t idx, uint8_t **data, size_t *len, resp_t *keep) {
    char key[4200];
    stripe_key(key, sizeof(key), path, idx);
    rp_peer_t *peer = &g_osts[ost_for_stripe(a, idx)];
    if (cfg.direct_read && !atomic_load(&peer->no_lease)) {
        /* whole object, one-sided: the lease says how big it is */
        uint8_t *buf = rp_bulk_alloc(a->ss);
        if (buf) {
            size_t got = 0;
            int rc = direct_read(peer, key, 0, (size_t)a->ss, buf, &got);
            if (rc == 0) { *data = buf; *len = got; return 0; }
            rp_bulk_free(buf);
            if (rc == -ENOENT) { *data = NULL; *len = 0; return 0; }
        }
    }
    resp_t r;
    int rc = ost_get(peer, key, &r);
    if (rc == -ENOENT) { *data = NULL; *len = 0; return 0; }
    if (rc) return rc;
    if (keep && r.raw && r.vlen >= 64 * 1024) {
        if (atomic_fetch_add(&g_sc_kept, 1) < SC_KEEP_MAX) {
            *keep = r;
            *data = (uint8_t *)r.val;
            *len = r.vlen;
            return 0;
        }
        atomic_fetch_sub(&g_sc_kept, 1);
    }
    *data = xmalloc(r.vlen);
    memcpy(*data, r.val, r.vlen);
    *len = r.vlen;
    resp_free(&r);
    return 0;
}

static void sc_store(scache_t *c, int64_t idx, uint64_t gen, uint8_t *data, size_t len, resp_t *resp, int ok) {
    pthread_mutex_lock(&c->lk);
    sc_slot *s = sc_find(c, idx);
    if (s && s->state == 1 && s->gen == gen && gen == c->gen) {
        if (ok) {
            s->data = data;
            s->len = len;
            s->resp = *resp;
            s->state = 2;
            s->lru = ++c->tick;
            data = NULL;
            resp->raw = NULL;
        } else {
            s->idx = -1;  /* failed: let a reader retry and see the error */
            s->state = 0;
        }
    }
    pthread_cond_broadcast(&c->cv);
    pthread_mutex_unlock(&c->lk);
    if (resp->raw) { resp_free(resp); atomic_fetch_sub(&g_sc_kept, 1); }
    else rp_bulk_free(data);
}

typedef struct {
    scache_t *c;
    int64_t idx;
    uint64_t gen;
    group_t *g;   /* NULL for readahead */
} sc_fetch_t;

static void sc_fetch_task(void *arg) {
    sc_fetch_t *f = arg;
    uint8_t *d = NULL;
    size_t n = 0;
    pthread_mutex_lock(&f->c->lk);
    attr_t a = f->c->a;  /* the layout never changes; the size may */
    pthread_mutex_unlock(&f->c->lk);
    resp_t keep = {0};
    int rc = fetch_stripe(f->c->path, &a, (uint64_t)f->idx, &d, &n, &keep);
    sc_store(f->c, f->idx, f->gen, d, n, &keep, rc == 0);
    if (f->g) {
        group_done(f->g, rc);
    } else {
        sc_unref(f->c);
        free(f);
    }
}

/* Serve [off, off+len) of the file into out (len already clamped to size). */
int sc_read(scache_t *c, const attr_t *a, uint64_t off, size_t len, uint8_t *out) {
    uint64_t end = off + len, first = off / a->ss, last = (end - 1) / a->ss;
    int n = (int)(last - first + 1);
    sc_fetch_t *fs = calloc((size_t)n, sizeof(*fs));
    void **args = xmalloc((size_t)n * sizeof(void *));
    uint8_t **direct = calloc((size_t)n, sizeof(uint8_t *));  /* uncached fetches */
    size_t *dlen = calloc((size_t)n, sizeof(size_t));
    int nfetch = 0, rc = 0;
    group_t g;
    /* 1. claim what is missing */
    pthread_mutex_lock(&c->lk);
    for (int i = 0; i < n; i++) {
        int64_t idx = (int64_t)(first + (uint64_t)i);
        sc_slot *s = sc_find(c, idx);
        if (s) continue;
        s = sc_claim(c, idx);
        if (!s) continue;  /* every slot busy: step 3 fetches it directly */
        fs[nfetch] = (sc_fetch_t){c, idx, c->gen, &g};
        args[nfetch] = &fs[nfetch];
        nfetch++;
    }
    /* and what a sequential reader will ask for next (other OSTs, other
     * drives) -- before waiting for this read's own stripes. The window
     * starts at two stripes per OST and doubles while the reads follow one
     * another: a file read once, in full, keeps the drives busy; one that is
     * looked into is not read ahead of by much. */
    int base = cfg.readahead < 0 ? 2 * cfg.nost : cfg.readahead, top = base;
    if (cfg.readahead < 0 && (uint64_t)top < RA_SEQ_MAX / a->ss) top = (int)(RA_SEQ_MAX / a->ss);
    if (first > c->ra_next || last + 1 < c->ra_next) c->ra = 0;  /* went elsewhere */
    if (c->ra < base) c->ra = base;
    else if (last + 1 > c->ra_next) c->ra = c->ra * 2 < top ? c->ra * 2 : top;
    c->ra_next = last + 1;
    int ra = c->ra, room = c->n - n;
    if (ra > room) ra = room;  /* never more than the cache can hold next to this read */
    sc_fetch_t **ahead = ra > 0 ? xmalloc((size_t)ra * sizeof(*ahead)) : NULL;
    int nahead = 0;
    if (ra > 0 && a->size) {
        uint64_t last_stripe = (a->size - 1) / a->ss;
        for (uint64_t idx = last + 1; idx <= last_stripe && idx <= last + (uint64_t)ra; idx++) {
            if (sc_find(c, (int64_t)idx)) continue;
            sc_slot *s = sc_claim(c, (int64_t)idx);
            if (!s) break;
            sc_fetch_t *f = xmalloc(sizeof(*f));
            *f = (sc_fetch_t){c, (int64_t)idx, c->gen, NULL};
            atomic_fetch_add(&c->refs, 1);
            ahead[nahead++] = f;
        }
    }
    pthread_mutex_unlock(&c->lk);
    /* 2. fetch them in parallel */
    if (nfetch) group_init(&g, nfetch);
    for (int i = 0; i < nfetch - 1; i++) pool_submit(sc_fetch_task, args[i]);
    for (int i = 0; i < nahead; i++) pool_submit(sc_fetch_task, ahead[i]);
    free(ahead);
    if (nfetch) {
        sc_fetch_task(args[nfetch - 1]);
        rc = group_wait(&g);
    }
    /* 3. assemble, waiting for stripes someone else (readahead) is fetching */
    for (int i = 0; i < n && rc == 0; i++) {
        uint64_t idx = first + (uint64_t)i, s0 = idx * a->ss;
        uint64_t lo = off > s0 ? off : s0, hi = end < s0 + a->ss ? end : s0 + a->ss;
        uint8_t *dst = out + (lo - off);
        pthread_mutex_lock(&c->lk);
        sc_slot *s;
        for (;;) {
            s = sc_find(c, (int64_t)idx);
            if (!s || s->state == 2) break;
            pthread_cond_wait(&c->cv, &c->lk);
        }
        if (s) {
            s->lru = ++c->tick;
            size_t have = s->len > lo - s0 ? s->len - (lo - s0) : 0;
            size_t want = hi - lo, take = have < want ? have : want;
            /* the copy without the lock: the replies of the stripes behind
             * this one are stored meanwhile */
            const uint8_t *from = s->data + (lo - s0);
            s->pins++;
            pthread_mutex_unlock(&c->lk);
            if (take) memcpy(dst, from, take);
            if (take < want) memset(dst + take, 0, want - take);
            pthread_mutex_lock(&c->lk);
            /* read to its end: a reply's buffer goes back to the transport */
            if (s->resp.raw && s->state == 2 && take == have) { s->idx = -2; s->state = 3; }
            sc_unpin(s);
            pthread_mutex_unlock(&c->lk);
            continue;
        }
        pthread_mutex_unlock(&c->lk);
        /* not cacheable (all slots busy) or dropped by a clear: fetch directly */
        rc = fetch_stripe(c->path, a, idx, &direct[i], &dlen[i], NULL);
        if (rc) break;
        size_t have = dlen[i] > lo - s0 ? dlen[i] - (lo - s0) : 0;
        size_t want = hi - lo, take = have < want ? have : want;
        if (take) memcpy(dst, direct[i] + (lo - s0), take);
        if (take < want) memset(dst + take, 0, want - take);
    }
    for (int i = 0; i < n; i++) rp_bulk_free(direct[i]);
    free(direct);
    free(dlen);
    free(fs);
    free(args);
    if (rc) return rc;
    return 0;
}

/* ---------------------------------------------------------------- handles */

/* open file handles, so a truncate through any path/fd drops every open
 * handle's cached stripes of that file */
static handle_t **g_open;
static size_t g_nopen, g_capopen;
static pthread_mutex_t g_open_lk = PTHREAD_MUTEX_INITIALIZER;

void open_register(handle_t *h) {
    pthread_mutex_lock(&g_open_lk);
    if (g_nopen == g_capopen) {
        g_capopen = g_capopen ? 2 * g_capopen : 256;
        g_open = realloc(g_open, g_capopen * sizeof(*g_open));
    }
    g_open[g_nopen++] = h;
    pthread_mutex_unlock(&g_open_lk);
}

static void open_unregister(handle_t *h) {
    pthread_mutex_lock(&g_open_lk);
    for (size_t i = 0; i < g_nopen; i++)
        if (g_open[i] == h) { g_open[i] = g_open[--g_nopen]; break; }
    pthread_mutex_unlock(&g_open_lk);
}

void invalidate_open_caches(const char *path) {
    pthread_mutex_lock(&g_open_lk);
    for (size_t i = 0; i < g_nopen; i++)
        if (g_open[i]->sc && !strcmp(g_open[i]->path, path)) {
            sc_clear(g_open[i]->sc);
            g_open[i]->pre_ok = 0;
            g_open[i]->wr_end = 0;  /* a truncate: the size is the MDT's again */
            ra_drop(g_open[i]->ra);
        }
    pthread_mutex_unlock(&g_open_lk);
}

/* What stat() must report on the client that is writing: a handle buffers
 * writes (up to DIRTY_CAP, then write-behind), and the MDT learns the new
 * size when they are flushed. A program that writes and then stats before
 * closing (DuckDB checks a written file's size this way) would otherwise see
 * a size short by the buffered tail. */
int fs_stat(const char *path, attr_t *a) {
    int rc = fs_getattr(path, a);
    if (rc || a->is_dir) return rc;
    pthread_mutex_lock(&g_open_lk);
    for (size_t i = 0; i < g_nopen; i++)
        if (g_open[i]->wr_end > a->size && !strcmp(g_open[i]->path, path)) a->size = g_open[i]->wr_end;
    pthread_mutex_unlock(&g_open_lk);
    return 0;
}

handle_t *handle_new(const char *path, int is_dir) {
    handle_t *h = calloc(1, sizeof(*h));
    h->is_dir = is_dir;
    h->path = xstrdup(path);
    pthread_mutex_init(&h->lk, NULL);
    return h;
}

static int wb_wait(handle_t *h);

void handle_free(handle_t *h) {
    wb_wait(h);  /* a release always flushes first; this covers the paths that do not */
    if (h->sc) open_unregister(h);
    ra_free(h->ra);
    for (size_t i = 0; i < h->ndirty; i++) rp_bulk_free(h->dirty[i].base ? h->dirty[i].base : h->dirty[i].data);
    free(h->dirty);
    for (size_t i = 0; i < h->ndents; i++) free(h->dents[i].name);
    free(h->dents);
    if (h->sc) sc_unref(h->sc);
    free(h->pre);
    free(h->path);
    pthread_mutex_destroy(&h->lk);
    free(h);
}

/* caller holds h->lk. Coalesce this fd's writes into runs (in write order
 * for overlaps: later writes win) and send each run with one striped
 * write_range, like fs/fuse_lowlevel.py _flush_handle. */
static int flush_now(handle_t *h) {
    if (!h->ndirty) return 0;
    dirty_t *v = h->dirty;
    size_t n = h->ndirty;
    /* stable merge sort of indices by offset */
    size_t *order = xmalloc(n * sizeof(size_t));
    for (size_t i = 0; i < n; i++) order[i] = i;
    /* simple stable merge sort on indices */
    size_t *tmp = xmalloc(n * sizeof(size_t));
    for (size_t w = 1; w < n; w *= 2)
        for (size_t lo = 0; lo < n; lo += 2 * w) {
            size_t mid = lo + w < n ? lo + w : n, hi = lo + 2 * w < n ? lo + 2 * w : n;
            size_t i = lo, j = mid, k = lo;
            while (i < mid && j < hi) tmp[k++] = v[order[j]].off < v[order[i]].off ? order[j++] : order[i++];
            while (i < mid) tmp[k++] = order[i++];
            while (j < hi) tmp[k++] = order[j++];
            memcpy(order + lo, tmp + lo, (hi - lo) * sizeof(size_t));
        }
    free(tmp);
    int rc = 0;
    size_t i = 0;
    {   /* every run clean (no overlaps): all of them at once */
        size_t nr = 0, cap = 16;
        wrun_t *runs = xmalloc(cap * sizeof(*runs));
        wseg_t *segs = xmalloc(n * sizeof(*segs));
        int clean = 1;
        for (size_t a = 0; a < n && clean; a++) {
            dirty_t *d = &v[order[a]];
            segs[a] = (wseg_t){ d->data, d->len, NULL };
            if (a && d->off < v[order[a - 1]].off + v[order[a - 1]].len) { clean = 0; break; }
            if (a && d->off == v[order[a - 1]].off + v[order[a - 1]].len && runs[nr - 1].nsegs < 1 << 20) {
                runs[nr - 1].nsegs++;
                continue;
            }
            if (nr == cap) { cap *= 2; runs = xrealloc(runs, cap * sizeof(*runs)); }
            runs[nr++] = (wrun_t){ d->off, &segs[a], 1 };
        }
        if (clean && nr > 1) {
            rc = fs_write_runs(h->path, runs, (int)nr);
            if (rc == 0) i = n;
        }
        free(runs);
        free(segs);
        if (clean && nr > 1 && rc) {  /* nothing known written: all of it stays buffered */
            free(order);
            if (h->sc) sc_clear(h->sc);
            return rc;
        }
    }
    while (i < n && rc == 0) {
        uint64_t run_start = v[order[i]].off, run_end = run_start + v[order[i]].len;
        size_t j = i + 1;
        while (j < n && v[order[j]].off <= run_end) {
            uint64_t e = v[order[j]].off + v[order[j]].len;
            if (e > run_end) run_end = e;
            j++;
        }
        size_t rl = (size_t)(run_end - run_start);
        size_t cnt = j - i;
        int clean = 1;  /* pieces exactly adjacent, no overlap: send them where they are */
        for (size_t a = i + 1; a < j && clean; a++)
            if (v[order[a]].off != v[order[a - 1]].off + v[order[a - 1]].len) clean = 0;
        if (clean) {
            wseg_t *segs = xmalloc(cnt * sizeof(*segs));
            for (size_t a = 0; a < cnt; a++) segs[a] = (wseg_t){ v[order[i + a]].data, v[order[i + a]].len, NULL };
            rc = fs_write_segs(h->path, run_start, segs, (int)cnt);
            free(segs);
        } else {
            /* overlapping writes: apply in original order so a later one
             * wins, into arena memory (read in place by the OSTs) */
            uint8_t *run = rp_bulk_alloc(rl);
            if (!run) run = xmalloc(rl);
            memset(run, 0, rl);
            size_t *byorig = xmalloc(cnt * sizeof(size_t));
            memcpy(byorig, order + i, cnt * sizeof(size_t));
            for (size_t a = 1; a < cnt; a++) {  /* sort the run's members by original index */
                size_t x = byorig[a], b = a;
                while (b > 0 && byorig[b - 1] > x) { byorig[b] = byorig[b - 1]; b--; }
                byorig[b] = x;
            }
            for (size_t a = 0; a < cnt; a++) {
                dirty_t *d = &v[byorig[a]];
                memcpy(run + (d->off - run_start), d->data, d->len);
            }
            free(byorig);
            rc = fs_write_range(h->path, run_start, run, rl);
            rp_bulk_free(run);
        }
        if (rc == 0) i = j;
    }
    /* Runs order[0..i) were written; anything from the failed run on stays
     * buffered (in original order), so FLUSH/RELEASE retries it and reports
     * the error at close instead of the data vanishing silently. */
    uint8_t *keep = calloc(n, 1);
    for (size_t k = i; k < n; k++) keep[order[k]] = 1;
    free(order);
    size_t w = 0;
    h->dirty_bytes = 0;
    for (size_t k = 0; k < n; k++) {
        if (keep[k]) { v[w++] = v[k]; h->dirty_bytes += v[k].len; }
        else rp_bulk_free(v[k].base ? v[k].base : v[k].data);
    }
    free(keep);
    h->ndirty = w;
    if (h->sc) sc_clear(h->sc);
    return rc;
}


/* ---- write-behind ----
 * handle_write hands a full buffer to a thread of its own and goes on
 * buffering; one batch is in flight per handle, so batches reach the OSTs
 * in write order (a later overlapping write still wins). Every explicit
 * flush -- fsync, close, a read or stat or truncate through the fd -- first
 * waits for the batch, so nothing is acknowledged durable before it is. */
static void *wb_main(void *arg) {
    handle_t *h = arg, t;
    memset(&t, 0, sizeof(t));
    t.path = h->path;
    t.dirty = h->wb_dirty;
    t.ndirty = h->wb_n;
    t.capdirty = h->wb_cap;
    h->wb_rc = flush_now(&t);
    h->wb_dirty = t.dirty;  /* what is left of it (a failed run on) */
    h->wb_n = t.ndirty;
    return NULL;
}

/* caller holds h->lk */
static int wb_wait(handle_t *h) {
    if (!h->wb_on) return 0;
    pthread_join(h->wb_thr, NULL);
    h->wb_on = 0;
    int rc = h->wb_rc;
    if (h->wb_n) {  /* not written: back in front of the newer writes, retried by the next flush */
        size_t n = h->wb_n + h->ndirty;
        dirty_t *v = xmalloc((n ? n : 1) * sizeof(*v));
        memcpy(v, h->wb_dirty, h->wb_n * sizeof(*v));
        if (h->ndirty) memcpy(v + h->wb_n, h->dirty, h->ndirty * sizeof(*v));
        for (size_t i = 0; i < h->wb_n; i++) h->dirty_bytes += h->wb_dirty[i].len;
        free(h->dirty);
        h->dirty = v;
        h->ndirty = h->capdirty = n;
    }
    free(h->wb_dirty);
    h->wb_dirty = NULL;
    h->wb_n = h->wb_cap = 0;
    if (h->sc) sc_clear(h->sc);
    return rc;
}

static int wb_start(handle_t *h) {
    int rc = wb_wait(h);
    if (rc) return rc;  /* reported to this write; the data stays buffered */
    h->wb_dirty = h->dirty;
    h->wb_n = h->ndirty;
    h->wb_cap = h->capdirty;
    h->wb_rc = 0;
    h->dirty = NULL;
    h->ndirty = h->capdirty = h->dirty_bytes = 0;
    if (pthread_create(&h->wb_thr, NULL, wb_main, h) == 0) { h->wb_on = 1; return 0; }
    h->dirty = h->wb_dirty;  /* no thread: as before, the writer flushes */
    h->ndirty = h->wb_n;
    h->capdirty = h->wb_cap;
    for (size_t i = 0; i < h->ndirty; i++) h->dirty_bytes += h->dirty[i].len;
    h->wb_dirty = NULL;
    h->wb_n = h->wb_cap = 0;
    return flush_now(h);
}

static int handle_flush_bytes(handle_t *h) {
    int rc = wb_wait(h);
    int rc2 = flush_now(h);  /* retries what a failed batch left too */
    int rc3 = atomic_load(&g_dc_count) ? fs_create_pending(h->path) : 0;  /* never written: created now */
    return rc2 ? rc2 : (h->ndirty ? rc : rc3);
}
/* fsync, close, a read after a write: an erasure-coded file's open groups get
 * their parity too. Not when the buffer is only full (handle_write): a group
 * half-way through would be closed there and made from its stripes later. */
int handle_flush(handle_t *h) {
    int rc = handle_flush_bytes(h);
    int rc2 = ec_flush(h->path);
    return rc ? rc : rc2;
}

/* ---------------------------------------------------------------- handle I/O
 * The library's own read/write through a handle (the interception library
 * uses these; the FUSE daemon has zero-copy variants of the same logic). */
int handle_write(handle_t *h, uint64_t off, const uint8_t *data, size_t len, uint8_t *base) {
    ra_drop(h->ra);  /* this fd's reads ahead may predate this write */
    if (off + len > h->wr_end) h->wr_end = off + len;
    if (h->ndirty == h->capdirty) {
        h->capdirty = h->capdirty ? 2 * h->capdirty : 64;
        h->dirty = xrealloc(h->dirty, h->capdirty * sizeof(dirty_t));
    }
    dirty_t *d = &h->dirty[h->ndirty++];
    d->off = off;
    d->len = len;
    if (base && len >= FUSE_BUF_SIZE / 2) {
        d->data = (uint8_t *)data;
        d->base = base;
    } else {
        d->data = rp_bulk_alloc(len);
        if (!d->data) d->data = xmalloc(len);
        memcpy(d->data, data, len);
        d->base = NULL;
        if (base) rp_bulk_free(base);
    }
    h->dirty_bytes += len;
    if (h->dirty_bytes < DIRTY_CAP) return 0;  /* bound memory per handle: two buffers with write-behind */
    return g_write_behind ? wb_start(h) : handle_flush_bytes(h);
}

ssize_t handle_read(handle_t *h, uint64_t off, uint8_t *out, size_t len) {
    if (h->pre_ok && !h->ndirty && !h->wb_on) {  /* the content the open fetched */
        if (off >= h->pre_len) return 0;
        size_t n = h->pre_len - (size_t)off < len ? h->pre_len - (size_t)off : len;
        memcpy(out, h->pre + off, n);
        h->next_off = off + n;
        return (ssize_t)n;
    }
    int rc = handle_flush(h);  /* same-fd read-after-write */
    attr_t a;
    if (!rc) rc = fs_getattr(h->path, &a);
    if (!rc && a.is_dir) rc = -EISDIR;
    if (rc) return rc;
    if (a.inl) {  /* Data-on-MDT: one MDT round trip, which also says if it is still inline */
        resp_t r;
        const uint8_t *d;
        size_t n;
        rc = mdt_inline_read(h->path, 0, off, (uint32_t)(len > UINT32_MAX ? UINT32_MAX : len), &a, &r, &d, &n);
        if (rc) return rc;
        ac_put(h->path, &a);
        if (a.inl) {
            if (n > len) n = len;
            memcpy(out, d, n);
            resp_free(&r);
            h->next_off = off + n;
            return (ssize_t)n;
        }
        resp_free(&r);  /* spilled meanwhile: read the stripes */
    }
    if (off >= a.size) return 0;
    if (off + len > a.size) len = (size_t)(a.size - off);
    if (!a.has_layout || !a.ss) return -EIO;
    if (EC_K(&a) && (ec_any_down() || g_ec_repair)) {
        rc = ec_read(h->path, &a, off, len, out);
    } else if (off != h->next_off && len < a.ss) {
        rc = ra_read(h, &a, off, len, out);  /* random/strided: exact bytes only (and stride readahead) */
    } else {  /* sequential: whole-stripe cache + readahead */
        if (!h->sc) h->sc = sc_new(h->path, &a);
        pthread_mutex_lock(&h->sc->lk);
        h->sc->a = a;
        pthread_mutex_unlock(&h->sc->lk);
        rc = sc_read(h->sc, &a, off, len, out);
    }
    if (rc && rc != -ENOENT && EC_K(&a)) rc = ec_read(h->path, &a, off, len, out);  /* a server is away */
    if (rc) return rc;
    h->next_off = off + len;
    return (ssize_t)len;
}

/* ---------------------------------------------------------------- statfs
 * Summed from the servers' STATS (an OST's tier_capacity / tier_used, an
 * MDT's table_slots / table_used): IOR and mdtest print it as "FS: ... Used
 * FS: ..." -- a fixed 1 TiB / 50% there made a 6.8 TB write look larger than
 * the file system. */
static uint64_t json_u64(const char *j, size_t n, const char *key, int *found) {
    char pat[64];
    snprintf(pat, sizeof(pat), "\"%s\": ", key);
    size_t pl = strlen(pat);
    for (size_t i = 0; i + pl < n; i++)
        if (!memcmp(j + i, pat, pl)) { *found = 1; return strtoull(j + i + pl, NULL, 10); }
    *found = 0;
    return 0;
}

static pthread_mutex_t g_statfs_lk = PTHREAD_MUTEX_INITIALIZER;
static double g_statfs_at;
static uint64_t g_statfs_v[4];
static int g_statfs_rc = -1;

int fs_statfs(uint64_t *bt, uint64_t *bu, uint64_t *ft, uint64_t *fu) {
    pthread_mutex_lock(&g_statfs_lk);
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    double now = ts.tv_sec + ts.tv_nsec / 1e9;
    if (g_statfs_rc < 0 || now - g_statfs_at > 10) {
        uint64_t v[4] = {0, 0, 0, 0};
        int got = 0;
        for (int k = 0; k < 2; k++) {
            int n = k ? cfg.nmdt : cfg.nost;
            for (int i = 0; i < n; i++) {
                rp_resp_t r;
                if (rp_rpc(k ? &g_mdts[i] : &g_osts[i], RP_STATS, "", NULL, 0, NULL, 0, &r)) continue;
                if (r.op == RP_STATS_OK) {
                    int f1, f2;
                    uint64_t a = json_u64((const char *)r.val, r.vlen, k ? "table_slots" : "tier_capacity", &f1);
                    uint64_t b = json_u64((const char *)r.val, r.vlen, k ? "table_used" : "tier_used", &f2);
                    if (f1 && f2) { v[2 * k] += a; v[2 * k + 1] += b; if (!k) got = 1; }
                }
                rp_resp_free(&r);
            }
        }
        memcpy(g_statfs_v, v, sizeof(v));
        g_statfs_rc = got ? 0 : 1;
        g_statfs_at = now;
    }
    *bt = g_statfs_v[0]; *bu = g_statfs_v[1]; *ft = g_statfs_v[2]; *fu = g_statfs_v[3];
    int rc = g_statfs_rc;
    pthread_mutex_unlock(&g_statfs_lk);
    return rc;
}

/* ---------------------------------------------------------------- init */
int rpfs_init(void) {
    const char *ie = getenv("ROCEPOOL_CLIENT_INLINE");
    if (ie && !strcmp(ie, "0")) cfg.inline_ok = 0;
    const char *dc = getenv("ROCEPOOL_DIRTY_CAP_MIB");
    if (dc && atol(dc) > 0) g_dirty_cap = (size_t)atol(dc) << 20;
    const char *sra = getenv("ROCEPOOL_STRIDE_RA");
    const char *srb = getenv("ROCEPOOL_STRIDE_RA_BATCH");
    if (srb && *srb) g_stride_ra_batch = atoi(srb);
    const char *srf = getenv("ROCEPOOL_STRIDE_RA_FILL"), *srm = getenv("ROCEPOOL_STRIDE_RA_FILL_MIB");
    if (srf && *srf) g_stride_ra_fill = atoi(srf);
    if (srm && atoi(srm) > 0) g_stride_ra_fill_max = (size_t)atoi(srm) << 20;
    g_stride_ra = sra && *sra ? atoi(sra) : g_stride_ra_batch ? 128 : 16;
    const char *wbk = getenv("ROCEPOOL_WRITE_BATCH_KIB");
    if (wbk && *wbk) g_write_batch_kib = atoi(wbk) > 0 ? atoi(wbk) : 0;
    const char *wbl = getenv("ROCEPOOL_WRITE_BATCH_LANES");
    if (wbl && *wbl) g_write_batch_lanes = atoi(wbl) >= 1 && atoi(wbl) <= 16 ? atoi(wbl) : 1;
    const char *wbe = getenv("ROCEPOOL_WRITE_BEHIND");
    if (wbe && *wbe) g_write_behind = atoi(wbe) != 0;
    const char *ds = getenv("ROCEPOOL_DIR_STRIPE");
    if (ds && (!strcmp(ds, "0") || !strcmp(ds, "false") || !strcmp(ds, "no") || !strcmp(ds, "off"))) cfg.dir_stripe = 0;
    /* per-RPC reply timeout (60 s, rocepool_client.c): a request that gets no reply in time
     * fails the operation (EIO), it is never re-sent blindly. The
     * simulated cluster oversubscribes its host and raises it. */
    const char *to = getenv("ROCEPOOL_RPC_TIMEOUT_MS");
    if (to && atoi(to) > 0) rp_timeout_ms = atoi(to);
    const char *dr = getenv("ROCEPOOL_DIRECT_READ");
    if (dr && (!strcmp(dr, "0") || !strcmp(dr, "off"))) cfg.direct_read = 0;
    const char *dl = getenv("ROCEPOOL_DIRECT_LOOKUP");
    if (dl && *dl) g_direct_lookup = strcmp(dl, "0") && strcmp(dl, "off");
    const char *ma = getenv("ROCEPOOL_MDT_ASYNC");
    if (ma && !strcmp(ma, "1")) cfg.mdt_async = 1;
    /* ROCEPOOL_MDT_ASYNC_DATA=1 (with ROCEPOOL_MDT_ASYNC): a small file
     * created with its bytes is acknowledged before its commit too; this
     * process keeps the request and replays it after an MDT restart. Such
     * a file is durable at fsync / sync / exit (and within the pinger's
     * half second), not at its close. */
    const char *mad = getenv("ROCEPOOL_MDT_ASYNC_DATA");
    g_mdt_async_data = cfg.mdt_async && mad && !strcmp(mad, "1");
    const char *oa = getenv("ROCEPOOL_OST_ASYNC");
    if (oa && !strcmp(oa, "1")) g_ost_async = 1;
    for (int i = 0; i < MAX_PEERS; i++) pthread_mutex_init(&g_ot[i].lk, NULL);
    const char *dfc = getenv("ROCEPOOL_DEFER_CREATE");
    if (dfc && !strcmp(dfc, "1")) g_defer_create = 1;
    const char *ag = getenv("ROCEPOOL_AGENT");
    if (ag && *ag && strlen(ag) < sizeof(g_agent_path)) strcpy(g_agent_path, ag);
    const char *ss = getenv("ROCEPOOL_SCACHE_SLOTS");
    if (ss && atoi(ss) > 0) cfg.scache_slots = atoi(ss);
    if (cfg.nmdt < 1 || cfg.nost < 1) return -EINVAL;
    if (cfg.threads < 1) cfg.threads = 1;
    if (cfg.io_threads < 1) cfg.io_threads = 1;
    if (!cfg.stripe_size) cfg.stripe_size = 1u << 20;
    for (int i = 0; i < cfg.nmdt; i++) peer_init(&g_mdts[i], cfg.mdt[i]);
    for (int i = 0; i < cfg.nost; i++) peer_init(&g_osts[i], cfg.ost[i]);
    pthread_attr_t at;
    pthread_attr_init(&at);
    pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
    for (int i = 0; i < cfg.io_threads; i++) {
        pthread_t t;
        if (pthread_create(&t, &at, pool_worker, NULL)) { pthread_attr_destroy(&at); return -EAGAIN; }
    }
    pthread_attr_destroy(&at);
    return 0;
}
