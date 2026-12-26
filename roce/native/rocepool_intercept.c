/* rocepool_intercept.c -- the kernel-bypass client: an LD_PRELOAD library
 * that takes the POSIX calls an application makes on paths under
 * $ROCEPOOL_PREFIX and serves them from the native client core
 * (rocepool_fs.c) inside the application's own process -- no kernel VFS,
 * no FUSE, no /dev/fuse channel; the data goes from the application's
 * buffer into registered arena memory and from there by RDMA to the OSTs.
 * Everything else is passed to libc untouched (dlsym RTLD_NEXT). The same
 * idea as DAOS's libioil and WEKA's client library; IO500 permits it.
 *
 *   LD_PRELOAD=librocepool_intercept.so ROCEPOOL_PREFIX=/mnt/rocepool \
 *   ROCEPOOL_MDTS=h1:19901,... ROCEPOOL_OSTS=h1:19951,... ior -a POSIX -o /mnt/rocepool/f
 *
 * What is served: open/openat/creat (O_CREAT, O_EXCL, O_TRUNC, O_APPEND),
 * close, read/write/pread/pwrite/readv/writev, lseek, fstat/stat/lstat/
 * fstatat (and the __xstat family of older glibc), unlink/unlinkat, mkdir,
 * rmdir, access, opendir/readdir/closedir/dirfd/rewinddir, fsync,
 * ftruncate/truncate, dup/dup2/dup3, fcntl(F_GETFL/F_SETFL/F_DUPFD),
 * realpath, statfs/statvfs, chmod/chown/utimes (accepted, no-op), rename
 * (EXDEV: not supported), the _FORTIFY_SOURCE variants (__open_2,
 * __read_chk, __realpath_chk, ...) and fopen/fopen64/fdopen (a FILE built
 * with fopencookie over our descriptor, since libc's own streams call
 * libc internally and cannot be interposed). Not served: mmap of these
 * files (ENODEV), symlinks, hard links.
 *
 * Rules learnt from running real programs under it: never call strtok
 * (the host may be inside its own strtok loop -- io500 is), resolve libc
 * lazily in every entry point (another library's constructor may call
 * through us before ours ran -- libselinux does under nsenter), decide by
 * the prefix string alone before touching anything else.
 *
 * File descriptors: every file or directory opened here gets a REAL
 * descriptor (a dup of /dev/null) so the number is reserved in the kernel
 * and dup/close/select behave; a table maps it to the handle. A fork
 * inherits the table; the child re-initialises the core (threads do not
 * survive fork) on its first call.
 */
#define _GNU_SOURCE
#include "rocepool_fs.h"

#include <dirent.h>
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/statfs.h>
#include <sys/statvfs.h>
#include <sys/uio.h>
#include <time.h>
#include <sys/time.h>
#include <unistd.h>
#include <execinfo.h>
#include <signal.h>
#include <sys/syscall.h>

/* ---------------------------------------------------------------- libc */
#define REAL(name) static typeof(name) *real_##name
REAL(open); REAL(open64); REAL(openat); REAL(openat64); REAL(creat); REAL(creat64); REAL(close);
REAL(read); REAL(write); REAL(pread); REAL(pread64); REAL(pwrite); REAL(pwrite64); REAL(readv); REAL(writev);
REAL(lseek); REAL(lseek64); REAL(fstat); REAL(fstat64); REAL(stat); REAL(stat64); REAL(lstat); REAL(lstat64);
REAL(fstatat); REAL(fstatat64); REAL(unlink); REAL(unlinkat); REAL(mkdir); REAL(mkdirat); REAL(rmdir);
REAL(access); REAL(faccessat); REAL(opendir); REAL(fdopendir); REAL(readdir); REAL(readdir64); REAL(closedir);
REAL(dirfd); REAL(rewinddir); REAL(telldir); REAL(seekdir); REAL(fsync); REAL(fdatasync); REAL(sync); REAL(syncfs); REAL(ftruncate); REAL(ftruncate64); REAL(truncate);
REAL(truncate64); REAL(dup); REAL(dup2); REAL(dup3); REAL(fcntl); REAL(realpath); REAL(statfs); REAL(statvfs); REAL(statfs64); REAL(statvfs64);
REAL(chmod); REAL(fchmod); REAL(chown); REAL(rename); REAL(renameat); REAL(utimes); REAL(futimens); REAL(utimensat);
REAL(fchdir); REAL(chdir); REAL(fopen); REAL(fopen64); REAL(fdopen);

static void *sym(const char *name) {
    void *p = dlsym(RTLD_NEXT, name);
    if (!p) { fprintf(stderr, "rocepool_intercept: libc has no %s\n", name); abort(); }
    return p;
}

static int g_log;
static int g_open_prefetch = 1;  /* ROCEPOOL_OPEN_PREFETCH=0: open() looks up only, as before */
static int g_create_first = 1;   /* ROCEPOOL_CREATE_FIRST=0: open(O_CREAT) looks up first, as before */
static pthread_once_t g_libc_once = PTHREAD_ONCE_INIT;
static int g_libc_ok;
static void load_libc(void);
/* Another preloaded or dependent library's constructor may call libc through
 * us before our own constructor ran (libselinux's fopen("/proc/filesystems")
 * under nsenter): every entry point resolves libc first. */
#define ENSURE() do { if (__builtin_expect(!g_libc_ok, 0)) pthread_once(&g_libc_once, load_libc); } while (0)
/* Resolve libc before main() runs: every entry point below may be called
 * on a descriptor that is not ours before any path under the prefix is
 * seen (a plain `tail` reads stdin first). */
static void read_prefix(void);
/* ROCEPOOL_CRASH_REPORT (default on): a rank that dies of SIGBUS or SIGSEGV
 * says where -- the faulting address, the mapping it falls in (a
 * /dev/shm segment of MPI's or libfabric's, a file, anonymous memory),
 * and a backtrace -- then dies of the same signal. 6 x i3en.12xlarge
 * converged (gh-46646451390): both client probes died of "Bus error" and
 * nothing said where. Raw system calls only: open/read/write here are
 * this library's own. */
static void crash_puts(const char *t) { syscall(SYS_write, 2, t, strlen(t)); }
static void crash_hex(const char *k, unsigned long v) {
    char b[40]; int n = 0; const char *h = "0123456789abcdef";
    char d[20]; int m = 0;
    do { d[m++] = h[v & 15]; v >>= 4; } while (v && m < 16);
    for (const char *q = k; *q && n < 20; q++) b[n++] = *q;
    b[n++] = '0'; b[n++] = 'x';
    while (m) b[n++] = d[--m];
    b[n] = 0;
    crash_puts(b);
}
static void crash_mapping(unsigned long addr) {
    /* the /proc/self/maps line whose range holds addr */
    char buf[8192], line[512];
    int fd = (int)syscall(SYS_openat, AT_FDCWD, "/proc/self/maps", O_RDONLY | O_CLOEXEC);
    if (fd < 0) return;
    size_t ln = 0;
    for (;;) {
        long r = syscall(SYS_read, fd, buf, sizeof(buf));
        if (r <= 0) break;
        for (long i = 0; i < r; i++) {
            if (buf[i] != '\n') { if (ln < sizeof(line) - 1) line[ln++] = buf[i]; continue; }
            line[ln] = 0;
            unsigned long lo = 0, hi = 0; char *q = line;
            while (*q && *q != '-') { lo = lo * 16 + (unsigned long)(*q <= '9' ? *q - '0' : (*q | 32) - 'a' + 10); q++; }
            if (*q == '-') q++;
            while (*q && *q != ' ') { hi = hi * 16 + (unsigned long)(*q <= '9' ? *q - '0' : (*q | 32) - 'a' + 10); q++; }
            if (addr >= lo && addr < hi) { crash_puts(" mapping: "); crash_puts(line); syscall(SYS_close, fd); return; }
            ln = 0;
        }
    }
    crash_puts(" mapping: none (unmapped)");
    syscall(SYS_close, fd);
}
static void crash_handler(int sig, siginfo_t *si, void *uc) {
    (void)uc;
    char pid[16]; int n = 0; long p = (long)syscall(SYS_getpid); char d[16]; int m = 0;
    do { d[m++] = (char)('0' + p % 10); p /= 10; } while (p && m < 15);
    while (m) pid[n++] = d[--m];
    pid[n] = 0;
    crash_puts("rocepool: crash pid "); crash_puts(pid);
    crash_puts(sig == SIGBUS ? " SIGBUS" : " SIGSEGV");
    crash_hex(" code ", (unsigned long)si->si_code);
    crash_hex(" addr ", (unsigned long)si->si_addr);
    crash_mapping((unsigned long)si->si_addr);
    crash_puts("\n");
    void *bt[48];
    int k = backtrace(bt, 48);
    backtrace_symbols_fd(bt, k, 2);
    signal(sig, SIG_DFL);   /* SA_RESETHAND did it already; die of the same signal */
    raise(sig);
}
static void install_crash_report(void) {
    const char *e = getenv("ROCEPOOL_CRASH_REPORT");
    if (e && *e == '0') return;
    void *warm[2];
    backtrace(warm, 2);   /* loads libgcc's unwinder now, not inside the handler */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_sigaction = crash_handler;
    sa.sa_flags = SA_SIGINFO | SA_RESETHAND;
    sigemptyset(&sa.sa_mask);
    struct sigaction old;
    for (int sg = 0; sg < 2; sg++) {
        int s2 = sg ? SIGSEGV : SIGBUS;
        if (sigaction(s2, NULL, &old) == 0 && old.sa_handler == SIG_DFL) sigaction(s2, &sa, NULL);   /* never over a handler already there */
    }
}

__attribute__((constructor)) static void intercept_ctor(void) {
    pthread_once(&g_libc_once, load_libc);
    read_prefix();
    install_crash_report();
}
static int g_ready;
static pid_t g_pid;
/* ROCEPOOL_INTERCEPT_LOG: a one-line summary at exit (tests read it) */
__attribute__((destructor)) static void intercept_dtor(void) {
    /* every change this process was replied to durable before it is gone:
     * its copies of uncommitted ones go with it (ROCEPOOL_MDT_ASYNC) */
    if (g_ready == 1 && getpid() == g_pid) rpfs_commit();
    if (!g_log || g_ready != 1 || getpid() != g_pid) return;
    uint64_t dr, db, dl, ds, lk, lm;
    rp_direct_stats(&dr, &db, &dl, &ds);
    rp_lookup_stats(&lk, &lm);
    unsigned long long orr = 0, mr = 0;
    for (int i = 0; i < cfg.nost; i++) orr += atomic_load(&g_osts[i].rpcs);
    for (int i = 0; i < cfg.nmdt; i++) mr += atomic_load(&g_mdts[i].rpcs);
    unsigned long long pend, repl, lost, dcc, dcp, dcn;
    rpfs_commit_stats(&pend, &repl, &lost);
    rpfs_defer_stats(&dcc, &dcp, &dcn);
    unsigned long long ago, agf, oaw, oab, oal;
    rpfs_agent_stats(&ago, &agf);
    rpfs_ost_commit_stats(&oaw, &oab, &oal);
    uint64_t rai, rah, raw;
    rp_stride_ra_stats(&rai, &rah, &raw);
    uint64_t sab, san, saf;
    rp_statahead_stats(&sab, &san, &saf);
    fprintf(stderr, "rocepool_intercept[%d]: stats mdt_rpcs=%llu ost_rpcs=%llu direct_reads=%llu direct_bytes=%llu "
                    "leases=%llu stale_leases=%llu direct_lookups=%llu direct_lookup_misses=%llu "
                    "mdt_uncommitted=%llu mdt_replayed=%llu mdt_lost=%llu "
                    "stride_ra_issued=%llu stride_ra_hits=%llu stride_ra_wasted=%llu stride_ra_batches=%llu "
                    "creates_with_data=%llu creates_plain=%llu creates_pending=%llu agent_answered=%llu agent_fallback=%llu ost_async_writes=%llu ost_barriers=%llu ost_lost=%llu "
                    "statahead_batches=%llu statahead_names=%llu statahead_found=%llu\n",
            (int)getpid(), mr, orr,
            (unsigned long long)dr, (unsigned long long)db, (unsigned long long)dl, (unsigned long long)ds,
            (unsigned long long)lk, (unsigned long long)lm, pend, repl, lost,
            (unsigned long long)rai, (unsigned long long)rah, (unsigned long long)raw, (unsigned long long)rp_stride_ra_batches(), dcc, dcp, dcn, ago, agf, oaw, oab, oal,
            (unsigned long long)sab, (unsigned long long)san, (unsigned long long)saf);
}
static void load_libc(void) {
#define LOAD(name) real_##name = sym(#name)
    LOAD(open); LOAD(open64); LOAD(openat); LOAD(openat64); LOAD(creat); LOAD(creat64); LOAD(close);
    LOAD(read); LOAD(write); LOAD(pread); LOAD(pread64); LOAD(pwrite); LOAD(pwrite64); LOAD(readv); LOAD(writev);
    LOAD(lseek); LOAD(lseek64); LOAD(fstat); LOAD(fstat64); LOAD(stat); LOAD(stat64); LOAD(lstat); LOAD(lstat64);
    LOAD(fstatat); LOAD(fstatat64); LOAD(unlink); LOAD(unlinkat); LOAD(mkdir); LOAD(mkdirat); LOAD(rmdir);
    LOAD(access); LOAD(faccessat); LOAD(opendir); LOAD(fdopendir); LOAD(readdir); LOAD(readdir64); LOAD(closedir);
    LOAD(dirfd); LOAD(rewinddir); LOAD(telldir); LOAD(seekdir); LOAD(fsync); LOAD(fdatasync); LOAD(sync); LOAD(syncfs); LOAD(ftruncate); LOAD(ftruncate64); LOAD(truncate);
    LOAD(truncate64); LOAD(dup); LOAD(dup2); LOAD(dup3); LOAD(fcntl); LOAD(realpath); LOAD(statfs); LOAD(statvfs); LOAD(statfs64); LOAD(statvfs64);
    LOAD(chmod); LOAD(fchmod); LOAD(chown); LOAD(rename); LOAD(renameat); LOAD(utimes); LOAD(futimens); LOAD(utimensat);
    LOAD(fchdir); LOAD(chdir); LOAD(fopen); LOAD(fopen64); LOAD(fdopen);
    g_libc_ok = 1;
#undef LOAD
}

/* ---------------------------------------------------------------- state */
static char g_prefix[PATH_MAX / 2];   /* "/mnt/rocepool", no trailing slash */
static size_t g_prefix_len;

/* The prefix alone decides whether a path concerns us; the client core
 * (connections, threads) is only brought up once a path under it is seen,
 * so a shell or mpirun carrying our environment stays untouched. */
static void read_prefix(void) {
    const char *prefix = getenv("ROCEPOOL_PREFIX");
    g_log = getenv("ROCEPOOL_INTERCEPT_LOG") ? atoi(getenv("ROCEPOOL_INTERCEPT_LOG")) : 0;
    { const char *op = getenv("ROCEPOOL_OPEN_PREFETCH"); if (op && !strcmp(op, "0")) g_open_prefetch = 0; }
    { const char *cf = getenv("ROCEPOOL_CREATE_FIRST"); if (cf && !strcmp(cf, "0")) g_create_first = 0; }
    if (!prefix || prefix[0] != '/' || strlen(prefix) >= sizeof(g_prefix)) return;
    snprintf(g_prefix, sizeof(g_prefix), "%s", prefix);
    g_prefix_len = strlen(g_prefix);
    while (g_prefix_len > 1 && g_prefix[g_prefix_len - 1] == '/') g_prefix[--g_prefix_len] = 0;
}

/* out = g_prefix + "/" + rel; -1 if it does not fit. */
static int join_prefix(char *out, size_t n, const char *rel) {
    size_t pl = g_prefix_len, rl = strlen(rel);
    if (pl + 1 + rl + 1 > n) return -1;
    memcpy(out, g_prefix, pl);
    if (rl) { out[pl] = '/'; memcpy(out + pl + 1, rel, rl + 1); }
    else out[pl] = 0;
    return 0;
}
static int g_ready = -1;          /* -1 unknown, 0 off (no config / init failed), 1 serving */
static pthread_mutex_t g_init_lk = PTHREAD_MUTEX_INITIALIZER;

typedef struct {
    handle_t *h;
    int refs;             /* descriptors sharing this (dup) */
    int is_dir;
    int flags;            /* O_APPEND / O_RDONLY ... */
    pthread_mutex_t lk;   /* position */
    uint64_t pos;
} ofile_t;

#define FD_TABLE 65536
static ofile_t *g_fds[FD_TABLE];
static pthread_rwlock_t g_fd_lk = PTHREAD_RWLOCK_INITIALIZER;

/* An open directory stream. A directory whose listing fits the first page
 * of every MDT is held whole (`ents`, name order). A larger one is
 * "paged": read as its MDTs' listings one after another, a page at a time
 * from any index (MDT op 13), so a reader that seeks into the middle
 * fetches only what it reads -- IO500 find's pfind -H 1 splits one huge
 * directory (mdtest-hard's) among its ranks by telldir/seekdir positions.
 * Positions spread the entries evenly over [0, LONG_MAX): pfind halves the
 * remaining position range to split, and every reader of the unchanged
 * directory maps a position to the same entry. */
typedef struct {
    int fd;               /* reserved real descriptor (dirfd) */
    char *path;
    dirent_t *ents;       /* whole listing (not paged) */
    size_t n, next;
    int paged;
    int nmdt;
    uint64_t base[MAX_PEERS + 1];   /* index of MDT k's first entry */
    uint64_t total, step, g;        /* entries, position step, next index */
    dirent_t *page[MAX_PEERS];      /* each MDT's current page */
    size_t page_n[MAX_PEERS];
    uint64_t page_at[MAX_PEERS];    /* MDT-local index of page[k][0] */
    struct dirent64 cur64;
    struct dirent cur;
    uint32_t path_h;      /* strhash state after "path/": an entry's inode continues it */
    int path_h_ok;
    int unprimed;         /* pages whose entries are not in the attribute cache yet (dir_prime_lazy) */
    attr_t cur_a;         /* the attributes that came with the entry in cur, */
    uint64_t cur_gen;     /* good while the attribute cache has not changed */
    int cur_ok;
} odir_t;

#define DIR_TABLE 4096
static odir_t *g_dirs[DIR_TABLE];
static int g_dir_hi;      /* slots at and above this are empty */
static pthread_mutex_t g_dir_lk = PTHREAD_MUTEX_INITIALIZER;

static int split_list(char *s, char **out, int max) {
    int n = 0;
    /* strtok_r, never strtok: we run inside the host program's calls, and
     * io500 is in the middle of its own strtok() loop when it first stats
     * a path under the prefix (u_create_dir_recursive) */
    char *save = NULL;
    for (char *tok = strtok_r(s, ",", &save); tok && n < max; tok = strtok_r(NULL, ",", &save)) out[n++] = tok;
    return n;
}

static int init_locked(void) {
    const char *prefix = getenv("ROCEPOOL_PREFIX"), *mdts = getenv("ROCEPOOL_MDTS"), *osts = getenv("ROCEPOOL_OSTS");
    if (!prefix || !*prefix || !mdts || !osts) return 0;
    cfg.nmdt = split_list(strdup(mdts), cfg.mdt, MAX_PEERS);
    cfg.nost = split_list(strdup(osts), cfg.ost, MAX_PEERS);
    const char *v;
    /* one program = one I/O stream, but a durable write is replied only
     * once logged (~1 ms): the stripe writes of a flush need this many in
     * flight to keep a strided writer (IOR hard) from waiting on latency */
    cfg.io_threads = 16;
    if ((v = getenv("ROCEPOOL_IO_THREADS")) && atoi(v) > 0) cfg.io_threads = atoi(v);
    if ((v = getenv("ROCEPOOL_ATTR_TTL")) && *v) cfg.attr_ttl = atof(v);
    if ((v = getenv("ROCEPOOL_STRIPE_SIZE")) && atoll(v) > 0) cfg.stripe_size = (uint64_t)atoll(v);
    if ((v = getenv("ROCEPOOL_STRIPE_COUNT")) && atoi(v) > 0) cfg.stripe_count = atoi(v);
    int rc = rpfs_init();
    if (rc) { fprintf(stderr, "rocepool_intercept: init failed: %s\n", strerror(-rc)); return 0; }
    if (g_log) fprintf(stderr, "rocepool_intercept[%d]: serving %s (%d MDT, %d OST)\n", (int)getpid(), g_prefix, cfg.nmdt, cfg.nost);
    return 1;
}

/* 1 when paths under the prefix are served (initialising on first use) */
static int ready(void) {
    pthread_once(&g_libc_once, load_libc);
    pid_t pid = getpid();
    if (g_ready == 1 && pid == g_pid) return 1;
    if (g_ready == 0 && pid == g_pid) return 0;
    pthread_mutex_lock(&g_init_lk);
    if (g_ready != 1 || pid != g_pid) {
        if (g_ready == 1 && pid != g_pid) {
            /* a fork: the child inherited the table but not the core's
             * threads or connections -- start them again for this pid */
            for (int i = 0; i < cfg.nmdt; i++) rp_peer_init(&g_mdts[i], cfg.mdt[i]);
            for (int i = 0; i < cfg.nost; i++) rp_peer_init(&g_osts[i], cfg.ost[i]);
        }
        g_ready = (g_ready == -1 || pid != g_pid) ? (g_ready == 1 ? (rpfs_init() == 0) : init_locked()) : g_ready;
        g_pid = pid;
    }
    pthread_mutex_unlock(&g_init_lk);
    return g_ready == 1;
}

/* ---------------------------------------------------------------- paths */
/* Our path for `path` (absolute or relative to cwd / a directory fd), or
 * NULL when it is not under the prefix. `out` gets the normalised path
 * relative to the prefix (no leading slash, "" = the prefix itself). */
static const char *ours(int dirfd, const char *path, char *out, size_t n) {
    if (!path || !g_prefix_len) return NULL;
    char abs[PATH_MAX * 2];
    if (path[0] == '/') {
        snprintf(abs, sizeof(abs), "%s", path);
    } else if (dirfd == AT_FDCWD) {
        char cwd[PATH_MAX];
        if (!getcwd(cwd, sizeof(cwd))) return NULL;
        snprintf(abs, sizeof(abs), "%s/%s", cwd, path);
    } else {
        /* relative to one of our directory descriptors? */
        const char *base = NULL;
        pthread_mutex_lock(&g_dir_lk);
        for (int i = 0; i < g_dir_hi; i++)
            if (g_dirs[i] && g_dirs[i]->fd == dirfd) { base = g_dirs[i]->path; break; }
        if (base) snprintf(abs, sizeof(abs), "%s/%s/%s", g_prefix, base, path);
        pthread_mutex_unlock(&g_dir_lk);
        if (!base) return NULL;
    }
    if (strncmp(abs, g_prefix, g_prefix_len) || (abs[g_prefix_len] && abs[g_prefix_len] != '/')) return NULL;
    if (!ready()) return NULL;   /* under the prefix: bring the client up (first use in this process) */
    /* normalise: drop "", ".", resolve ".." within the prefix */
    const char *p = abs + g_prefix_len;
    size_t o = 0;
    while (*p) {
        while (*p == '/') p++;
        const char *st = p;
        while (*p && *p != '/') p++;
        size_t cl = (size_t)(p - st);
        if (cl == 0 || (cl == 1 && st[0] == '.')) continue;
        if (cl == 2 && st[0] == '.' && st[1] == '.') {
            while (o > 0 && out[o - 1] != '/') o--;
            if (o > 0) o--;
            continue;
        }
        if (o + cl + 2 > n) return NULL;
        if (o) out[o++] = '/';
        memcpy(out + o, st, cl);
        o += cl;
    }
    out[o] = 0;
    return out;
}

/* ---------------------------------------------------------------- fds */
static ofile_t *fd_get(int fd) {
    if (fd < 0 || fd >= FD_TABLE) return NULL;
    /* fast path for the host program's own descriptors: no lock */
    if (!__atomic_load_n(&g_fds[fd], __ATOMIC_ACQUIRE)) return NULL;
    pthread_rwlock_rdlock(&g_fd_lk);
    ofile_t *f = g_fds[fd];
    pthread_rwlock_unlock(&g_fd_lk);
    return f;
}

static int reserve_fd(void) {
    int fd = real_open("/dev/null", O_RDONLY | O_CLOEXEC);
    if (fd >= FD_TABLE) { real_close(fd); errno = EMFILE; return -1; }
    return fd;
}

static int seterr(int rc) {  /* -errno -> -1 + errno */
    if (rc >= 0) return rc;
    errno = rc <= -4096 ? EIO : -rc;
    return -1;
}

static void fill_stat_ino(struct stat *st, ino_t ino, const attr_t *a) {
    memset(st, 0, sizeof(*st));
    st->st_ino = ino;
    st->st_mode = a->is_dir ? (S_IFDIR | 0755) : (S_IFREG | 0644);
    st->st_nlink = a->is_dir ? 2 : 1;
    static uid_t uid = (uid_t)-1;   /* a system call each, per stat: once (find stats every entry it lists) */
    static gid_t gid = (gid_t)-1;
    if (uid == (uid_t)-1) { uid = getuid(); gid = getgid(); }
    st->st_uid = uid;
    st->st_gid = gid;
    st->st_size = a->is_dir ? 4096 : (off_t)a->size;
    st->st_blksize = 4096;
    st->st_blocks = (blkcnt_t)((a->size + 511) / 512);
    st->st_mtim.tv_sec = (time_t)a->mtime;
    st->st_mtim.tv_nsec = (long)((a->mtime - (double)(time_t)a->mtime) * 1e9);
    st->st_atim = st->st_mtim;
    st->st_ctim.tv_sec = (time_t)a->ctime;
    st->st_ctim.tv_nsec = (long)((a->ctime - (double)(time_t)a->ctime) * 1e9);
}
static void fill_stat(struct stat *st, const char *path, const attr_t *a) {
    fill_stat_ino(st, *path ? (ino_t)strhash(path) + 2 : 1, a);
}

/* ---------------------------------------------------------------- open/close */
static int do_open(const char *rel, int flags, mode_t mode) {
    (void)mode;
    attr_t a;
    uint8_t *pre = NULL;
    size_t pre_len = 0;
    int rc = -EAGAIN;
    if ((flags & O_ACCMODE) == O_RDONLY && !(flags & (O_CREAT | O_TRUNC | O_DIRECTORY)) && *rel && g_open_prefetch) {
        /* one MDT request: the attributes (fresh: no close-to-open
         * revalidation needed) and a small file's content. Was a lookup
         * here and an inline read at the first read(): mdtest-hard-read
         * ran at half the MDTs' request rate. */
        rc = fs_open_read(rel, &a, &pre, &pre_len);
        if (rc == 0 && a.is_dir) rc = -EAGAIN;
        if (rc == -EISDIR) rc = -EAGAIN;
        if (rc == 0) goto opened;
        if (rc == -ENOENT) return seterr(-ENOENT);
        free(pre);
        pre = NULL;
    }
    if ((flags & O_CREAT) && *rel && g_create_first) {
        /* One MDT request: a non-exclusive create returns the entry that is
         * already there, an exclusive one EXISTS. Was a lookup first (ENOENT
         * for a new file), then the create: mdtest-easy-write took two
         * requests per file and ran at half the MDTs' rate (2 x i3en, run
         * 40195061844: 123 k creates/s against 248 k stats/s). */
        /* mdtest's open(O_CREAT): the create goes with the first write,
         * one MDT request with it (ROCEPOOL_DEFER_CREATE; never with O_EXCL,
         * which must answer at the open, nor O_TRUNC / O_APPEND -- IOR's
         * ranks all open a shared file O_CREAT|O_TRUNC at once) */
        if (!(flags & (O_EXCL | O_TRUNC | O_APPEND)) && (flags & O_ACCMODE) != O_RDONLY)
            rc = fs_create_deferred(rel, &a);
        else
            rc = fs_create_file_excl(rel, (flags & O_EXCL) != 0, &a);
        if (rc == 0 && a.is_dir && (flags & O_ACCMODE) != O_RDONLY) rc = -EISDIR;
        if (rc) {
            if (g_log) fprintf(stderr, "rocepool_intercept[%d]: create %s flags %#x failed: %d\n", (int)getpid(), rel, flags, rc);
            return seterr(rc);
        }
        goto created;
    }
    /* close-to-open: an open asks the MDT, never this process's attribute
     * cache -- a cached "no such file" or size from before another node
     * created or wrote the file would be served for up to the TTL (IO500
     * rule 2: data written and closed on one client is read on another) */
    ac_del(rel);
    rc = fs_getattr(rel, &a);
    if (rc == -ENOENT) {
        if (!(flags & O_CREAT)) return seterr(-ENOENT);
        rc = fs_create_file_excl(rel, (flags & O_EXCL) != 0, &a);
        if (rc == -EEXIST && !(flags & O_EXCL)) rc = fs_getattr(rel, &a);  /* created meanwhile */
    } else if (rc == 0) {
        if ((flags & (O_CREAT | O_EXCL)) == (O_CREAT | O_EXCL)) return seterr(-EEXIST);
        if (a.is_dir && (flags & O_ACCMODE) != O_RDONLY) return seterr(-EISDIR);
    }
    if (rc) {
        if (g_log) fprintf(stderr, "rocepool_intercept[%d]: open %s flags %#x failed: %d\n", (int)getpid(), rel, flags, rc);
        return seterr(rc);
    }
created:
    if (!a.is_dir && (flags & O_TRUNC) && a.size) {
        invalidate_open_caches(rel);
        rc = fs_truncate(rel, 0);
        if (rc) return seterr(rc);
    }
opened:;
    int fd = reserve_fd();
    if (fd < 0) { free(pre); return -1; }
    ofile_t *f = calloc(1, sizeof(*f));
    f->h = handle_new(rel, a.is_dir);
    if (!a.is_dir) { f->h->sc = sc_new(rel, &a); open_register(f->h); }
    if (pre) { f->h->pre = pre; f->h->pre_len = pre_len; f->h->pre_ok = 1; }
    f->refs = 1;
    f->is_dir = a.is_dir;
    f->flags = flags;
    pthread_mutex_init(&f->lk, NULL);
    pthread_rwlock_wrlock(&g_fd_lk);
    __atomic_store_n(&g_fds[fd], f, __ATOMIC_RELEASE);
    pthread_rwlock_unlock(&g_fd_lk);
    if (g_log) fprintf(stderr, "rocepool_intercept[%d]: open %s -> fd %d\n", (int)getpid(), rel, fd);
    return fd;
}

int open(const char *path, int flags, ...) {
    ENSURE();
    mode_t mode = 0;
    if (flags & (O_CREAT | O_TMPFILE)) { va_list ap; va_start(ap, flags); mode = va_arg(ap, mode_t); va_end(ap); }
    char rel[PATH_MAX];
    if (ours(AT_FDCWD, path, rel, sizeof(rel))) return do_open(rel, flags, mode);
    return real_open(path, flags, mode);
}

int open64(const char *path, int flags, ...) {
    ENSURE();
    mode_t mode = 0;
    if (flags & (O_CREAT | O_TMPFILE)) { va_list ap; va_start(ap, flags); mode = va_arg(ap, mode_t); va_end(ap); }
    char rel[PATH_MAX];
    if (ours(AT_FDCWD, path, rel, sizeof(rel))) return do_open(rel, flags | O_LARGEFILE, mode);
    return real_open64(path, flags, mode);
}

int openat(int dirfd, const char *path, int flags, ...) {
    ENSURE();
    mode_t mode = 0;
    if (flags & (O_CREAT | O_TMPFILE)) { va_list ap; va_start(ap, flags); mode = va_arg(ap, mode_t); va_end(ap); }
    char rel[PATH_MAX];
    if (ours(dirfd, path, rel, sizeof(rel))) return do_open(rel, flags, mode);
    return real_openat(dirfd, path, flags, mode);
}

int openat64(int dirfd, const char *path, int flags, ...) {
    ENSURE();
    mode_t mode = 0;
    if (flags & (O_CREAT | O_TMPFILE)) { va_list ap; va_start(ap, flags); mode = va_arg(ap, mode_t); va_end(ap); }
    char rel[PATH_MAX];
    if (ours(dirfd, path, rel, sizeof(rel))) return do_open(rel, flags | O_LARGEFILE, mode);
    return real_openat64(dirfd, path, flags, mode);
}

int creat(const char *path, mode_t mode) { return open(path, O_WRONLY | O_CREAT | O_TRUNC, mode); }
int creat64(const char *path, mode_t mode) { return open64(path, O_WRONLY | O_CREAT | O_TRUNC, mode); }

static int flush_file(ofile_t *f) {
    if (f->is_dir) return 0;
    pthread_mutex_lock(&f->h->lk);
    int rc = handle_flush(f->h);
    pthread_mutex_unlock(&f->h->lk);
    return rc;
}

int open(const char *path, int flags, ...);
int open64(const char *path, int flags, ...);
int openat(int dirfd, const char *path, int flags, ...);
int openat64(int dirfd, const char *path, int flags, ...);
/* _FORTIFY_SOURCE routes a 2-argument open()/open64()/openat() here */
int __open_2(const char *path, int flags) { return open(path, flags); }
int __open64_2(const char *path, int flags) { return open64(path, flags); }
int __openat_2(int dirfd, const char *path, int flags) { return openat(dirfd, path, flags); }
int __openat64_2(int dirfd, const char *path, int flags) { return openat64(dirfd, path, flags); }

int close(int fd) {
    ENSURE();
    ofile_t *f = fd_get(fd);
    if (!f) return real_close(fd);
    pthread_rwlock_wrlock(&g_fd_lk);
    __atomic_store_n(&g_fds[fd], NULL, __ATOMIC_RELEASE);
    int last = --f->refs == 0;
    pthread_rwlock_unlock(&g_fd_lk);
    int rc = 0;
    if (last) {
        rc = flush_file(f);  /* the error of a failed flush is reported here, like FUSE's FLUSH */
        /* durable at close (IO500 rule 6): stripe writes acknowledged early
         * (ROCEPOOL_OST_ASYNC) wait for their OSTs' commits here */
        if (!rc && !f->is_dir) rc = rpfs_ost_commit(0);
        /* close-to-open for the attributes too: a stat after close asks the
         * MDT, so a shared file another rank extended is seen at its full
         * size (IOR's aggregate-size check after the write phase) */
        if (!f->is_dir) ac_del(f->h->path);
        handle_free(f->h);
        pthread_mutex_destroy(&f->lk);
        free(f);
    }
    real_close(fd);
    if (rc < 0) {  /* a program sees only "close failed": say why, a few times per process */
        static _Atomic int said;
        if (atomic_fetch_add(&said, 1) < 5)
            fprintf(stderr, "rocepool_intercept[%d]: close(%d): flushing the file failed: %s (%d)\n", (int)getpid(), fd,
                    rc <= -4096 ? "client error" : strerror(-rc), rc);
    }
    return seterr(rc);
}

/* ---------------------------------------------------------------- I/O */
static ssize_t do_pwrite(ofile_t *f, const void *buf, size_t n, uint64_t off) {
    if (f->is_dir) return seterr(-EISDIR);
    if ((f->flags & O_ACCMODE) == O_RDONLY) return seterr(-EBADF);
    if (!n) return 0;
    pthread_mutex_lock(&f->h->lk);
    int rc = handle_write(f->h, off, buf, n, NULL);
    pthread_mutex_unlock(&f->h->lk);
    return rc ? seterr(rc) : (ssize_t)n;
}

static ssize_t do_pread(ofile_t *f, void *buf, size_t n, uint64_t off) {
    if (f->is_dir) return seterr(-EISDIR);
    if ((f->flags & O_ACCMODE) == O_WRONLY) return seterr(-EBADF);
    if (!n) return 0;
    pthread_mutex_lock(&f->h->lk);
    ssize_t got = handle_read(f->h, off, buf, n);
    pthread_mutex_unlock(&f->h->lk);
    return got < 0 ? seterr((int)got) : got;
}

static int file_size(ofile_t *f, uint64_t *size) {
    int rc = flush_file(f);
    attr_t a;
    if (!rc) rc = fs_getattr(f->h->path, &a);
    if (!rc) *size = a.size;
    return rc;
}

ssize_t write(int fd, const void *buf, size_t n) {
    ENSURE();
    ofile_t *f = fd_get(fd);
    if (!f) return real_write(fd, buf, n);
    pthread_mutex_lock(&f->lk);
    if (f->flags & O_APPEND) {
        uint64_t size;
        int rc = file_size(f, &size);
        if (rc) { pthread_mutex_unlock(&f->lk); return seterr(rc); }
        f->pos = size;
    }
    ssize_t w = do_pwrite(f, buf, n, f->pos);
    if (w > 0) f->pos += (uint64_t)w;
    pthread_mutex_unlock(&f->lk);
    return w;
}

ssize_t read(int fd, void *buf, size_t n) {
    ENSURE();
    ofile_t *f = fd_get(fd);
    if (!f) return real_read(fd, buf, n);
    pthread_mutex_lock(&f->lk);
    ssize_t r = do_pread(f, buf, n, f->pos);
    if (r > 0) f->pos += (uint64_t)r;
    pthread_mutex_unlock(&f->lk);
    return r;
}

ssize_t pwrite(int fd, const void *buf, size_t n, off_t off) {
    ENSURE();
    ofile_t *f = fd_get(fd);
    return f ? do_pwrite(f, buf, n, (uint64_t)off) : real_pwrite(fd, buf, n, off);
}
ssize_t pwrite64(int fd, const void *buf, size_t n, off64_t off) {
    ENSURE();
    ofile_t *f = fd_get(fd);
    return f ? do_pwrite(f, buf, n, (uint64_t)off) : real_pwrite64(fd, buf, n, off);
}
ssize_t pread(int fd, void *buf, size_t n, off_t off) {
    ENSURE();
    ofile_t *f = fd_get(fd);
    return f ? do_pread(f, buf, n, (uint64_t)off) : real_pread(fd, buf, n, off);
}
ssize_t pread64(int fd, void *buf, size_t n, off64_t off) {
    ENSURE();
    ofile_t *f = fd_get(fd);
    return f ? do_pread(f, buf, n, (uint64_t)off) : real_pread64(fd, buf, n, off);
}

ssize_t writev(int fd, const struct iovec *iov, int cnt) {
    ENSURE();
    if (!fd_get(fd)) return real_writev(fd, iov, cnt);
    ssize_t total = 0;
    for (int i = 0; i < cnt; i++) {
        ssize_t w = write(fd, iov[i].iov_base, iov[i].iov_len);
        if (w < 0) return total ? total : w;
        total += w;
        if ((size_t)w < iov[i].iov_len) break;
    }
    return total;
}

ssize_t readv(int fd, const struct iovec *iov, int cnt) {
    ENSURE();
    if (!fd_get(fd)) return real_readv(fd, iov, cnt);
    ssize_t total = 0;
    for (int i = 0; i < cnt; i++) {
        ssize_t r = read(fd, iov[i].iov_base, iov[i].iov_len);
        if (r < 0) return total ? total : r;
        total += r;
        if ((size_t)r < iov[i].iov_len) break;
    }
    return total;
}

/* _FORTIFY_SOURCE variants: a read into a buffer of known size compiles to
 * these; without them our descriptors would be read as the /dev/null they
 * are backed by */
ssize_t __read_chk(int fd, void *buf, size_t n, size_t buflen) {
    ENSURE();
    if (n > buflen) { fprintf(stderr, "rocepool_intercept: read buffer overflow\n"); abort(); }
    return read(fd, buf, n);
}
ssize_t __pread_chk(int fd, void *buf, size_t n, off_t off, size_t buflen) {
    ENSURE();
    if (n > buflen) { fprintf(stderr, "rocepool_intercept: pread buffer overflow\n"); abort(); }
    return pread(fd, buf, n, off);
}
ssize_t __pread64_chk(int fd, void *buf, size_t n, off64_t off, size_t buflen) {
    ENSURE();
    if (n > buflen) { fprintf(stderr, "rocepool_intercept: pread64 buffer overflow\n"); abort(); }
    return pread64(fd, buf, n, off);
}

static off64_t do_lseek(ofile_t *f, off64_t off, int whence) {
    pthread_mutex_lock(&f->lk);
    int64_t base = 0;
    if (whence == SEEK_CUR) base = (int64_t)f->pos;
    else if (whence == SEEK_END) {
        uint64_t size;
        int rc = file_size(f, &size);
        if (rc) { pthread_mutex_unlock(&f->lk); return seterr(rc); }
        base = (int64_t)size;
    } else if (whence != SEEK_SET) { pthread_mutex_unlock(&f->lk); errno = EINVAL; return -1; }
    int64_t np = base + off;
    if (np < 0) { pthread_mutex_unlock(&f->lk); errno = EINVAL; return -1; }
    f->pos = (uint64_t)np;
    pthread_mutex_unlock(&f->lk);
    return (off64_t)np;
}

off_t lseek(int fd, off_t off, int whence) {
    ENSURE();
    ofile_t *f = fd_get(fd);
    return f ? (off_t)do_lseek(f, off, whence) : real_lseek(fd, off, whence);
}
off64_t lseek64(int fd, off64_t off, int whence) {
    ENSURE();
    ofile_t *f = fd_get(fd);
    return f ? do_lseek(f, off, whence) : real_lseek64(fd, off, whence);
}

/* For the GPU-direct library (rocepool_cufile.c) in the same process: the
 * file a descriptor of ours names (its path relative to the prefix), and
 * its buffered writes pushed out before device I/O reads the file. 0, or
 * -1 when fd is not ours. */
int rp_intercept_fd_path(int fd, char *out, size_t n) {
    if (!ready()) return -1;
    ofile_t *f = fd_get(fd);
    if (!f || f->is_dir || !f->h) return -1;
    snprintf(out, n, "%s", f->h->path);
    return 0;
}
int rp_intercept_fd_flush(int fd) {
    if (!ready()) return -1;
    ofile_t *f = fd_get(fd);
    return f ? flush_file(f) : -1;
}

int fsync(int fd) {
    ENSURE();
    ofile_t *f = fd_get(fd);
    if (!f) return real_fsync(fd);
    int rc = flush_file(f);
    if (!rc) rc = rpfs_commit();  /* the namespace changes too (ROCEPOOL_MDT_ASYNC) */
    return seterr(rc);
}
int fdatasync(int fd) {
    ENSURE();
    ofile_t *f = fd_get(fd);
    if (!f) return real_fdatasync(fd);
    int rc = flush_file(f);
    if (!rc) rc = rpfs_commit();
    return seterr(rc);
}

/* sync(2): what the kernel holds, then (ROCEPOOL_MDT_ASYNC) every MDT's
 * changes so far -- every process's, not only this one's (rpfs_commit_all)
 * -- when this process has the client up already.
 *
 * The `sync` command that mdtest -Y and IOR run at the end of each phase is
 * a fresh process, preloaded, with nothing of its own pending. Bringing the
 * client up in it (ROCEPOOL_SYNC_COMMIT_ALL=1, #58) starts one libfabric
 * endpoint per `sync`: on EFA (i3en, gh-47729897524) dozens of them at once
 * used up the huge pages and died with SIGBUS, and IOR aborted the run. The
 * accepted SC26 run's sync() did not bring it up; that is the default. */
static int mdt_async_env(void) {
    const char *ma = getenv("ROCEPOOL_MDT_ASYNC");
    return ma && !strcmp(ma, "1");
}
static int sync_commit_ready(void) {
    if (!mdt_async_env()) return 0;
    const char *ca = getenv("ROCEPOOL_SYNC_COMMIT_ALL");
    if (ca && !strcmp(ca, "1")) return ready();
    return g_ready == 1 && getpid() == g_pid;   /* up already: never brought up for a sync */
}
void sync(void) {
    ENSURE();
    real_sync();
    if (sync_commit_ready()) rpfs_commit_all();
}
int syncfs(int fd) {
    ENSURE();
    ofile_t *f = fd_get(fd);
    if (!f) {
        int rc = real_syncfs(fd);
        if (!rc && sync_commit_ready()) rpfs_commit_all();
        return rc;
    }
    int rc = flush_file(f);
    if (!rc) rc = rpfs_commit_all();
    return seterr(rc);
}

static int do_ftruncate(ofile_t *f, uint64_t size) {
    if (f->is_dir) return seterr(-EISDIR);
    int rc = flush_file(f);
    if (!rc) { invalidate_open_caches(f->h->path); rc = fs_truncate(f->h->path, size); }
    return seterr(rc);
}
int ftruncate(int fd, off_t len) {
    ENSURE();
    ofile_t *f = fd_get(fd);
    return f ? do_ftruncate(f, (uint64_t)len) : real_ftruncate(fd, len);
}
int ftruncate64(int fd, off64_t len) {
    ENSURE();
    ofile_t *f = fd_get(fd);
    return f ? do_ftruncate(f, (uint64_t)len) : real_ftruncate64(fd, len);
}
int truncate(const char *path, off_t len) {
    ENSURE();
    char rel[PATH_MAX];
    if (!ours(AT_FDCWD, path, rel, sizeof(rel))) return real_truncate(path, len);
    invalidate_open_caches(rel);
    return seterr(fs_truncate(rel, (uint64_t)len));
}
int truncate64(const char *path, off64_t len) {
    ENSURE();
    char rel[PATH_MAX];
    if (!ours(AT_FDCWD, path, rel, sizeof(rel))) return real_truncate64(path, len);
    invalidate_open_caches(rel);
    return seterr(fs_truncate(rel, (uint64_t)len));
}

/* ---------------------------------------------------------------- dup / fcntl */
static int share_fd(int oldfd, int newfd) {  /* newfd now refers to oldfd's file */
    ofile_t *f = fd_get(oldfd);
    pthread_rwlock_wrlock(&g_fd_lk);
    if (newfd >= 0 && newfd < FD_TABLE) {
        ofile_t *prev = g_fds[newfd];
        if (prev && prev != f && --prev->refs == 0) { handle_free(prev->h); free(prev); }
        __atomic_store_n(&g_fds[newfd], f, __ATOMIC_RELEASE);
        f->refs++;
    }
    pthread_rwlock_unlock(&g_fd_lk);
    return newfd;
}

int dup(int fd) {
    ENSURE();
    if (!fd_get(fd)) return real_dup(fd);
    int nfd = real_dup(fd);
    return nfd < 0 ? nfd : share_fd(fd, nfd);
}
int dup2(int fd, int nfd) {
    ENSURE();
    if (!fd_get(fd)) { if (fd_get(nfd)) close(nfd); return real_dup2(fd, nfd); }
    if (fd == nfd) return nfd;
    if (fd_get(nfd)) close(nfd);
    int r = real_dup2(fd, nfd);
    return r < 0 ? r : share_fd(fd, nfd);
}
int dup3(int fd, int nfd, int flags) {
    ENSURE();
    if (!fd_get(fd)) { if (fd_get(nfd)) close(nfd); return real_dup3(fd, nfd, flags); }
    if (fd_get(nfd)) close(nfd);
    int r = real_dup3(fd, nfd, flags);
    return r < 0 ? r : share_fd(fd, nfd);
}

int fcntl(int fd, int cmd, ...) {
    ENSURE();
    va_list ap;
    va_start(ap, cmd);
    void *arg = va_arg(ap, void *);
    va_end(ap);
    ofile_t *f = fd_get(fd);
    if (!f) return real_fcntl(fd, cmd, arg);
    switch (cmd) {
    case F_GETFL: return f->flags;
    case F_SETFL: f->flags = (f->flags & O_ACCMODE) | ((int)(intptr_t)arg & ~O_ACCMODE); return 0;
    case F_GETFD: return real_fcntl(fd, cmd, arg);
    case F_SETFD: return real_fcntl(fd, cmd, arg);
    case F_DUPFD: case F_DUPFD_CLOEXEC: {
        int nfd = real_fcntl(fd, cmd, arg);
        return nfd < 0 ? nfd : share_fd(fd, nfd);
    }
    default: return 0;  /* locks, hints: accepted */
    }
}
int fcntl64(int fd, int cmd, ...) {   /* what _FILE_OFFSET_BITS=64 programs (Python) call */
    va_list ap;
    va_start(ap, cmd);
    void *arg = va_arg(ap, void *);
    va_end(ap);
    return fcntl(fd, cmd, arg);
}

/* ---------------------------------------------------------------- stat */
static int dir_prime_missed(const char *rel);
static int do_stat_path(const char *rel, struct stat *st) {
    attr_t a;
    int neg = 0;
    if (g_dir_hi && !ac_get(rel, &a, &neg) && !neg) dir_prime_missed(rel);
    int rc = fs_stat(rel, &a);
    if (g_log > 1) fprintf(stderr, "rocepool_intercept[%d]: stat %s -> %d\n", (int)getpid(), rel, rc);
    if (rc) return seterr(rc);
    fill_stat(st, rel, &a);
    return 0;
}

static int do_fstat(ofile_t *f, struct stat *st) {
    int rc = flush_file(f);
    attr_t a;
    if (!rc) rc = fs_getattr(f->h->path, &a);
    if (rc) return seterr(rc);
    fill_stat(st, f->h->path, &a);
    return 0;
}

int stat(const char *path, struct stat *st) {
    ENSURE();
    char rel[PATH_MAX];
    return ours(AT_FDCWD, path, rel, sizeof(rel)) ? do_stat_path(rel, st) : real_stat(path, st);
}
int stat64(const char *path, struct stat64 *st) {
    ENSURE();
    char rel[PATH_MAX];
    return ours(AT_FDCWD, path, rel, sizeof(rel)) ? do_stat_path(rel, (struct stat *)st) : real_stat64(path, st);
}
int lstat(const char *path, struct stat *st) {
    ENSURE();
    char rel[PATH_MAX];
    return ours(AT_FDCWD, path, rel, sizeof(rel)) ? do_stat_path(rel, st) : real_lstat(path, st);
}
int lstat64(const char *path, struct stat64 *st) {
    ENSURE();
    char rel[PATH_MAX];
    return ours(AT_FDCWD, path, rel, sizeof(rel)) ? do_stat_path(rel, (struct stat *)st) : real_lstat64(path, st);
}
int fstat(int fd, struct stat *st) {
    ENSURE();
    ofile_t *f = fd_get(fd);
    return f ? do_fstat(f, st) : real_fstat(fd, st);
}
int fstat64(int fd, struct stat64 *st) {
    ENSURE();
    ofile_t *f = fd_get(fd);
    return f ? do_fstat(f, (struct stat *)st) : real_fstat64(fd, st);
}
static int dir_cur_stat(int dirfd, const char *name, struct stat *st);
int fstatat(int dirfd, const char *path, struct stat *st, int flags) {
    ENSURE();
    char rel[PATH_MAX];
    if (dir_cur_stat(dirfd, path, st)) return 0;
    if (ours(dirfd, path, rel, sizeof(rel))) return do_stat_path(rel, st);
    return real_fstatat(dirfd, path, st, flags);
}
int fstatat64(int dirfd, const char *path, struct stat64 *st, int flags) {
    ENSURE();
    char rel[PATH_MAX];
    if (dir_cur_stat(dirfd, path, (struct stat *)st)) return 0;
    if (ours(dirfd, path, rel, sizeof(rel))) return do_stat_path(rel, (struct stat *)st);
    return real_fstatat64(dirfd, path, st, flags);
}
/* older glibc / older binaries call these */
int __xstat(int ver, const char *path, struct stat *st) { (void)ver; return stat(path, st); }
int __xstat64(int ver, const char *path, struct stat64 *st) { (void)ver; return stat64(path, st); }
int __lxstat(int ver, const char *path, struct stat *st) { (void)ver; return lstat(path, st); }
int __lxstat64(int ver, const char *path, struct stat64 *st) { (void)ver; return lstat64(path, st); }
int __fxstat(int ver, int fd, struct stat *st) { (void)ver; return fstat(fd, st); }
int __fxstat64(int ver, int fd, struct stat64 *st) { (void)ver; return fstat64(fd, st); }
int __fxstatat(int ver, int dirfd, const char *path, struct stat *st, int flags) {
    ENSURE();
    (void)ver; return fstatat(dirfd, path, st, flags);
}
int __fxstatat64(int ver, int dirfd, const char *path, struct stat64 *st, int flags) {
    ENSURE();
    (void)ver; return fstatat64(dirfd, path, st, flags);
}

/* ---------------------------------------------------------------- namespace */
int unlink(const char *path) {
    ENSURE();
    char rel[PATH_MAX];
    if (!ours(AT_FDCWD, path, rel, sizeof(rel))) return real_unlink(path);
    if (!*rel) return seterr(-EISDIR);
    invalidate_open_caches(rel);
    return seterr(fs_remove_file(rel));
}
int unlinkat(int dirfd, const char *path, int flags) {
    ENSURE();
    char rel[PATH_MAX];
    if (!ours(dirfd, path, rel, sizeof(rel))) return real_unlinkat(dirfd, path, flags);
    if (!*rel) return seterr((flags & AT_REMOVEDIR) ? -EBUSY : -EISDIR);
    if (flags & AT_REMOVEDIR) return seterr(fs_rmdir(rel));
    invalidate_open_caches(rel);
    return seterr(fs_remove_file(rel));
}
int mkdir(const char *path, mode_t mode) {
    ENSURE();
    (void)mode;
    char rel[PATH_MAX];
    if (!ours(AT_FDCWD, path, rel, sizeof(rel))) return real_mkdir(path, mode);
    if (!*rel) return seterr(-EEXIST);   /* the prefix itself is the pool's root */
    attr_t a;
    int rc = fs_mkdir(rel, &a);
    if (g_log) fprintf(stderr, "rocepool_intercept[%d]: mkdir %s -> %d\n", (int)getpid(), rel, rc);
    return seterr(rc);
}
int mkdirat(int dirfd, const char *path, mode_t mode) {
    ENSURE();
    char rel[PATH_MAX];
    if (!ours(dirfd, path, rel, sizeof(rel))) return real_mkdirat(dirfd, path, mode);
    if (!*rel) return seterr(-EEXIST);
    attr_t a;
    return seterr(fs_mkdir(rel, &a));
}
int rmdir(const char *path) {
    ENSURE();
    char rel[PATH_MAX];
    if (!ours(AT_FDCWD, path, rel, sizeof(rel))) return real_rmdir(path);
    if (!*rel) return seterr(-EBUSY);
    return seterr(fs_rmdir(rel));
}
int access(const char *path, int mode) {
    ENSURE();
    (void)mode;
    char rel[PATH_MAX];
    if (!ours(AT_FDCWD, path, rel, sizeof(rel))) return real_access(path, mode);
    attr_t a;
    return seterr(fs_getattr(rel, &a));
}
int faccessat(int dirfd, const char *path, int mode, int flags) {
    ENSURE();
    char rel[PATH_MAX];
    if (!ours(dirfd, path, rel, sizeof(rel))) return real_faccessat(dirfd, path, mode, flags);
    attr_t a;
    return seterr(fs_getattr(rel, &a));
}
int rename(const char *a, const char *b) {
    ENSURE();
    char ra[PATH_MAX], rb[PATH_MAX];
    int oa = ours(AT_FDCWD, a, ra, sizeof(ra)) != NULL, ob = ours(AT_FDCWD, b, rb, sizeof(rb)) != NULL;
    if (!oa && !ob) return real_rename(a, b);
    errno = EXDEV;  /* not supported on this file system (a client-side copy would not be atomic) */
    return -1;
}
int renameat(int da, const char *a, int db, const char *b) {
    ENSURE();
    char ra[PATH_MAX], rb[PATH_MAX];
    int oa = ours(da, a, ra, sizeof(ra)) != NULL, ob = ours(db, b, rb, sizeof(rb)) != NULL;
    if (!oa && !ob) return real_renameat(da, a, db, b);
    errno = EXDEV;
    return -1;
}
int chmod(const char *path, mode_t mode) {
    ENSURE();
    char rel[PATH_MAX];
    return ours(AT_FDCWD, path, rel, sizeof(rel)) ? 0 : real_chmod(path, mode);
}
int fchmod(int fd, mode_t mode) { ENSURE(); return fd_get(fd) ? 0 : real_fchmod(fd, mode); }
int chown(const char *path, uid_t u, gid_t g) {
    ENSURE();
    char rel[PATH_MAX];
    return ours(AT_FDCWD, path, rel, sizeof(rel)) ? 0 : real_chown(path, u, g);
}
int utimes(const char *path, const struct timeval tv[2]) {
    ENSURE();
    char rel[PATH_MAX];
    return ours(AT_FDCWD, path, rel, sizeof(rel)) ? 0 : real_utimes(path, tv);
}
int futimens(int fd, const struct timespec ts[2]) { ENSURE(); return fd_get(fd) ? 0 : real_futimens(fd, ts); }
int utimensat(int dirfd, const char *path, const struct timespec ts[2], int flags) {
    ENSURE();
    char rel[PATH_MAX];
    return ours(dirfd, path, rel, sizeof(rel)) ? 0 : real_utimensat(dirfd, path, ts, flags);
}

char *realpath(const char *path, char *resolved) {
    ENSURE();
    char rel[PATH_MAX];
    if (!ours(AT_FDCWD, path, rel, sizeof(rel))) return real_realpath(path, resolved);
    attr_t a;
    int rc = fs_getattr(rel, &a);
    if (rc) { seterr(rc); return NULL; }
    char *out = resolved ? resolved : malloc(PATH_MAX);
    if (!out) return NULL;
    if (join_prefix(out, PATH_MAX, rel) < 0) { if (!resolved) free(out); errno = ENAMETOOLONG; return NULL; }
    return out;
}
char *__realpath_chk(const char *path, char *resolved, size_t resolvedlen) {  /* fortified (pfind) */
    if (resolvedlen < PATH_MAX) { fprintf(stderr, "rocepool_intercept: realpath buffer too small\n"); abort(); }
    return realpath(path, resolved);
}

/* ------------------------------------------------------------- stdio
 * libc's own FILE streams read and write through libc-internal entry
 * points that cannot be interposed, so a stream on one of our files is
 * built with fopencookie over our descriptor instead. */
static ssize_t ck_read(void *c, char *buf, size_t n) { return read((int)(intptr_t)c, buf, n); }
static ssize_t ck_write(void *c, const char *buf, size_t n) {
    ssize_t w = write((int)(intptr_t)c, buf, n);
    return w < 0 ? 0 : w;  /* fopencookie: a short write reports the error */
}
static int ck_seek(void *c, off64_t *pos, int whence) {
    off64_t r = lseek64((int)(intptr_t)c, *pos, whence);
    if (r < 0) return -1;
    *pos = r;
    return 0;
}
static int ck_close(void *c) { return close((int)(intptr_t)c); }

static FILE *stream_over(int fd, const char *mode) {
    cookie_io_functions_t io = {ck_read, ck_write, ck_seek, ck_close};
    FILE *fp = fopencookie((void *)(intptr_t)fd, mode, io);
    if (!fp) close(fd);
    return fp;
}

static int mode_flags(const char *mode) {
    int acc = 0, extra = 0;
    switch (mode[0]) {
    case 'r': acc = O_RDONLY; break;
    case 'w': acc = O_WRONLY; extra = O_CREAT | O_TRUNC; break;
    case 'a': acc = O_WRONLY; extra = O_CREAT | O_APPEND; break;
    default: errno = EINVAL; return -1;
    }
    for (const char *m = mode + 1; *m; m++) {
        if (*m == '+') acc = O_RDWR;
        else if (*m == 'x') extra |= O_EXCL;
    }
    return acc | extra;
}

FILE *fopen(const char *path, const char *mode) {
    ENSURE();
    char rel[PATH_MAX];
    if (!ours(AT_FDCWD, path, rel, sizeof(rel))) return real_fopen(path, mode);
    int flags = mode_flags(mode);
    if (flags < 0) return NULL;
    int fd = do_open(rel, flags, 0666);
    return fd < 0 ? NULL : stream_over(fd, mode);
}
FILE *fopen64(const char *path, const char *mode) { return fopen(path, mode); }
FILE *fdopen(int fd, const char *mode) {
    ENSURE();
    return fd_get(fd) ? stream_over(fd, mode) : real_fdopen(fd, mode);
}

int chdir(const char *path) {
    ENSURE();
    char rel[PATH_MAX];
    if (!ours(AT_FDCWD, path, rel, sizeof(rel))) return real_chdir(path);
    errno = ENOTSUP;  /* a cwd inside the prefix would need every relative path routed here; not supported */
    return -1;
}
int fchdir(int fd) { ENSURE(); if (fd_get(fd)) { errno = ENOTSUP; return -1; } return real_fchdir(fd); }

/* the pool's real capacity: the OSTs' tiers and the MDTs' entry tables
 * (fs_statfs); a pool that cannot say (RAM-only OSTs) gets a nominal 1 TiB,
 * half used, as before */
static void fake_statfs(struct statfs *st) {
    memset(st, 0, sizeof(*st));
    st->f_type = 0x52435031;  /* "RCP1" */
    st->f_bsize = 4096;
    st->f_frsize = 4096;
    st->f_namelen = 255;
    uint64_t bt, bu, ft, fu;
    if (fs_statfs(&bt, &bu, &ft, &fu) == 0 && bt) {
        st->f_blocks = bt / 4096;
        st->f_bfree = st->f_bavail = bu < bt ? (bt - bu) / 4096 : 0;
        st->f_files = ft ? ft : (1ull << 30);
        st->f_ffree = ft > fu ? ft - fu : 0;
        if (!ft) st->f_ffree = st->f_files / 2;
        return;
    }
    st->f_blocks = (1ull << 40) / 4096;
    st->f_bfree = st->f_bavail = st->f_blocks / 2;
    st->f_files = 1ull << 30;
    st->f_ffree = st->f_files / 2;
}
int statfs(const char *path, struct statfs *st) {
    ENSURE();
    char rel[PATH_MAX];
    if (!ours(AT_FDCWD, path, rel, sizeof(rel))) return real_statfs(path, st);
    fake_statfs(st);
    return 0;
}
int statvfs(const char *path, struct statvfs *st) {
    ENSURE();
    char rel[PATH_MAX];
    if (!ours(AT_FDCWD, path, rel, sizeof(rel))) return real_statvfs(path, st);
    struct statfs fs;
    fake_statfs(&fs);
    memset(st, 0, sizeof(*st));
    st->f_bsize = fs.f_bsize; st->f_frsize = fs.f_frsize; st->f_blocks = fs.f_blocks;
    st->f_bfree = fs.f_bfree; st->f_bavail = fs.f_bavail; st->f_files = fs.f_files; st->f_ffree = fs.f_ffree;
    st->f_favail = fs.f_ffree; st->f_namemax = 255;
    return 0;
}
/* the large-file names (Python's os.statvfs, programs built with
 * _FILE_OFFSET_BITS=64 call these): the same structures on 64-bit Linux */
int statfs64(const char *path, struct statfs64 *st) {
    ENSURE();
    char rel[PATH_MAX];
    if (!ours(AT_FDCWD, path, rel, sizeof(rel))) return real_statfs64(path, st);
    struct statfs fs;
    fake_statfs(&fs);
    _Static_assert(sizeof(struct statfs) == sizeof(struct statfs64), "statfs64 layout");
    memcpy(st, &fs, sizeof(fs));
    return 0;
}
int statvfs64(const char *path, struct statvfs64 *st) {
    ENSURE();
    char rel[PATH_MAX];
    if (!ours(AT_FDCWD, path, rel, sizeof(rel))) return real_statvfs64(path, st);
    struct statvfs v;
    if (statvfs(path, &v)) return -1;
    _Static_assert(sizeof(struct statvfs) == sizeof(struct statvfs64), "statvfs64 layout");
    memcpy(st, &v, sizeof(v));
    return 0;
}

/* ---------------------------------------------------------------- directories */
static odir_t *dir_of(DIR *d) {
    if (!d) return NULL;
    pthread_mutex_lock(&g_dir_lk);
    odir_t *hit = NULL;
    for (int i = 0; i < g_dir_hi; i++)   /* every readdir: only the used slots */
        if ((DIR *)g_dirs[i] == d) { hit = g_dirs[i]; break; }
    pthread_mutex_unlock(&g_dir_lk);
    return hit;
}

static void dir_drop(odir_t *d) {
    for (size_t i = 0; i < d->n; i++) free(d->ents[i].name);
    free(d->ents);
    d->ents = NULL;
    d->n = d->next = 0;
    for (int k = 0; k < MAX_PEERS; k++) {
        for (size_t i = 0; i < d->page_n[k]; i++) free(d->page[k][i].name);
        free(d->page[k]);
        d->page[k] = NULL;
        d->page_n[k] = 0;
        d->page_at[k] = 0;
    }
    d->paged = 0;
    d->nmdt = 0;
    d->total = d->g = 0;
}

/* prime the attribute cache for the stats that usually follow a readdir */
static int dtype_unknown(void);
static void dir_prime_now(const odir_t *d, const dirent_t *e, size_t n);
/* A page's entries go into the attribute cache so that a stat by path
 * after the readdir needs no request. A reader that is told no types
 * (ROCEPOOL_READDIR_DTYPE=unknown) stats each entry through the stream
 * itself -- fstatat(dirfd, name), answered by dir_cur_stat -- and never
 * looks there: for it the entries are put in only when a stat by path
 * misses (dir_prime_missed), which saves a path format, a hash and a cache
 * insert per entry listed (IO500 find: every entry of the file system). */
static void dir_prime(odir_t *d, const dirent_t *e, size_t n) {
    if (dtype_unknown()) { d->unprimed = 1; return; }
    dir_prime_now(d, e, n);
}

static void dir_prime_now(const odir_t *d, const dirent_t *e, size_t n) {
    for (size_t i = 0; i < n; i++) {
        char child[PATH_MAX];
        int w = *d->path ? snprintf(child, sizeof(child), "%s/%s", d->path, e[i].name)
                         : snprintf(child, sizeof(child), "%s", e[i].name);
        if (w > 0 && (size_t)w < sizeof(child)) ac_put(child, &e[i].a);
    }
}

/* a stat by path found nothing cached: if a stream of its directory holds
 * pages not put in the cache yet, put them in (1 = did) */
static int dir_prime_missed(const char *rel) {
    if (!g_dir_hi) return 0;
    const char *slash = strrchr(rel, '/');
    size_t dl = slash ? (size_t)(slash - rel) : 0;
    int did = 0;
    pthread_mutex_lock(&g_dir_lk);
    for (int i = 0; i < g_dir_hi; i++) {
        odir_t *d = g_dirs[i];
        if (!d || !d->unprimed || strlen(d->path) != dl || memcmp(d->path, rel, dl)) continue;
        if (d->paged) { for (int k = 0; k < d->nmdt; k++) dir_prime_now(d, d->page[k], d->page_n[k]); }
        else dir_prime_now(d, d->ents, d->n);
        d->unprimed = 0;
        did = 1;
    }
    pthread_mutex_unlock(&g_dir_lk);
    return did;
}

static int cmp_dent_name(const void *a, const void *b) {
    return strcmp(((const dirent_t *)a)->name, ((const dirent_t *)b)->name);
}

/* bytes per page of a paged listing: a reader that seeks into the middle
 * fetches about this much it does not read, and each page's entries are
 * put in the attribute cache (100 k entries) just before they are read */
static uint32_t dir_page_bytes(void) {
    static uint32_t v;
    if (!v) {
        const char *s = getenv("ROCEPOOL_READDIR_PAGE");
        long x = s ? atol(s) : 0;
        v = x >= 4096 && x <= (64l << 20) ? (uint32_t)x : 256u << 10;
    }
    return v;
}

/* bytes of each MDT's first page: small, because a reader that will seek
 * (pfind -H 1 splits a directory among many readers) reads none of it */
static uint32_t dir_first_bytes(void) {
    static uint32_t v;
    if (!v) {
        const char *s = getenv("ROCEPOOL_READDIR_FIRST");
        long x = s ? atol(s) : 0;
        v = x >= 4096 && x <= (64l << 20) ? (uint32_t)x : 16u << 10;
    }
    return v;
}

/* fetch the listing: whole when every MDT's first page holds all of its
 * entries, paged otherwise */
static int dir_list(odir_t *d) {
    dirent_t *ents[MAX_PEERS];
    size_t n[MAX_PEERS];
    uint64_t total[MAX_PEERS];
    int more[MAX_PEERS];
    int k = mdt_readdir_first(d->path, dir_first_bytes(), ents, n, total, more);
    if (k == -EOPNOTSUPP) {  /* an MDT without positional listing: the whole listing */
        int rc = mdt_readdir(d->path, &d->ents, &d->n);
        if (rc) return rc;
        dir_prime(d, d->ents, d->n);
        return 0;
    }
    if (k < 0) return k;
    int whole = 1;
    size_t sum = 0;
    for (int i = 0; i < k; i++) { if (more[i] || n[i] < total[i]) whole = 0; sum += n[i]; }
    if (whole) {   /* small: one sorted listing, positions are indices */
        d->ents = xmalloc((sum ? sum : 1) * sizeof(dirent_t));
        size_t w = 0;
        for (int i = 0; i < k; i++) {
            if (n[i]) memcpy(d->ents + w, ents[i], n[i] * sizeof(dirent_t));
            w += n[i];
            free(ents[i]);
        }
        if (k > 1) qsort(d->ents, sum, sizeof(dirent_t), cmp_dent_name);
        d->n = sum;
        dir_prime(d, d->ents, d->n);
        return 0;
    }
    d->paged = 1;
    d->nmdt = k;
    d->total = 0;
    for (int i = 0; i < k; i++) {
        d->base[i] = d->total;
        d->total += total[i];
        d->page[i] = ents[i];
        d->page_n[i] = n[i];
        d->page_at[i] = 0;
    }
    d->base[k] = d->total;
    d->step = (uint64_t)(LONG_MAX - 1) / (d->total + 1);
    if (!d->step) d->step = 1;
    d->g = 0;
    for (int i = 0; i < k; i++) dir_prime(d, d->page[i], d->page_n[i]);
    return 0;
}

DIR *opendir(const char *path) {
    ENSURE();
    char rel[PATH_MAX];
    if (!ours(AT_FDCWD, path, rel, sizeof(rel))) return real_opendir(path);
    attr_t a;
    int rc = fs_getattr(rel, &a);
    if (!rc && !a.is_dir) rc = -ENOTDIR;
    if (rc) { seterr(rc); return NULL; }
    odir_t *d = calloc(1, sizeof(*d));
    d->fd = reserve_fd();
    if (d->fd < 0) { free(d); return NULL; }
    d->path = strdup(rel);
    rc = dir_list(d);
    if (rc) { real_close(d->fd); free(d->path); free(d); seterr(rc); return NULL; }
    pthread_mutex_lock(&g_dir_lk);
    int slot = -1;
    for (int i = 0; i < DIR_TABLE; i++) if (!g_dirs[i]) { g_dirs[i] = d; slot = i; break; }
    if (slot >= g_dir_hi) g_dir_hi = slot + 1;
    pthread_mutex_unlock(&g_dir_lk);
    if (slot < 0) { real_close(d->fd); dir_drop(d); free(d->path); free(d); errno = EMFILE; return NULL; }
    return (DIR *)d;
}

DIR *fdopendir(int fd) {
    ENSURE();
    ofile_t *f = fd_get(fd);
    if (!f) return real_fdopendir(fd);
    char full[PATH_MAX];
    if (join_prefix(full, sizeof(full), f->h->path) < 0) { errno = ENAMETOOLONG; return NULL; }
    DIR *d = opendir(full);
    if (d) close(fd);
    return d;
}

/* ROCEPOOL_READDIR_DTYPE=unknown: entries are returned with d_type
 * DT_UNKNOWN, which POSIX allows and which makes a reader stat each entry
 * as it reads it -- answered from the attributes its listing carried
 * (dir_cur_stat), no request sent; once this process has changed anything
 * since, the stat goes the usual way.
 *
 * Why: IO500's pfind queues a stat for every regular file whose name
 * matches and hands half of that queue to a rank that asks for work; it
 * splits the directory it is reading only when the queue is empty, which
 * while reading it almost never is. On 2 x hpc6id.32xlarge (gh-50481251970,
 * 64 ranks) the ranks waited for work 67% of find's time, 1.5 M queued
 * stats went to the MDTs from ranks that had not read the listing, and
 * find's time followed the size of mdtest-hard's one directory (0.85 M
 * entries/s). With unknown types pfind checks each entry at once, queues
 * nothing, and every request for work halves a directory. */
static int dtype_unknown(void) {
    static int v = -1;
    if (v < 0) {
        const char *s = getenv("ROCEPOOL_READDIR_DTYPE");
        v = s && !strcmp(s, "unknown");
    }
    return v;
}

/* fstatat(dirfd of one of our streams, the name readdir just returned):
 * the attributes that entry came with -- what the attribute cache held for
 * it when it was returned (dir_prime), and still the answer while nothing
 * has changed that cache since (ac_gen: this process removing, writing or
 * re-reading any file moves it, and the stat then goes the usual way). The
 * cache itself is emptied whenever it reaches its size, which lost the
 * entries of the page being read -- about 2% of a large directory's stats
 * went to the MDTs. 1 = st filled. */
static int dir_cur_stat(int dirfd, const char *name, struct stat *st) {
    if (dirfd < 0 || !name || !g_dir_hi) return 0;
    int hit = 0;
    ino_t ino = 0;
    attr_t a;
    pthread_mutex_lock(&g_dir_lk);
    for (int i = 0; i < g_dir_hi; i++) {
        odir_t *d = g_dirs[i];
        if (!d || d->fd != dirfd) continue;
        if (d->cur_ok && d->cur_gen == ac_gen() && !strcmp(name, d->cur.d_name)) {
            a = d->cur_a; ino = d->cur.d_ino; hit = 1;
        }
        break;
    }
    pthread_mutex_unlock(&g_dir_lk);
    if (hit) fill_stat_ino(st, ino, &a);
    return hit;
}

static void fill_dirent(odir_t *d, const dirent_t *e, long off) {
    if (!d->path_h_ok) {   /* strhash("path/name") = this, continued over the name */
        uint32_t h = 2166136261u;
        for (const char *c = d->path; *c; c++) h = (h ^ (uint8_t)*c) * 16777619u;
        if (*d->path) h = (h ^ (uint8_t)'/') * 16777619u;
        d->path_h = h;
        d->path_h_ok = 1;
    }
    uint32_t h = d->path_h;
    size_t nl = 0;
    for (const char *c = e->name; *c; c++, nl++) h = (h ^ (uint8_t)*c) * 16777619u;
    ino_t ino = (ino_t)h + 2;
    if (nl >= sizeof(d->cur64.d_name)) nl = sizeof(d->cur64.d_name) - 1;
    d->cur64.d_ino = ino;
    d->cur64.d_off = (off64_t)off;
    d->cur64.d_type = dtype_unknown() ? DT_UNKNOWN : e->a.is_dir ? DT_DIR : DT_REG;
    d->cur_a = e->a;
    d->cur_gen = ac_gen();
    d->cur_ok = 1;
    memcpy(d->cur64.d_name, e->name, nl);
    d->cur64.d_name[nl] = 0;
    d->cur64.d_reclen = (unsigned short)sizeof(d->cur64);
    d->cur.d_ino = ino;
    d->cur.d_off = (off_t)off;
    d->cur.d_type = d->cur64.d_type;
    memcpy(d->cur.d_name, e->name, nl);
    d->cur.d_name[nl] = 0;
    d->cur.d_reclen = (unsigned short)sizeof(d->cur);
}

/* position of the next entry; LONG_MAX once none is left, so it is at or
 * past any position a seek asked for (pfind checks telldir >= its seek) */
static long dir_tell(const odir_t *d) {
    if (d->paged) return d->g >= d->total ? LONG_MAX : (long)(d->g * d->step);
    return d->next >= d->n ? LONG_MAX : (long)d->next;
}

static void dir_seek(odir_t *d, long pos) {
    uint64_t p = pos < 0 ? 0 : (uint64_t)pos;
    if (d->paged) {
        uint64_t g = p / d->step + (p % d->step != 0);  /* the first entry at or after pos */
        d->g = g > d->total ? d->total : g;
    } else {
        d->next = p > d->n ? d->n : (size_t)p;
    }
}

/* the next entry, or NULL at the end (errno set on a failed fetch) */
static const dirent_t *dir_next(odir_t *d, long *off) {
    if (!d->paged) {
        if (d->next >= d->n) return NULL;
        size_t i = d->next++;
        *off = d->next >= d->n ? LONG_MAX : (long)d->next;
        return &d->ents[i];
    }
    while (d->g < d->total) {
        int k = 0;
        while (k + 1 < d->nmdt && d->base[k + 1] <= d->g) k++;
        uint64_t j = d->g - d->base[k];
        if (j < d->page_at[k] || j >= d->page_at[k] + d->page_n[k]) {
            dirent_t *v = NULL;
            size_t n = 0;
            uint64_t tot = 0;
            int more = 0;
            int rc = mdt_readdir_at(d->path, k, j, dir_page_bytes(), &v, &n, &tot, &more);
            if (rc) { seterr(rc); return NULL; }
            pthread_mutex_lock(&g_dir_lk);   /* dir_prime_missed may be reading the page from another thread */
            for (size_t i = 0; i < d->page_n[k]; i++) free(d->page[k][i].name);
            free(d->page[k]);
            d->page[k] = v;
            d->page_n[k] = n;
            d->page_at[k] = j;
            pthread_mutex_unlock(&g_dir_lk);
            if (!n) { d->g = d->base[k + 1]; continue; }  /* that MDT has fewer entries now */
            dir_prime(d, v, n);
        }
        const dirent_t *e = &d->page[k][j - d->page_at[k]];
        d->g++;
        *off = d->g >= d->total ? LONG_MAX : (long)(d->g * d->step);
        return e;
    }
    return NULL;
}

struct dirent *readdir(DIR *dp) {
    ENSURE();
    odir_t *d = dir_of(dp);
    if (!d) return real_readdir(dp);
    long off;
    const dirent_t *e = dir_next(d, &off);
    if (!e) return NULL;
    fill_dirent(d, e, off);
    return &d->cur;
}
struct dirent64 *readdir64(DIR *dp) {
    ENSURE();
    odir_t *d = dir_of(dp);
    if (!d) return real_readdir64(dp);
    long off;
    const dirent_t *e = dir_next(d, &off);
    if (!e) return NULL;
    fill_dirent(d, e, off);
    return &d->cur64;
}
long telldir(DIR *dp) {
    ENSURE();
    odir_t *d = dir_of(dp);
    if (!d) return real_telldir(dp);
    return dir_tell(d);
}
void seekdir(DIR *dp, long pos) {
    ENSURE();
    odir_t *d = dir_of(dp);
    if (!d) { real_seekdir(dp, pos); return; }
    dir_seek(d, pos);
}
void rewinddir(DIR *dp) {
    ENSURE();
    odir_t *d = dir_of(dp);
    if (!d) { real_rewinddir(dp); return; }
    dir_drop(d);
    dir_list(d);   /* POSIX: the stream reflects the directory as of the rewind */
}
int dirfd(DIR *dp) {
    ENSURE();
    odir_t *d = dir_of(dp);
    return d ? d->fd : real_dirfd(dp);
}
int closedir(DIR *dp) {
    ENSURE();
    odir_t *d = dir_of(dp);
    if (!d) return real_closedir(dp);
    pthread_mutex_lock(&g_dir_lk);
    for (int i = 0; i < g_dir_hi; i++) if (g_dirs[i] == d) { g_dirs[i] = NULL; break; }
    while (g_dir_hi > 0 && !g_dirs[g_dir_hi - 1]) g_dir_hi--;
    pthread_mutex_unlock(&g_dir_lk);
    real_close(d->fd);
    dir_drop(d);
    free(d->path);
    free(d);
    return 0;
}
