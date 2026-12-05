"""Python binding for the global address client library
(roce/native/rocepool_ga.h): the memory of all the OSTs as one address
space, read and written by address straight into and out of GPU memory.

    from roce.ga import GlobalMemory
    ga = GlobalMemory(["10.0.0.1:19951", "10.0.0.2:19952"])   # the OST list, the same everywhere
    base = ga.alloc(1 << 30, name="kv-pool-0")      # a 1 GiB region: its first byte's address
    buf = ga.register_device(tensor.data_ptr(), tensor.numel() * tensor.element_size())
    buf.write(base + 4096, offset=0, length=65536)  # GPU -> the region (the OST pulls it)
    buf.read(base + 4096, offset=0, length=65536)   # the region -> GPU: one RDMA READ, no OST CPU
    buf.mread([a0, a1, a2], offsets=[...], lengths=[...])   # every OST in parallel
    ga.lookup("kv-pool-0")                          # another process: (address, size)
    ga.free(base)

Signalling (a counter: an 8-byte word in a region, starting at 0):

    buf.write_notify(base + 4096, offset=0, length=n, counter=flag)   # bytes in, then flag += 1
    ga.wait(flag, 1, timeout=5.0)                   # reader: polls it one-sided until >= 1
    ga.add(flag, 1); ga.load(flag)

Asynchronous (issue now, wait later; compute in between):

    req = buf.read_async(addr, offset=0, length=n)
    ...                                             # compute while the bytes move
    req.wait()                                      # raises on failure; statuses per transfer
    buf.mwrite_async(addrs, offsets=..., lengths=..., notify=flag).wait()   # one +1 for the batch

An address is an int: OST << 56 | region << 40 | offset. Regions are not
durable (they live while their OST process runs). Library: the KV client
library (roce.kv), which carries rocepool_ga.c.

An entry of the list can be an exiom memory server pair instead of an OST,
"exiom://tenant@host:port|host:port" (its paths, primary first): values by
key, durable and versioned, read and written by one RDMA operation with no
server CPU, offsets and lengths multiples of 4 bytes:

    ga = GlobalMemory(["exiom://team-a@10.0.1.1:7000|10.0.2.1:7000"])
    a = ga.stage("kv/blk-17", 65536, ost=0)          # a new value, not visible yet
    buf.write(a, offset=0, length=65536)
    ga.commit(a)                                     # now the value of the key
    b, size = ga.lookup("kv/blk-17", ost=0)          # elsewhere: valid for the lease, checked after it
    ga.path(0)                                       # (endpoint in use, path moves)
"""
from __future__ import annotations

import ctypes
import errno
import os

OFFSET_BITS = 40


def make_address(ost: int, region: int, offset: int = 0) -> int:
    return (ost << 56) | ((region & 0xFFFF) << OFFSET_BITS) | (offset & ((1 << OFFSET_BITS) - 1))


def split_address(addr: int) -> tuple[int, int, int]:
    return addr >> 56, (addr >> OFFSET_BITS) & 0xFFFF, addr & ((1 << OFFSET_BITS) - 1)


_lib = None


def _load():
    global _lib
    if _lib is not None:
        return _lib
    from roce import kv
    lib = kv._load()
    P, S, U64, C, I = ctypes.c_void_p, ctypes.c_size_t, ctypes.c_uint64, ctypes.c_char_p, ctypes.c_int
    PU64, PS, PI = ctypes.POINTER(ctypes.c_uint64), ctypes.POINTER(ctypes.c_size_t), ctypes.POINTER(ctypes.c_int)
    lib.rpga_open.restype, lib.rpga_open.argtypes = P, [C]
    lib.rpga_close.restype, lib.rpga_close.argtypes = None, [P]
    lib.rpga_osts.restype, lib.rpga_osts.argtypes = I, [P]
    lib.rpga_alloc.restype, lib.rpga_alloc.argtypes = I, [P, I, C, U64, I, PU64]
    lib.rpga_lookup.restype, lib.rpga_lookup.argtypes = I, [P, I, C, PU64, PU64]
    lib.rpga_free.restype, lib.rpga_free.argtypes = I, [P, U64]
    lib.rpga_region_size.restype, lib.rpga_region_size.argtypes = I, [P, U64, PU64]
    lib.rpga_register_dev.restype, lib.rpga_register_dev.argtypes = P, [P, P, S]
    lib.rpga_register_host.restype, lib.rpga_register_host.argtypes = P, [P, P, S]
    lib.rpga_deregister.restype, lib.rpga_deregister.argtypes = None, [P]
    lib.rpga_mem_direct.restype, lib.rpga_mem_direct.argtypes = I, [P]
    lib.rpga_read.restype, lib.rpga_read.argtypes = I, [P, U64, P, S, S]
    lib.rpga_write.restype, lib.rpga_write.argtypes = I, [P, U64, P, S, S]
    lib.rpga_mread.restype, lib.rpga_mread.argtypes = I, [P, S, PU64, P, PS, PS, PI]
    lib.rpga_mwrite.restype, lib.rpga_mwrite.argtypes = I, [P, S, PU64, P, PS, PS, PI]
    lib.rpga_stats.restype, lib.rpga_stats.argtypes = None, [P, PU64, PU64, PU64, PU64, PU64]
    lib.rpga_add.restype, lib.rpga_add.argtypes = I, [P, U64, U64, PU64]
    lib.rpga_load.restype, lib.rpga_load.argtypes = I, [P, U64, PU64]
    lib.rpga_wait.restype, lib.rpga_wait.argtypes = I, [P, U64, U64, I, PU64]
    lib.rpga_write_notify.restype, lib.rpga_write_notify.argtypes = I, [P, U64, P, S, S, U64, U64]
    for name in ("rpga_iread", "rpga_iwrite"):
        getattr(lib, name).restype, getattr(lib, name).argtypes = P, [P, U64, P, S, S]
    lib.rpga_iwrite_notify.restype, lib.rpga_iwrite_notify.argtypes = P, [P, U64, P, S, S, U64, U64]
    for name in ("rpga_imread", "rpga_imwrite"):
        getattr(lib, name).restype, getattr(lib, name).argtypes = P, [P, S, PU64, P, PS, PS]
    lib.rpga_imwrite_notify.restype, lib.rpga_imwrite_notify.argtypes = P, [P, S, PU64, P, PS, PS, U64, U64]
    lib.rpga_test.restype, lib.rpga_test.argtypes = I, [P]
    lib.rpga_req_wait.restype, lib.rpga_req_wait.argtypes = I, [P, PI]
    lib.rpga_stage.restype, lib.rpga_stage.argtypes = I, [P, I, C, U64, PU64]
    lib.rpga_commit.restype, lib.rpga_commit.argtypes = I, [P, U64]
    lib.rpga_path.restype, lib.rpga_path.argtypes = I, [P, I, PI, PU64]
    _lib = lib
    return lib


def _err(rc: int, what: str) -> OSError:
    e = -rc
    if e == errno.ENOENT:
        return FileNotFoundError(e, f"{what}: no such region")
    if e == errno.EEXIST:
        return FileExistsError(e, f"{what}: the region exists")
    return OSError(e, f"{what}: {os.strerror(e)}")


def _check(rc: int, what: str) -> None:
    if rc:
        raise _err(rc, what)


class GlobalMemory:
    def __init__(self, osts: list[str]):
        self._lib = _load()
        self._h = self._lib.rpga_open(",".join(osts).encode())
        if not self._h:
            raise ValueError("no OSTs")

    def close(self) -> None:
        if self._h:
            self._lib.rpga_close(self._h)
            self._h = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    @property
    def osts(self) -> int:
        return self._lib.rpga_osts(self._h)

    def alloc(self, size: int, *, name: str | None = None, ost: int = -1, exclusive: bool = False) -> int:
        a = ctypes.c_uint64()
        _check(self._lib.rpga_alloc(self._h, ost, name.encode() if name else None, size, int(exclusive),
                                    ctypes.byref(a)), f"alloc {name or ''}")
        return a.value

    def lookup(self, name: str, *, ost: int = -1) -> tuple[int, int]:
        a, s = ctypes.c_uint64(), ctypes.c_uint64()
        _check(self._lib.rpga_lookup(self._h, ost, name.encode(), ctypes.byref(a), ctypes.byref(s)), f"lookup {name}")
        return a.value, s.value

    def free(self, addr: int) -> None:
        _check(self._lib.rpga_free(self._h, addr), "free")

    def stage(self, name: str, size: int, *, ost: int = -1) -> int:
        """exiom: a new value of `name`, not visible until commit"""
        a = ctypes.c_uint64()
        _check(self._lib.rpga_stage(self._h, ost, name.encode(), size, ctypes.byref(a)), f"stage {name}")
        return a.value

    def commit(self, addr: int) -> None:
        _check(self._lib.rpga_commit(self._h, addr), "commit")

    def path(self, ost: int) -> tuple[int, int]:
        """exiom: (endpoint in use or -1, moves to another path so far)"""
        e, n = ctypes.c_int(), ctypes.c_uint64()
        _check(self._lib.rpga_path(self._h, ost, ctypes.byref(e), ctypes.byref(n)), "path")
        return e.value, n.value

    def size(self, addr: int) -> int:
        s = ctypes.c_uint64()
        _check(self._lib.rpga_region_size(self._h, addr, ctypes.byref(s)), "size")
        return s.value

    def register_device(self, ptr: int, nbytes: int) -> "Buffer":
        m = self._lib.rpga_register_dev(self._h, ptr, nbytes)
        if not m:
            raise ValueError("not device memory of the runtime (CUDA, or ROCEPOOL_DEV_EMU=1)")
        return Buffer(self, m, ptr, nbytes)

    def register_host(self, ptr: int, nbytes: int) -> "Buffer":
        m = self._lib.rpga_register_host(self._h, ptr, nbytes)
        if not m:
            raise ValueError("cannot register")
        return Buffer(self, m, ptr, nbytes)

    # counters --------------------------------------------------------------
    def add(self, counter: int, delta: int = 1) -> int:
        """atomically counter += delta (one round trip to its OST); the new value"""
        v = ctypes.c_uint64()
        _check(self._lib.rpga_add(self._h, counter, delta, ctypes.byref(v)), "add")
        return v.value

    def load(self, counter: int) -> int:
        """the counter's value, one-sided"""
        v = ctypes.c_uint64()
        _check(self._lib.rpga_load(self._h, counter, ctypes.byref(v)), "load")
        return v.value

    def wait(self, counter: int, at_least: int, timeout: float | None = None) -> int:
        """polls the counter (one-sided) until it is >= at_least; its value.
        TimeoutError after `timeout` seconds (None: for ever)"""
        v = ctypes.c_uint64()
        rc = self._lib.rpga_wait(self._h, counter, at_least, -1 if timeout is None else int(timeout * 1000),
                                 ctypes.byref(v))
        if rc == -errno.ETIMEDOUT:
            raise TimeoutError(errno.ETIMEDOUT, f"counter at {v.value}, waited for {at_least}")
        _check(rc, "wait")
        return v.value

    def stats(self) -> dict:
        v = [ctypes.c_uint64() for _ in range(5)]
        self._lib.rpga_stats(self._h, *[ctypes.byref(x) for x in v])
        return dict(zip(("read_direct", "read_rpc", "write_direct", "write_bounced", "rpcs"), (x.value for x in v)))


class Buffer:
    """GPU or host memory registered with the NIC once"""

    def __init__(self, ga: GlobalMemory, m: int, ptr: int, nbytes: int):
        self._ga, self._m, self.ptr, self.nbytes = ga, m, ptr, nbytes

    @property
    def direct(self) -> bool:
        return bool(self._ga._lib.rpga_mem_direct(self._m))

    def close(self) -> None:
        if self._m:
            self._ga._lib.rpga_deregister(self._m)
            self._m = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def read(self, addr: int, *, offset: int, length: int) -> None:
        _check(self._ga._lib.rpga_read(self._ga._h, addr, self._m, offset, length), "read")

    def write(self, addr: int, *, offset: int, length: int) -> None:
        _check(self._ga._lib.rpga_write(self._ga._h, addr, self._m, offset, length), "write")

    def _many(self, fn, addrs, offsets, lengths) -> list[int]:
        n = len(addrs)
        A = (ctypes.c_uint64 * n)(*addrs)
        O = (ctypes.c_size_t * n)(*offsets)
        L = (ctypes.c_size_t * n)(*lengths)
        st = (ctypes.c_int * n)()
        fn(self._ga._h, n, A, self._m, O, L, st)
        return list(st)

    def mread(self, addrs: list[int], *, offsets: list[int], lengths: list[int]) -> list[int]:
        """status per transfer (0 or -errno)"""
        return self._many(self._ga._lib.rpga_mread, addrs, offsets, lengths)

    def mwrite(self, addrs: list[int], *, offsets: list[int], lengths: list[int]) -> list[int]:
        return self._many(self._ga._lib.rpga_mwrite, addrs, offsets, lengths)

    def write_notify(self, addr: int, *, offset: int, length: int, counter: int, add: int = 1) -> None:
        """write, then counter += add once the bytes are in the region"""
        _check(self._ga._lib.rpga_write_notify(self._ga._h, addr, self._m, offset, length, counter, add),
               "write_notify")

    # asynchronous: a Request at once, wait() for it later ---------------------
    def read_async(self, addr: int, *, offset: int, length: int) -> "Request":
        return Request(self._ga, self._ga._lib.rpga_iread(self._ga._h, addr, self._m, offset, length), 1, self)

    def write_async(self, addr: int, *, offset: int, length: int, notify: int | None = None,
                    add: int = 1) -> "Request":
        lib = self._ga._lib
        h = (lib.rpga_iwrite(self._ga._h, addr, self._m, offset, length) if notify is None else
             lib.rpga_iwrite_notify(self._ga._h, addr, self._m, offset, length, notify, add))
        return Request(self._ga, h, 1, self)

    def _arrays(self, addrs, offsets, lengths):
        n = len(addrs)
        return n, (ctypes.c_uint64 * n)(*addrs), (ctypes.c_size_t * n)(*offsets), (ctypes.c_size_t * n)(*lengths)

    def mread_async(self, addrs: list[int], *, offsets: list[int], lengths: list[int]) -> "Request":
        n, A, O, L = self._arrays(addrs, offsets, lengths)
        return Request(self._ga, self._ga._lib.rpga_imread(self._ga._h, n, A, self._m, O, L), n, self)

    def mwrite_async(self, addrs: list[int], *, offsets: list[int], lengths: list[int], notify: int | None = None,
                     add: int = 1) -> "Request":
        n, A, O, L = self._arrays(addrs, offsets, lengths)
        lib = self._ga._lib
        h = (lib.rpga_imwrite(self._ga._h, n, A, self._m, O, L) if notify is None else
             lib.rpga_imwrite_notify(self._ga._h, n, A, self._m, O, L, notify, add))
        return Request(self._ga, h, n, self)


class Request:
    """transfers in flight (rpga_req_t): done() polls, wait() blocks once and
    returns the status per transfer (raise_on_error: OSError on the first
    failure, or the notification's). The buffer stays registered meanwhile."""

    def __init__(self, ga: GlobalMemory, h: int | None, n: int, buf: Buffer):
        if not h:
            raise MemoryError("cannot issue the transfer")
        self._ga, self._h, self.n, self._buf = ga, h, n, buf
        self._result = None

    def done(self) -> bool:
        return self._h is None or bool(self._ga._lib.rpga_test(self._h))

    def wait(self, raise_on_error: bool = True) -> list[int]:
        if self._h is not None:
            st = (ctypes.c_int * max(1, self.n))()
            rc = self._ga._lib.rpga_req_wait(self._h, st)
            self._h, self._result = None, (rc, list(st)[:self.n])
        rc, st = self._result
        if rc and raise_on_error:
            raise _err(rc, "async transfer")
        return st

    def __del__(self):
        if getattr(self, "_h", None):   # never waited for: wait now (frees it; the buffer outlives it)
            try:
                self.wait(raise_on_error=False)
            except Exception:  # noqa: BLE001
                pass
