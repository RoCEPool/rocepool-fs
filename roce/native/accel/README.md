# RoCEPool-FS asynchronous I/O acceleration subsystem

An experimental, self-contained subsystem in `roce/native/accel`: one asynchronous engine (a submit/complete queue and a persistent thread pool) in front of three read paths into device memory -- the existing cuFile file path, local DRAM, and a remote OST DRAM region by global address. Each path has its own parameter scan and its own saved profile.

Linux x86-64, C++17, Python 3.9+, make; no third-party Python packages. Nothing outside this directory is changed. The DRAM paths are described in [DRAM.md](DRAM.md); this file covers the engine, the file path and the parameter scan.

**Status.** Software emulation only. No production parameters have been fixed and there is no result from real hardware (no CUDA, physical RoCE or EFA run yet).

## What it builds on

- **RoCEPool-FS** (`../rocepool_cufile.c`): `cuFileReadAsync`/`cuFileWriteAsync` call `stream_wait` and then run `do_io` synchronously; `cuFileBatchIOSubmit` creates up to 8 detached threads per batch; `rocepool_lmc.c` has a persistent pool for KV only. The interface here takes file ranges and device addresses and reuses the existing cuFile data path, without turning file requests into KV tasks.
- **[MiniMax MFlashKV 839b452](https://github.com/MiniMax-AI/MFlashKV/blob/839b4521682330b5d88a4cdbbef593831fce250f/src/cuda/batch_kernels.cu)** separates the first wave of submissions from the refill issued at `finish` on the device side, and `local.cuh` coordinates the queue owner with the copy threads. Three ideas are borrowed: two-phase submission, refilling a window, and completing in batches. Here host worker threads call the native I/O concurrently. No GPU-initiated NVMe commands, no kernel polling and no MiniMax code are included. A direct read of RoCEPool OST memory also says nothing about hitting SSD media.

## Use

```cpp
#include "adapter.hpp"
// lib: the dlopen handle of librocepool_cufile.so; cuda: that of libcuda.so.1.
// The caller has the target GPU's primary context, has registered fh and dev,
// and has waited for the producing stream.
rpacc::Engine q(4, 64, rpacc::Adapter(lib, ctx, cuda));
rpacc::Request r{42, rpacc::Op::read, fh, dev, capacity, 4096, 0, 0};
int rc = q.submit(&r, 1);
if (!rc) {
    rpacc::Event e;
    while (!q.finish(&e, 1, std::chrono::seconds(1))) {
        // A timeout releases nothing. The application may log a warning.
    }
    if (e.error) throw std::runtime_error("read failed");
    // Work that uses dev may now be submitted to the consuming stream.
}
```

Rules of the interface:

- A `Request` is copied at submission. The caller assigns `id`, unique among requests not yet finished.
- `submit` accepts all of a batch or none and returns a positive errno. On `EAGAIN`, collect completions first.
- `finish` may be called by several consumers; results come in completion order. A short transfer keeps its actual length and sets `EIO`.
- The caller keeps the file, registration, context and buffer valid until completion. Reads and writes that depend on each other wait for the earlier one.
- There is no implicit CUDA stream ordering, no cancellation and no write retry.
- `close` is called by the single owner of the lifecycle; it waits for the back end to return, and `finish` stays usable after it. Stop all calls before destruction. A back end that blocks for ever blocks `close`; the scanner isolates that with a per-process timeout.
- The default cuFile ABI and the behaviour of the existing client are unchanged.

## Reproduce

```bash
cd roce/native/accel
make check
data=$(mktemp)
head -c 33554432 /dev/urandom > "$data"
python3 scan.py "$data"
rm -f "$data"
```

`make check` is also run by the repository's tests (`tests/test_accel.py`). It needs no RDMA device, library or headers: the emulated GA library is built against the repository's own verbs declarations (`../test_stubs`).

`emu.so` compiles the cuFile and devmem sources on their own, skips loading the vendor libraries, and makes the network entry points abort. It is for local emulation only.

A real single-GPU test needs a configured RoCEPool mount, `ROCEPOOL_PREFIX`, `ROCEPOOL_MDTS`, `ROCEPOOL_OSTS`, a CUDA environment, and a test file prepared beforehand that is read-only, not sparse and has varied content. Only visible device 0 is used. Run the example in this directory with your own file name and hardware label:

```bash
make all
python3 scan.py /mnt/rocepool/test.bin --lib ../librocepool_cufile.so \
  --hardware GPU_UUID-NIC-OST-layout-workload --mib 512 --passes 5 \
  --rounds 5 --soak 1000 --timeout 7200
```

What a measurement covers:

- Each run reads the first `--mib` of the file on its own. The reference data is read first, so this is the hot path.
- Every pass first writes the complement of the data, and compares byte by byte after the timed part.
- `--cold` (file path): the file's pages are dropped from the page cache before every timed pass, so the pass reads the storage device instead of memory. `disk_bytes` in each sample is what the kernel says the process fetched from storage inside the timed parts.
- A file on rocepool: one untimed read of every request comes first, because the library's client connects and starts its I/O threads on first use and keeps a pool of connections that grows with the number of concurrent callers. Those are reported (`client_fds`, `fd_growth`, `thread_growth`), not treated as a leak. `tools/bench_gds.py --accel` runs the scan over its benchmark file on rocepool, NIC straight into GPU memory and through host memory.
- Timing covers submission, waiting and collecting events. It excludes registration, starting the persistent pool, writing the complement and the comparison.
- Reserve about twice the data size in host memory and at least once the data size in device memory (rounded up to buffer pieces).
- CUDA can be measured only with the real library. `direct`/`bounce`/`posix` are increments of the library's own counters; a vendor's forwarding path may not be counted, so they do not show SSD or RDMA link rates.

## Automatic parameter scan and saved profiles

- **R0** synchronous direct calls. **R1** a temporary thread pool per batch, asynchronous within a batch. **R2** the persistent pool, waiting between batches. **R3** the persistent pool with a window of several batches. R1 and R2 are ablations of this module; they do not call the older Batch API.
- **R4** a coordinate sweep, throughput first and lower P99 as the tie-break: workers 1-32, depth 16-512, batch 1-64, block 4 KiB-16 MiB, prefetch 1-16 batches, buffers 2/4/8 separate allocations, completion 1-64, poll 0-50 us, pipeline 0 (collect a whole window) or 1 (refill as it drains). The effective in-flight limit is min(depth, batch x prefetch, total requests). Combinations that do not fit are skipped. A small file can make several settings equivalent. The candidate is the result of a local search, not a global optimum.
- **R5** the same block size and data volume, independent processes started in alternating order, at least five pairs. **R6** repeats within one process, 100 passes by default (a count of passes, not hours). A timeout fails the run and keeps the previous profile.
- Each `results/<environment hash>/<run id>` holds metadata, raw output, samples and a summary. The environment hash covers digests of the library and the program, the host, the kernel, the data path, the hardware label and the test conditions. A change of topology, driver or workload needs a new label.
- A profile is published only if all of these hold: real CUDA; everything direct; byte-for-byte equal; thread and file-descriptor checks pass; the CV of throughput samples is at most 5%; median throughput exceeds R0; the maximum P99 of the re-check and of R6 is at most 1.10 x R0's median P99; R6's throughput is no more than 8% below R5's median. The P99 tolerance is provisional and can be set with `--p99-ratio`.
- A passing profile is saved by atomic replacement as `active.json` in the environment's directory. A repeated scan measures the previous profile again; if it still passes and is faster, it is kept. Earlier runs are kept separately. The caller reads the `candidate` field to configure the Engine and the window; start-up of the existing client is not taken over. There is no automatic switch in production and no rollback while running. Without a passing profile the existing path stays in use.
- `cpu_pct` may exceed 100% (one core is 100%). P50/P95/P99 run from submission to the back end's return, including queueing and excluding the extraction of completion events, over at most the first million requests. `submit_us` is the mean per batch submission. `threads_created` counts threads the strategy created. No inference, GPU compute, hardware SSD or NIC counters are collected: TTFT, TPOT, tokens/s, overlap with compute, prefetch hit rate and GPU stalls are not measured.
