# DRAM pool to GPU

A read-only `DramPool` adapter on top of the engine in [README.md](README.md). The engine, the submit/complete model and the cuFile file path are unchanged. No dependency on MFlashKV.

## Choosing a path

| source | where the timed data comes from | destination | counters |
|---|---|---|---|
| file | the existing cuFile path | allocated device memory | the library's direct, bounce, posix |
| local | this host's DRAM (on real hardware the benchmark allocates CUDA page-locked memory beforehand) | `to_dev` of `rp_devrt` | local_bytes |
| ga | a resident global-address (GA) region on a given OST | pre-registered device memory | direct = one-sided reads, bounce = GA's RPC reads |

The GA path is `rpga_lookup` -> `rpga_register_dev` -> `rpga_read`, reusing the native device registration and its fallback on failure.

- An OST's resident region is created by whoever provides it. No file-name resolution, file striping or NVMe tier is involved.
- The remote interface only looks up and reads. It does not create, overwrite or free the user's region. Only the test fixture creates and frees temporary weights, in a private loopback OST.
- The source must not change while requests exist: no concurrent writes, no freeing. GA has no snapshot consistency.
- The `exiom://` persistent back end is outside this DRAM classification.
- Ordinary SSD data is not promoted to DRAM automatically.

## Example

These statements sit inside a function of the caller. Initialise the CUDA primary context and allocate the device memory first; release the device range and the library handle only after the pool is destroyed.

```cpp
// #include "dram.hpp"
rpacc::DramPool pool(ga_library);   // the dlopen handle of ga_verbs.so
pool.remote("host0:port,host1:port", 1, "weights", region_bytes);
// for this host's memory instead: pool.local(host_pointer, region_bytes)
pool.bind(device_pointer, device_bytes);
rpacc::Engine engine(workers, depth, std::ref(pool));
rpacc::Request read{request_id, rpacc::Op::read, &pool, device_pointer,
                    device_bytes, bytes, source_offset, destination_offset};
int rc=engine.submit(&read,1);
if(rc) throw std::system_error(rc,std::generic_category());
rpacc::Event event;
while(!engine.finish(&event,1,std::chrono::seconds(1))) {
    // a timeout does not cancel the request; the device memory stays in use
}
if(event.error) throw std::system_error(event.error,std::generic_category());
```

- One pool may register several allocations. Finish every `bind` before starting concurrent work; ranges of one device destination must not overlap concurrently.
- Several OSTs: one `DramPool` each, dispatched from one Engine through an allow-list; see `test_dram.cpp`.
- Writes are refused. A source or destination out of range, a wrong handle or an unregistered destination comes back as an event error.
- The caller synchronises the producing and the consuming stream. Asynchronous submission is done by persistent CPU threads; device-initiated I/O is not implemented.
- Counters are totals per GA handle; they do not tell which route a single request took.

## Re-run

In `roce/native/accel`, with Linux x86-64, GCC/G++, Python 3.9+ and make:

```bash
make check
python3 run_demo.py --scan
```

`make check` covers the file-path regression, a test that two OST processes on this host keep regions of the same name apart, and invalid requests. The second command runs the local, one-sided, forced-RPC, missing-region and wrong-content checks, then R0-R6 for `ga` and for `local`. The private fixture listens on loopback only. Output goes to `demo/ga` and `demo/local`. SoftVerbs and memfd are software emulation: their throughput says nothing about hardware.

### Real hardware

Needs the CUDA driver, the rdma-core development headers, libibverbs, librdmacm and readelf. One process uses visible device 0. An ordinary OST must already hold a resident region whose name, order and content are fixed. The paths, device label, addresses and region name below must match the deployment.

```bash
make all ga_verbs.so
python3 scan.py /data/weights.ref --source ga --lib ./ga_verbs.so \
  --osts 10.0.0.11:7471,10.0.0.12:7471 --ost 0 --region weights \
  --hardware GPU_UUID-NIC-DRIVER-TOPOLOGY --mib 512 --passes 5 --soak 1000
python3 scan.py /data/weights.ref --source local --lib ./ga_verbs.so \
  --hardware GPU_UUID-NUMA-DRIVER --mib 512 --passes 5 --soak 1000
```

- The reference file is read before timing. In GA mode it is used only for comparison, never as a fallback source of data.
- The local benchmark copies into the page-locked area before timing.
- Each pass writes the complement first, and after the read copies back and verifies byte by byte.
- Device memory needed: about the tested range rounded up to buffer pieces. Local mode also needs page-locked memory of the same size.
- GA uses a connection pool and connections can be added during a measurement. Threads and file descriptors are compared after GA is closed and before connecting; this cannot prove that hardware memory registrations are fully released.

### Automatic parameter scan and saved profiles

The nine dimensions and R0-R6 are defined in README.md. Each path has its own environment hash, which covers the source, the OST list, the index, the region name, the fallback variables, the hardware label and the program digests. The fixed thresholds are those of the file path. GA requires real CUDA, the hardware verbs library, everything direct and zero RPC. Local requires real CUDA and everything counted as local_bytes. The file path is checked separately. Any emulation, mixed path, data error or failed threshold leaves the previous `active.json` in place. A scan only saves parameters; the calling application still has to read the profile. Long-run stability and inference metrics have to be verified in a real deployment.
