#!/bin/bash
# One GPU host with real CUDA: the emulation regression, then the R0-R6 scan
# of the local-DRAM path and of the file path (a file on the host's own
# disk, so the cuFile library's host-memory route), twice each to see whether
# the chosen parameters repeat. Everything a later analysis needs is printed
# (the tool that started this keeps only this output): each run's summary,
# every sample, and the host's facts.
#   bash roce/native/accel/gpu_check.sh [MiB of data, default 512]
set -u
MIB=${1:-512}
cd "$(dirname "$0")"
step() { echo; echo "===== $(date -u +%T) $*"; }
dump() {  # $1 = label, $2 = results dir
    for d in "$2"/*/*/; do
        [ -f "$d/summary.json" ] || { echo "RESULT $1: no summary in $d"; [ -f "$d/raw.jsonl" ] && tail -c 3000 "$d/raw.jsonl"; continue; }
        echo "RESULT $1 summary: $(cat "$d/summary.json" | tr -d '\n')"
        echo "RESULT $1 samples.csv:"; cat "$d/samples.csv"
        echo "RESULT $1 metadata: $(tr -d '\n' < "$d/metadata.json")"
    done
}

step "host facts"
nproc; free -g | sed -n 2p; uname -r
nvidia-smi --query-gpu=name,uuid,memory.total,driver_version --format=csv,noheader || echo "FAILED: nvidia-smi"
GPU=$(nvidia-smi --query-gpu=uuid --format=csv,noheader 2>/dev/null | head -1 | tr -d ' ')
HW="${GPU:-nogpu}-${ROCEPOOL_INSTANCE_TYPE:-unknown}"

step "packages"
export DEBIAN_FRONTEND=noninteractive
(command -v g++ && command -v make && [ -f /usr/include/infiniband/verbs.h ] && [ -f /usr/include/rdma/rdma_cma.h ]) >/dev/null 2>&1 ||
    { apt-get update -qq && apt-get install -y -qq g++ make python3 libibverbs-dev librdmacm-dev binutils; } 2>&1 | tail -3

step "emulation regression (make check)"
make check 2>&1 | tail -15 || echo "FAILED: make check"

step "build for real hardware"
make all ga_verbs.so 2>&1 | tail -5 || echo "FAILED: build ga_verbs.so"
CUFILE=$(cd ../../.. && python3 -c "from roce.native.build_lib import ensure_cufile_lib; print(ensure_cufile_lib())" 2>&1 | tail -1)
echo "cuFile library: $CUFILE"

step "data: $MIB MiB"
DATA=/root/accel_data.bin
head -c $((MIB * 1048576)) /dev/urandom > $DATA && ls -l $DATA

for i in 1 2; do
    step "local DRAM -> GPU, scan $i"
    python3 scan.py $DATA --source local --lib ./ga_verbs.so --hardware "$HW-local" --mib $MIB --passes 3 --rounds 5 \
        --soak 100 --timeout 1800 --out /root/accel_results/local_$i 2>&1 | tail -4 || echo "FAILED: local scan $i"
    dump "local_$i" /root/accel_results/local_$i
done

for i in 1 2; do
    step "file -> GPU (cuFile library, a file on this host's disk), scan $i"
    if [ -f "$CUFILE" ]; then
        python3 scan.py $DATA --lib "$CUFILE" --hardware "$HW-file" --mib $MIB --passes 3 --rounds 5 \
            --soak 100 --timeout 1800 --out /root/accel_results/file_$i 2>&1 | tail -4 || echo "FAILED: file scan $i"
        dump "file_$i" /root/accel_results/file_$i
    else
        echo "FAILED: no cuFile library"
    fi
done
step "done"
