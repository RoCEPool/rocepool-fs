#!/bin/bash
# One GPU host with real CUDA: the emulation regression, then the R0-R6 scan
# of the local-DRAM path and of the file path -- hot (the page cache) and
# cold (--cold: from the host's own NVMe disk, twice, to see whether the
# chosen parameters repeat). Everything a later analysis needs is printed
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

step "local DRAM -> GPU (pinned host memory)"
python3 scan.py $DATA --source local --lib ./ga_verbs.so --hardware "$HW-local" --mib $MIB --passes 3 --rounds 5 \
    --soak 100 --timeout 1800 --out /root/accel_results/local 2>&1 | tail -4 || echo "FAILED: local scan"
dump "local" /root/accel_results/local

# The file path from storage: the data file on the host's own NVMe disk
# (instance store), dropped from the page cache before every timed pass.
step "an NVMe disk of this host for the cold reads"
lsblk -d -o NAME,SIZE,MODEL,MOUNTPOINT 2>&1 | head -12
COLD_DIR=""
if mountpoint -q /opt/dlami/nvme; then COLD_DIR=/opt/dlami/nvme
else
    root=$(lsblk -no PKNAME "$(findmnt -no SOURCE /)" 2>/dev/null | head -1)
    for d in $(lsblk -dn -o NAME,TYPE | awk '$2=="disk"{print $1}'); do
        [ "$d" = "$root" ] && continue
        [ -n "$(lsblk -n -o MOUNTPOINT /dev/$d | tr -d ' \n')" ] && continue
        mkfs.ext4 -q -F /dev/$d && mkdir -p /mnt/accel_nvme && mount /dev/$d /mnt/accel_nvme && COLD_DIR=/mnt/accel_nvme && break
    done
fi
COLD_MIB=$MIB
if [ -z "$COLD_DIR" ]; then
    echo "NOTE: no instance-store NVMe disk found: cold reads come from the root volume (network block storage), 128 MiB"
    COLD_DIR=/root; COLD_MIB=128
fi
COLD=$COLD_DIR/accel_cold.bin
head -c $((COLD_MIB * 1048576)) /dev/urandom > $COLD && sync && df -h $COLD_DIR | tail -1
echo "raw read rate of that disk (dd, direct, 1 MiB blocks): $(dd if=$COLD of=/dev/null bs=1M iflag=direct 2>&1 | tail -1)"

if [ -f "$CUFILE" ]; then
    step "file -> GPU, hot (the page cache; what the first run measured)"
    python3 scan.py $COLD --lib "$CUFILE" --hardware "$HW-file-hot" --mib $COLD_MIB --passes 3 --rounds 5 \
        --soak 100 --timeout 1800 --out /root/accel_results/file_hot 2>&1 | tail -4 || echo "FAILED: hot file scan"
    dump "file_hot" /root/accel_results/file_hot
    for i in 1 2; do
        step "file -> GPU, cold (from the disk: SSD -> GPU memory), scan $i"
        python3 scan.py $COLD --lib "$CUFILE" --cold --hardware "$HW-file-cold" --mib $COLD_MIB --passes 3 --rounds 5 \
            --soak 30 --timeout 3600 --out /root/accel_results/file_cold_$i 2>&1 | tail -4 || echo "FAILED: cold file scan $i"
        dump "file_cold_$i" /root/accel_results/file_cold_$i
    done
else
    echo "FAILED: no cuFile library"
fi
step "done"
