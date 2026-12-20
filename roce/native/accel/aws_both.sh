#!/bin/bash
# The two measurements a GPU cluster with EFA gives, one after the other, on
# the head host (aws_cluster.py --mode gpu --nodes 2 --command "bash
# roce/native/accel/aws_both.sh"; HEAD_IP / PEER_IPS come from it):
#   1. rocepool's own path into GPU memory, servers on every host: the NIC
#      straight into GPU memory against through host memory
#      (tools/bench_gds.py), and accel's scan over the same file
#      (roce_onsite --bench gds); reports onsite_report.json, onsite_gds.json
#   2. gpu_check.sh: local DRAM, and the file path hot and cold (SSD -> GPU)
set -u
cd "$(dirname "$0")/../../.."
peers=""
for p in ${PEER_IPS:-}; do peers="${peers:+$peers,}root@$p=$p"; done
echo "===== $(date -u +%T) 1/2 rocepool -> GPU memory (hosts: $HEAD_IP ${PEER_IPS:-})"
# aws_both.sh direct-only: part 1 without accel's scans -- only whether the
# NIC writes into GPU memory (minutes instead of half an hour)
[ "${1:-}" = direct-only ] && export ROCEPOOL_GDS_ACCEL=0
ROCEPOOL_BENCH=gds ./run.sh --skip-tests --ip "$HEAD_IP" ${peers:+--peers "$peers"}
echo "run.sh rc=$?"
for f in onsite_report.json onsite_gds.json; do
    [ -f $f ] && { echo "RESULT $f: $(tr -d '\n' < $f)"; }
done
[ "${1:-}" = rocepool-only ] || [ "${1:-}" = direct-only ] && exit 0   # aws_both.sh rocepool-only: only the first part
echo "===== $(date -u +%T) 2/2 one host: local DRAM, file hot and cold"
bash roce/native/accel/gpu_check.sh "${1:-512}"
