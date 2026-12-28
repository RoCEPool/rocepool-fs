# TPC-H SF100 on 2 x r6a.8xlarge, run 52310717757 (starrocks-compare-1228 against starrocks)

Elapsed 5 min, updated 2026-12-28 14:08:38 UTC

```
14:03:25 [survey] begin machine survey
14:03:25 [survey] cpus=32 mem_gb=246 model=AMD EPYC 7R13 Processor
14:03:25 [survey] kernel=7.0.0-1021-aws os=Ubuntu 24.04.5 LTS
14:03:25 [survey] work_disk=387G total, 385G free shm=124G
14:03:25 [survey] sf=100 nodes=2 parts=16 threads=32 se_size=184GB (per node) qtimeout=600
14:03:26 [survey] node2: cpus=32 mem_gb=246 kernel=7.0.0-1021-aws
14:03:26 [survey] the nodes reach each other (172.31.32.186, 172.31.36.249)
14:03:26 [survey] node2 shm 221G
14:03:26 [survey] shm now 221G
14:03:26 [survey] done in 1 s 
14:03:26 [deps] begin packages
14:04:17 [deps] done in 51 s duckdb 2.0.1
14:04:17 [source] begin checkout
14:04:29 [source] done in 12 s commit 9d70fa3907
14:04:29 [build] begin RapidsSE, -O2 with line tables, 32 jobs
14:06:13 [build] done in 104 s 
14:06:13 [node2] begin node 2: packages and its own copy of the node files
14:06:51 [node2] done in 38 s same binary on both nodes
14:06:51 [dbgen] begin SF100 in 32 chunks

14:07:29 mem_used_gb=12 shm_used=0 load=20.34 disk_used=69G rapidsse_rss_gb=0.0 node2: mem_used_gb=2 load=0.44
14:08:00 mem_used_gb=12 shm_used=0 load=25.39 disk_used=98G rapidsse_rss_gb=0.0 node2: mem_used_gb=2 load=0.27
14:08:30 mem_used_gb=6 shm_used=0 load=21.65 disk_used=125G rapidsse_rss_gb=0.0 node2: mem_used_gb=2 load=0.16
```
