# TPC-H SF100 on 2 x r6a.12xlarge, run 48980516049 (sf100-check against main)

Elapsed 2 min, updated 2026-12-12 13:38:45 UTC

```
13:36:08 [survey] begin machine survey
13:36:08 [survey] cpus=48 mem_gb=369 model=AMD EPYC 7R13 Processor
13:36:08 [survey] kernel=7.0.0-1021-aws os=Ubuntu 24.04.5 LTS
13:36:08 [survey] work_disk=387G total, 385G free shm=185G
13:36:08 [survey] sf=100 nodes=2 parts=24 threads=48 se_size=276GB (per node) qtimeout=300
13:36:09 [survey] node2: cpus=48 mem_gb=369 kernel=7.0.0-1021-aws
13:36:09 [survey] the nodes reach each other (172.31.6.58, 172.31.7.117)
13:36:10 [survey] node2 shm 332G
13:36:10 [survey] shm now 332G
13:36:10 [survey] done in 2 s 
13:36:10 [deps] begin packages
13:36:55 [deps] done in 45 s duckdb 2.0.1
13:36:55 [source] begin checkout
13:37:07 [source] done in 12 s commit 195e9ad7de
13:37:07 [build] begin RapidsSE, -O2, 48 jobs
13:38:29 [build] done in 82 s 
13:38:29 [node2] begin node 2: packages and its own copy of the node files

13:37:40 mem_used_gb=6 shm_used=0 load=8.00 disk_used=4.2G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=0.12
13:38:10 mem_used_gb=8 shm_used=0 load=23.81 disk_used=4.2G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=0.07
13:38:41 mem_used_gb=5 shm_used=0 load=17.25 disk_used=4.3G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=0.33
```
