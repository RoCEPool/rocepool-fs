# TPC-H SF100 on 2 x r6a.12xlarge, run 47490762197 (lazy-cluster against main)

Elapsed 5 min, updated 2026-12-05 06:53:29 UTC

```
06:48:20 [survey] begin machine survey
06:48:20 [survey] cpus=48 mem_gb=369 model=AMD EPYC 7R13 Processor
06:48:20 [survey] kernel=7.0.0-1018-aws os=Ubuntu 24.04.5 LTS
06:48:20 [survey] work_disk=387G total, 385G free shm=185G
06:48:20 [survey] sf=100 nodes=2 parts=24 threads=48 se_size=276GB (per node) qtimeout=900
06:48:20 [survey] node2: cpus=48 mem_gb=369 kernel=7.0.0-1018-aws
06:48:21 [survey] the nodes reach each other (172.31.44.134, 172.31.33.138)
06:48:21 [survey] node2 shm 332G
06:48:21 [survey] shm now 332G
06:48:21 [survey] done in 1 s 
06:48:21 [deps] begin packages
06:49:09 [deps] done in 48 s duckdb 2.0.1
06:49:09 [source] begin checkout
06:49:21 [source] done in 12 s commit a5faf4aff5
06:49:21 [build] begin RapidsSE, -O2, 48 jobs
06:50:43 [build] done in 82 s 
06:50:43 [node2] begin node 2: packages and its own copy of the node files
06:51:18 [node2] done in 35 s same binary on both nodes
06:51:18 [dbgen] begin SF100 in 48 chunks

06:52:24 mem_used_gb=9 shm_used=0 load=29.09 disk_used=112G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=0.25
06:52:55 mem_used_gb=5 shm_used=0 load=18.42 disk_used=148G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=0.15
06:53:25 mem_used_gb=4 shm_used=0 load=11.95 disk_used=178G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=0.09
```
