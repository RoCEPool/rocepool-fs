# TPC-H SF100 on 2 x r6a.12xlarge, run 51897216677 (perf-batch-1226 against tags:join_bloom_chain.sort_keep.topn_late.wire_pack)

Elapsed 2 min, updated 2026-12-26 04:36:04 UTC

```
04:33:27 [survey] begin machine survey
04:33:27 [survey] cpus=48 mem_gb=369 model=AMD EPYC 7R13 Processor
04:33:28 [survey] kernel=7.0.0-1021-aws os=Ubuntu 24.04.5 LTS
04:33:28 [survey] work_disk=387G total, 385G free shm=185G
04:33:28 [survey] sf=100 nodes=2 parts=24 threads=48 se_size=276GB (per node) qtimeout=300
04:33:28 [survey] node2: cpus=48 mem_gb=369 kernel=7.0.0-1021-aws
04:33:28 [survey] the nodes reach each other (172.31.39.75, 172.31.33.13)
04:33:29 [survey] node2 shm 332G
04:33:29 [survey] shm now 332G
04:33:29 [survey] done in 2 s 
04:33:29 [deps] begin packages
04:34:21 [deps] done in 52 s duckdb 2.0.1
04:34:21 [source] begin checkout
04:34:35 [source] done in 14 s commit c707bd615b
04:34:35 [build] begin RapidsSE, -O2, 48 jobs
04:35:57 [build] done in 82 s 
04:35:57 [node2] begin node 2: packages and its own copy of the node files

04:34:59 mem_used_gb=8 shm_used=0 load=4.86 disk_used=4.3G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=0.07
04:35:29 mem_used_gb=8 shm_used=0 load=18.30 disk_used=4.3G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=0.04
04:36:00 mem_used_gb=6 shm_used=0 load=22.77 disk_used=4.3G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=0.18
```
