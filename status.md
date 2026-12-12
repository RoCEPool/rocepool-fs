# TPC-H SF100 on 2 x r6a.12xlarge, run 48980516049 (sf100-check against main)

Elapsed 7 min, updated 2026-12-12 13:43:57 UTC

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
13:39:02 [node2] done in 33 s same binary on both nodes
13:39:02 [dbgen] begin SF100 in 48 chunks
13:42:01 [dbgen] done in 179 s 107G, lineitem 600037902 rows
13:42:01 [run] begin DuckDB reference (this machine), then RapidsSE on 2 node(s), 22 queries
13:42:37 [run]    DuckDB load: 36.3 s {"region": 0.006, "nation": 0.003, "supplier": 0.32, "customer": 1.341, "part": 1.937, "partsupp": 3.32, "orders": 5.057, "lineitem": 24.348}
13:43:47 [run]    DuckDB 2.0.1
13:43:47 [run] 3. RapidsSE, round 1 of 1

13:42:46 mem_used_gb=124 shm_used=0 load=26.12 disk_used=111G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=0.01
13:43:16 mem_used_gb=121 shm_used=0 load=28.70 disk_used=111G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=0.01
13:43:47 mem_used_gb=6 shm_used=0 load=26.15 disk_used=111G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=0.00
```
