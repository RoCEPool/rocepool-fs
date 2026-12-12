# TPC-H SF100 on 2 x r6a.12xlarge, run 48980516049 (sf100-check against main)

Elapsed 15 min, updated 2026-12-12 13:51:45 UTC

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
13:46:02 [run]   load: 79.8 s
13:46:17 [run]   count(*) after the load, s: region 0.6, nation 0.6, supplier 0.6, customer 0.7, part 0.7, partsupp 1.0, orders 2.0, lineitem 8.7
13:46:39 [run]   Q01 EXECUTED          2208 ms  
13:46:59 [run]   Q02 EXECUTED          1647 ms  
13:47:20 [run]   Q03 EXECUTED          1255 ms  
13:47:32 [run]   Q04 EXECUTED           907 ms  
13:47:49 [run]   Q05 EXECUTED          1557 ms  
13:47:57 [run]   Q06 EXECUTED           758 ms  
13:48:12 [run]   Q07 EXECUTED          1941 ms  
13:48:40 [run]   Q08 EXECUTED          3507 ms  
13:49:37 [run]   Q09 EXECUTED          8732 ms  
13:49:52 [run]   Q10 EXECUTED          1881 ms  
13:50:09 [run]   Q11 EXECUTED          1663 ms  
13:50:33 [run]   Q12 EXECUTED          2333 ms  
13:50:47 [run]   Q13 EXECUTED          1819 ms  
13:50:56 [run]   Q14 EXECUTED          1032 ms  
13:51:12 [run]   Q15 EXECUTED          2284 ms  
13:51:33 [run]   Q16 EXECUTED          3243 ms  

13:50:22 mem_used_gb=130 shm_used=63G load=33.37 disk_used=112G rapidsse_rss_gb=120.5 node2: mem_used_gb=131 load=12.85
13:50:53 mem_used_gb=130 shm_used=63G load=30.78 disk_used=112G rapidsse_rss_gb=123.4 node2: mem_used_gb=128 load=12.37
13:51:24 mem_used_gb=130 shm_used=63G load=28.79 disk_used=112G rapidsse_rss_gb=123.6 node2: mem_used_gb=127 load=11.01
```
