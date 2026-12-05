# TPC-H SF100 on 2 x r6a.12xlarge, run 47490762197 (lazy-cluster against main)

Elapsed 20 min, updated 2026-12-05 07:08:55 UTC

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
06:54:17 [dbgen] done in 179 s 107G, lineitem 600037902 rows
06:54:17 [run] begin DuckDB reference (this machine), then RapidsSE on 2 node(s), 22 queries
06:54:52 [run]    DuckDB load: 35.4 s {"region": 0.005, "nation": 0.003, "supplier": 0.311, "customer": 2.26, "part": 1.594, "partsupp": 2.342, "orders": 4.788, "lineitem": 24.06}
06:55:50 [run]    DuckDB 2.0.1
06:55:50 [run] 3. RapidsSE, round 1 of 1
06:58:05 [run]   load: 79.2 s
06:58:20 [run]   count(*) after the load, s: region 0.6, nation 0.6, supplier 0.6, customer 0.7, part 0.7, partsupp 1.1, orders 2.1, lineitem 9.0
06:58:40 [run]   Q01 EXECUTED          1752 ms  
06:59:06 [run]   Q02 EXECUTED          2642 ms  
06:59:35 [run]   Q03 EXECUTED          3168 ms  
06:59:49 [run]   Q04 EXECUTED          1282 ms  
07:00:08 [run]   Q05 EXECUTED          2141 ms  
07:00:16 [run]   Q06 EXECUTED           761 ms  
07:00:44 [run]   Q07 EXECUTED          2982 ms  
07:01:14 [run]   Q08 EXECUTED          3761 ms  
07:05:50 [run]   Q09 EXECUTED         53002 ms  
07:07:39 [run]   Q10 EXECUTED         20867 ms  
07:07:51 [run]   Q11 EXECUTED          1692 ms  
07:08:09 [run]   Q12 EXECUTED          2430 ms  
07:08:23 [run]   Q13 EXECUTED          1885 ms  
07:08:34 [run]   Q14 EXECUTED          1392 ms  
07:08:53 [run]   Q15 EXECUTED          2166 ms  

07:07:40 mem_used_gb=183 shm_used=76G load=25.59 disk_used=112G rapidsse_rss_gb=175.6 node2: mem_used_gb=180 load=5.17
07:08:11 mem_used_gb=191 shm_used=76G load=29.16 disk_used=112G rapidsse_rss_gb=178.7 node2: mem_used_gb=186 load=10.82
07:08:41 mem_used_gb=187 shm_used=76G load=28.79 disk_used=112G rapidsse_rss_gb=178.7 node2: mem_used_gb=183 load=9.28
```
