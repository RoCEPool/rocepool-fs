# TPC-H SF100 on 2 x r6a.12xlarge, run 48980516049 (sf100-check against main)

Elapsed 36 min, updated 2026-12-12 14:12:31 UTC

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
13:52:54 [run]   Q17 EXECUTED          1118 ms  
13:53:12 [run]   Q18 EXECUTED          2494 ms  
13:53:25 [run]   Q19 EXECUTED          1541 ms  
13:53:47 [run]   Q20 EXECUTED          2268 ms  
13:55:13 [run]   Q21 EXECUTED          2656 ms  
13:55:22 [run]   Q22 EXECUTED          1009 ms  
13:55:26 [run]    round 1: 22/22 PASS
13:55:26 [run] report: tests/tpch_sf1_correctness/reports/20261212-134347_195e9ad7de
13:55:28 [run] done in 807 s run_all exit 0
13:55:28 [base] begin build main to compare with
13:56:21 [base] done in 53 s commit ec6c6b7027
13:56:21 [ab] begin main, then sf100-check: load, first statements, 22 queries each
13:58:52 [ab] base: load 80.2 s, first count(*) {'region': 0.58, 'nation': 0.56, 'supplier': 0.57, 'customer': 0.7, 'part': 0.67, 'partsupp': 1.03, 'orders': 2.05, 'lineitem': 8.82}
13:59:11 [ab] base Q01: first 7907 ms, best 1207 ms 
13:59:35 [ab] base Q02: first 6237 ms, best 2403 ms 
14:00:14 [ab] base Q03: first 27730 ms, best 1092 ms 
14:00:29 [ab] base Q04: first 5206 ms, best 931 ms 
14:00:49 [ab] base Q05: first 6204 ms, best 1719 ms 
14:00:58 [ab] base Q06: first 1248 ms, best 304 ms 
14:01:16 [ab] base Q07: first 3675 ms, best 1876 ms 
14:01:44 [ab] base Q08: first 7739 ms, best 2619 ms 
14:02:47 [ab] base Q09: first 11844 ms, best 10224 ms 
14:03:07 [ab] base Q10: first 4539 ms, best 2272 ms 
14:03:25 [ab] base Q11: first 6256 ms, best 1182 ms 
14:03:47 [ab] base Q12: first 8182 ms, best 1915 ms 
14:04:02 [ab] base Q13: first 2973 ms, best 1341 ms 
14:04:15 [ab] base Q14: first 2369 ms, best 909 ms 
14:04:31 [ab] base Q15: first 2940 ms, best 1701 ms 
14:04:54 [ab] base Q16: first 4018 ms, best 2245 ms 
14:06:05 [ab] base Q17: first 61561 ms, best 716 ms 
14:06:26 [ab] base Q18: first 3845 ms, best 2417 ms 
14:06:39 [ab] base Q19: first 2420 ms, best 1027 ms 
14:06:59 [ab] base Q20: first 3991 ms, best 1900 ms 
14:08:19 [ab] base Q21: first 60906 ms, best 3112 ms 
14:08:30 [ab] base Q22: first 2508 ms, best 480 ms 
14:10:39 [ab]   the 2 node(s) did not come up within 90 s
14:10:57 [ab] head: load 0.0 s, first count(*) {'region': 0.33, 'nation': 0.34, 'supplier': 0.33, 'customer': 0.33, 'part': 0.33, 'partsupp': 0.32, 'orders': 0.32, 'lineitem': 0.33}
14:10:58 [ab] head Q01: first 322 ms, best None ms Could not connect to SE node 172.31.6.58:9123. Please check if SE node is running at the address mentioned.
14:10:58 [ab] head: a node died on Q01
14:11:00 [ab] done in 879 s comparison added to the report
14:11:00 [ab] DONE (run_all exit 0; exit 1 means not every query passed)

14:09:40 mem_used_gb=5 shm_used=1.2G load=9.56 disk_used=112G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=3.73
14:10:11 mem_used_gb=5 shm_used=1.2G load=6.12 disk_used=112G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=2.26
14:10:42 mem_used_gb=5 shm_used=1.2G load=3.86 disk_used=112G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=1.37
```
