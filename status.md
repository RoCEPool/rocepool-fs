# TPC-H SF100 on 2 x r6a.12xlarge, run 47490762197 (lazy-cluster against main)

Elapsed 43 min, updated 2026-12-05 07:32:03 UTC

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
07:09:15 [run]   Q16 EXECUTED          3479 ms  
07:09:33 [run]   Q17 EXECUTED          1244 ms  
07:09:52 [run]   Q18 EXECUTED          2799 ms  
07:10:05 [run]   Q19 EXECUTED          1510 ms  
07:10:26 [run]   Q20 EXECUTED          2913 ms  
07:10:56 [run]   Q21 EXECUTED          2947 ms  
07:11:07 [run]   Q22 EXECUTED           981 ms  
07:11:11 [run]    round 1: 19/22 PASS
07:11:11 [run] report: tests/tpch_sf1_correctness/reports/20261205-065550_a5faf4aff5
07:11:12 [run] done in 1015 s run_all exit 1
07:11:12 [base] begin build main to compare with
07:12:14 [base] done in 62 s commit 9b7b274a57
07:12:14 [ab] begin main, then lazy-cluster: load, first statements, 22 queries each
07:17:18 [ab] base: load 233.6 s, first count(*) {'region': 0.59, 'nation': 0.56, 'supplier': 0.59, 'customer': 0.68, 'part': 0.67, 'partsupp': 1.0, 'orders': 2.03, 'lineitem': 8.72}
07:17:33 [ab] base Q01: first 7787 ms, best 1251 ms 
07:17:49 [ab] base Q02: first 5808 ms, best 1957 ms 
07:18:14 [ab] base Q03: first 12531 ms, best 2665 ms 
07:18:25 [ab] base Q04: first 4924 ms, best 790 ms 
07:18:40 [ab] base Q05: first 6273 ms, best 1654 ms 
07:18:46 [ab] base Q06: first 1271 ms, best 282 ms 
07:19:07 [ab] base Q07: first 9954 ms, best 2359 ms 
07:19:26 [ab] base Q08: first 5121 ms, best 3183 ms 
07:23:15 [ab] base Q09: first 59977 ms, best 54616 ms 
07:24:43 [ab] base Q10: first 22737 ms, best 20459 ms 
07:24:53 [ab] base Q11: first 2369 ms, best 1292 ms 
07:25:11 [ab] base Q12: first 7641 ms, best 2008 ms 
07:25:22 [ab] base Q13: first 2414 ms, best 1430 ms 
07:25:31 [ab] base Q14: first 2223 ms, best 907 ms 
07:25:43 [ab] base Q15: first 3258 ms, best 1886 ms 
07:26:01 [ab] base Q16: first 4123 ms, best 2149 ms 
07:27:14 [ab] base Q17: first 67659 ms, best 683 ms 
07:27:30 [ab] base Q18: first 3830 ms, best 2484 ms 
07:27:40 [ab] base Q19: first 2566 ms, best 1107 ms 
07:27:56 [ab] base Q20: first 4385 ms, best 2089 ms 
07:29:18 [ab] base Q21: first 70449 ms, best 2578 ms 
07:29:25 [ab] base Q22: first 1869 ms, best 479 ms 
07:31:34 [ab]   the 2 node(s) did not come up within 90 s
07:31:52 [ab] head: load 0.2 s, first count(*) {'region': 0.33, 'nation': 0.32, 'supplier': 0.33, 'customer': 0.33, 'part': 0.33, 'partsupp': 0.33, 'orders': 0.33, 'lineitem': 0.32}
07:31:53 [ab] head Q01: first 325 ms, best None ms Could not connect to SE node 172.31.44.134:9123. Please check if SE node is running at the address mentioned.
07:31:53 [ab] head: a node died on Q01
07:31:56 [ab] done in 1182 s comparison added to the report
07:31:56 [ab] DONE (run_all exit 1; exit 1 means not every query passed)

07:30:32 mem_used_gb=6 shm_used=1.2G load=10.14 disk_used=112G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=2.25
07:31:03 mem_used_gb=6 shm_used=1.2G load=6.40 disk_used=112G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=1.36
07:31:33 mem_used_gb=6 shm_used=1.2G load=4.07 disk_used=112G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=0.82
```
