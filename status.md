# TPC-H SF100 on 2 x r6a.8xlarge, run 52310717757 (starrocks-compare-1228 against starrocks)

Elapsed 18 min, updated 2026-12-28 14:21:36 UTC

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
14:10:16 [dbgen] done in 205 s 107G, lineitem 600037902 rows
14:10:16 [run] begin DuckDB reference (this machine), then RapidsSE on 2 node(s), 22 queries
14:11:06 [run]    DuckDB load: 49.6 s {"region": 0.005, "nation": 0.002, "supplier": 0.313, "customer": 1.681, "part": 2.547, "partsupp": 2.786, "orders": 7.166, "lineitem": 35.145}
14:12:42 [run]    DuckDB 2.0.1
14:12:42 [run] 3. RapidsSE, round 1 of 1
14:15:16 [run]   load: 116.2 s
14:15:44 [run]   count(*) after the load, s: region 0.6, nation 0.6, supplier 0.6, customer 1.0, part 1.1, partsupp 2.3, orders 4.3, lineitem 17.7
14:16:03 [run]   Q01 EXECUTED          1107 ms  
14:16:23 [run]   Q02 EXECUTED           772 ms  
14:16:45 [run]   Q03 EXECUTED          1033 ms  
14:17:03 [run]   Q04 EXECUTED           660 ms  
14:17:24 [run]   Q05 EXECUTED          1075 ms  
14:17:35 [run]   Q06 EXECUTED           701 ms  
14:18:01 [run]   Q07 EXECUTED          3069 ms  
14:19:20 [run]   Q08 EXECUTED           914 ms  
14:19:39 [run]   Q09 EXECUTED          1762 ms  
14:19:57 [run]   Q10 EXECUTED          1112 ms  
14:20:09 [run]   Q11 EXECUTED           684 ms  
14:20:25 [run]   Q12 EXECUTED           738 ms  
14:20:40 [run]   Q13 EXECUTED          1223 ms  
14:20:52 [run]   Q14 EXECUTED           826 ms  
14:21:03 [run]   Q15 EXECUTED           883 ms  
14:21:23 [run]   Q16 EXECUTED          2249 ms  

14:20:11 mem_used_gb=121 shm_used=69G load=2.80 disk_used=112G rapidsse_rss_gb=116.8 node2: mem_used_gb=117 load=6.44
14:20:42 mem_used_gb=130 shm_used=69G load=6.43 disk_used=112G rapidsse_rss_gb=124.2 node2: mem_used_gb=126 load=5.84
14:21:12 mem_used_gb=130 shm_used=69G load=4.48 disk_used=112G rapidsse_rss_gb=124.5 node2: mem_used_gb=126 load=8.50
```
