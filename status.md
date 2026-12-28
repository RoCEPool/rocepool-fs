# TPC-H SF100 on 2 x r6a.8xlarge, run 52310717757 (starrocks-compare-1228 against starrocks)

Elapsed 7 min, updated 2026-12-28 14:11:13 UTC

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

14:10:02 mem_used_gb=3 shm_used=0 load=6.06 disk_used=119G rapidsse_rss_gb=0.0 node2: mem_used_gb=2 load=0.03
14:10:33 mem_used_gb=43 shm_used=0 load=6.23 disk_used=112G rapidsse_rss_gb=0.0 node2: mem_used_gb=2 load=0.02
14:11:03 mem_used_gb=120 shm_used=0 load=15.74 disk_used=112G rapidsse_rss_gb=0.0 node2: mem_used_gb=2 load=0.01
```
