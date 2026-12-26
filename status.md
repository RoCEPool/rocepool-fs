# TPC-H SF100 on 2 x r6a.12xlarge, run 51897216677 (perf-batch-1226 against tags:join_bloom_chain.sort_keep.topn_late.wire_pack)

Elapsed 10 min, updated 2026-12-26 04:43:47 UTC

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
04:36:36 [node2] done in 39 s same binary on both nodes
04:36:36 [dbgen] begin SF100 in 48 chunks
04:39:38 [dbgen] done in 182 s 107G, lineitem 600037902 rows
04:39:38 [tags] begin one load, the queries with join_bloom_chain.sort_keep.topn_late.wire_pack off and on, the changed plans timed
04:41:02 [tags] DuckDB: 22 queries, best of three, total 11519 ms, load 38.4 s
04:42:54 [tags]   load steps (indexes before), seconds, client start-up 0.48 s taken off each of 44 calls:
04:42:54 [tags]     table     create table create index      load compactidx     total
04:42:54 [tags]     region            0.00         0.00      0.00       0.00      0.00
04:42:54 [tags]     nation            0.00         0.00      0.04       0.00      0.04
04:42:54 [tags]     supplier          0.00         0.00      0.63       0.00      0.63
04:42:54 [tags]     customer          0.00         0.00      2.43       0.00      2.43
04:42:54 [tags]     part              0.00         0.00      2.48       0.00      2.48
04:42:54 [tags]     partsupp          0.00         0.00      8.51       0.00      8.51
04:42:54 [tags]     orders            0.00         0.00     13.64       0.00     13.64
04:42:54 [tags]     lineitem          0.00         0.00     47.10       0.00     47.10
04:42:54 [tags]     ALL               0.00         0.00     74.82       0.00     74.82
04:42:54 [tags]   load: 74.8 s
04:43:09 [tags]   count(*) after the load, s: region 0.6, nation 0.6, supplier 0.6, customer 0.7, part 0.7, partsupp 1.0, orders 2.0, lineitem 8.5
04:43:09 [tags] load 74.8 s, first count(*) {'region': 0.58, 'nation': 0.59, 'supplier': 0.58, 'customer': 0.68, 'part': 0.67, 'partsupp': 1.01, 'orders': 2.01, 'lineitem': 8.47}
04:43:14 [tags] Q01 all off: first 5377 ms
04:43:16 [tags] Q01 +join_bloom_chain.sort_keep.topn_late.wire_pack: first 1393 ms
04:43:16 [tags] Q01: plan differs
04:43:26 [tags] Q02 all off: first 9675 ms
04:43:33 [tags] Q02 +join_bloom_chain.sort_keep.topn_late.wire_pack: first 5928 ms
04:43:33 [tags] Q02: plan differs
04:43:44 [tags] Q03 all off: first 11443 ms
04:43:47 [tags] Q03 +join_bloom_chain.sort_keep.topn_late.wire_pack: first 2205 ms

04:42:36 mem_used_gb=49 shm_used=43G load=19.16 disk_used=112G rapidsse_rss_gb=43.2 node2: mem_used_gb=44 load=0.35
04:43:07 mem_used_gb=62 shm_used=55G load=17.82 disk_used=112G rapidsse_rss_gb=55.4 node2: mem_used_gb=57 load=0.27
04:43:37 mem_used_gb=95 shm_used=56G load=16.97 disk_used=112G rapidsse_rss_gb=89.3 node2: mem_used_gb=92 load=6.17
```
