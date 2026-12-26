# TPC-H SF100 on 2 x r6a.12xlarge, run 51897216677 (perf-batch-1226 against tags:join_bloom_chain.sort_keep.topn_late.wire_pack)

Elapsed 15 min, updated 2026-12-26 04:48:56 UTC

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
04:43:47 [tags] Q03: plan differs
04:43:51 [tags] Q04 all off: first 3650 ms
04:43:53 [tags] Q04 +join_bloom_chain.sort_keep.topn_late.wire_pack: first 1044 ms
04:43:53 [tags] Q04: plan differs
04:44:04 [tags] Q05 all off: first 10564 ms
04:44:07 [tags] Q05 +join_bloom_chain.sort_keep.topn_late.wire_pack: first 2005 ms
04:44:07 [tags] Q05: plan differs
04:44:09 [tags] Q06 all off: first 1388 ms
04:44:10 [tags] Q06 +join_bloom_chain.sort_keep.topn_late.wire_pack: first 851 ms
04:44:10 [tags] Q06: plan differs
04:44:15 [tags] Q07 all off: first 4006 ms
04:44:25 [tags] Q07 +join_bloom_chain.sort_keep.topn_late.wire_pack: first 4409 ms
04:44:25 [tags] Q07: plan differs
04:46:39 [tags] Q08 all off: first 133626 ms
04:46:42 [tags] Q08 +join_bloom_chain.sort_keep.topn_late.wire_pack: first 2524 ms
04:46:42 [tags] Q08: plan differs
04:46:48 [tags] Q09 all off: first 5214 ms
04:46:52 [tags] Q09 +join_bloom_chain.sort_keep.topn_late.wire_pack: first 3871 ms
04:46:52 [tags] Q09: plan differs
04:46:56 [tags] Q10 all off: first 3734 ms
04:47:04 [tags] Q10 +join_bloom_chain.sort_keep.topn_late.wire_pack: first 3831 ms
04:47:04 [tags] Q10: plan differs
04:47:12 [tags] Q11 all off: first 7855 ms
04:47:14 [tags] Q11 +join_bloom_chain.sort_keep.topn_late.wire_pack: first 1521 ms
04:47:15 [tags] Q11: plan differs
04:47:18 [tags] Q12 all off: first 3502 ms
04:47:20 [tags] Q12 +join_bloom_chain.sort_keep.topn_late.wire_pack: first 1149 ms
04:47:20 [tags] Q12: plan differs
04:47:23 [tags] Q13 all off: first 2497 ms
04:47:25 [tags] Q13 +join_bloom_chain.sort_keep.topn_late.wire_pack: first 1565 ms
04:47:25 [tags] Q13: plan differs
04:47:28 [tags] Q14 all off: first 1988 ms
04:47:29 [tags] Q14 +join_bloom_chain.sort_keep.topn_late.wire_pack: first 1087 ms
04:47:30 [tags] Q14: plan differs
04:47:32 [tags] Q15 all off: first 2148 ms
04:47:34 [tags] Q15 +join_bloom_chain.sort_keep.topn_late.wire_pack: first 1289 ms
04:47:34 [tags] Q15: plan differs
04:47:39 [tags] Q16 all off: first 3279 ms
04:47:44 [tags] Q16 +join_bloom_chain.sort_keep.topn_late.wire_pack: first 2639 ms
04:47:44 [tags] Q16: plan differs
04:47:58 [tags] Q17 all off: first 14067 ms NOT AS DUCKDB (row count 2, expected 1)  Error: Socket unexpectedly closed while trying to read the next message from the client. Retrying command...   SE Shell could not connect to the SE node with URL: jdbc:se://172.31.39.75:9123?continueBatchOnError=true Please check if SE node is running at the address mentioned.
04:47:58 [tags] a node died on Q17 all off
04:47:58 [tags] Traceback (most recent call last):
04:47:58 [tags]   File "/data/tpch/repo/tests/tpch_sf1_correctness/aws/tag_ab.py", line 392, in <module>
04:47:58 [tags]     sys.exit(main())
04:47:58 [tags]              ^^^^^^
04:47:58 [tags]   File "/data/tpch/repo/tests/tpch_sf1_correctness/aws/tag_ab.py", line 305, in main
04:47:58 [tags]     save()
04:47:58 [tags]   File "/data/tpch/repo/tests/tpch_sf1_correctness/aws/tag_ab.py", line 232, in save
04:47:58 [tags]     text = report(r, cfgs)
04:47:58 [tags]            ^^^^^^^^^^^^^^^
04:47:58 [tags]   File "/data/tpch/repo/tests/tpch_sf1_correctness/aws/tag_ab.py", line 128, in report
04:47:58 [tags]     best = [d['cfg'][i].get('best_ms') for i in range(len(lab))]
04:47:58 [tags]             ~~~~~~~~^^^
04:47:58 [tags] IndexError: list index out of range
04:47:59 [tags] done in 501 s tag_ab exit 1
04:47:59 [tags] DONE (tag_ab exit 1)

04:46:40 mem_used_gb=128 shm_used=72G load=8.51 disk_used=112G rapidsse_rss_gb=122.5 node2: mem_used_gb=125 load=6.71
04:47:10 mem_used_gb=135 shm_used=76G load=13.24 disk_used=112G rapidsse_rss_gb=128.9 node2: mem_used_gb=132 load=10.91
04:47:41 mem_used_gb=145 shm_used=78G load=11.38 disk_used=112G rapidsse_rss_gb=138.6 node2: mem_used_gb=143 load=12.01
```
