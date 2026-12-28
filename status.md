# TPC-H SF100 on 2 x r6a.8xlarge, run 52310717757 (starrocks-compare-1228 against starrocks)

Elapsed 31 min, updated 2026-12-28 14:34:36 UTC

```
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
14:21:47 [run]   Q17 EXECUTED           671 ms  
14:22:03 [run]   Q18 EXECUTED           945 ms  
14:22:16 [run]   Q19 EXECUTED           872 ms  
14:22:36 [run]   Q20 EXECUTED          1678 ms  
14:22:59 [run]   Q21 EXECUTED          1163 ms  
14:23:11 [run]   Q22 EXECUTED           682 ms  
14:23:58 [run]    round 1: 22/22 PASS
14:23:58 [run] report: tests/tpch_sf1_correctness/reports/20261228-141242_9d70fa3907
14:23:59 [run] done in 823 s run_all exit 0
14:23:59 [starrocks] begin StarRocks on 2 machine(s), the same .tbl files (aws/starrocks_run.sh)
14:25:42 [starrocks] 14:25:42 starrocks: release 4.0.8 here in 97 s, java openjdk version "17.0.21.1" 2026-11-17
14:25:51 [starrocks] 
14:25:51 [starrocks] Running kernel seems to be up-to-date.
14:25:51 [starrocks] 
14:25:51 [starrocks] Restarting services...
14:25:51 [starrocks] 
14:25:51 [starrocks] Service restarts being deferred:
14:25:51 [starrocks]  /etc/needrestart/restart.d/dbus.service
14:25:51 [starrocks]  systemctl restart getty@tty1.service
14:25:51 [starrocks]  systemctl restart networkd-dispatcher.service
14:25:51 [starrocks]  systemctl restart serial-getty@ttyS0.service
14:25:51 [starrocks]  systemctl restart systemd-logind.service
14:25:51 [starrocks]  systemctl restart unattended-upgrades.service
14:25:51 [starrocks] 
14:25:51 [starrocks] No containers need to be restarted.
14:25:51 [starrocks] 
14:25:51 [starrocks] No user sessions are running outdated binaries.
14:25:51 [starrocks] 
14:25:51 [starrocks] No VM guests are running outdated hypervisor (qemu) binaries on this host.
14:26:01 [starrocks] 14:26:01 starrocks: cluster up in 19 s: frontend 172.31.32.186, backends 172.31.32.186 172.31.36.249
14:26:01 [starrocks] 14:26:01 tables: 8 created, lineitem and orders in 96 buckets
14:26:02 [starrocks] 14:26:02 load: region 5 rows in 0.3 s (1 streams)
14:26:02 [starrocks] 14:26:02 load: nation 25 rows in 0.1 s (1 streams)
14:26:03 [starrocks] 14:26:03 load: supplier 1000000 rows in 0.9 s (1 streams)
14:26:09 [starrocks] 14:26:09 load: customer 15000000 rows in 6.5 s (8 streams)
14:26:14 [starrocks] 14:26:14 load: part 20000000 rows in 4.7 s (8 streams)
14:26:28 [starrocks] 14:26:28 load: partsupp 80000000 rows in 13.9 s (8 streams)
14:27:02 [starrocks] 14:27:02 load: orders 150000000 rows in 34.3 s (8 streams)
14:29:04 [starrocks] 14:29:04 load: lineitem 600037902 rows in 121.8 s (8 streams)
14:29:04 [starrocks] 14:29:04 count(*) region: 5
14:29:04 [starrocks] 14:29:04 count(*) nation: 25
14:29:04 [starrocks] 14:29:04 count(*) supplier: 1000000
14:29:04 [starrocks] 14:29:04 count(*) customer: 15000000
14:29:04 [starrocks] 14:29:04 count(*) part: 20000000
14:29:04 [starrocks] 14:29:04 count(*) partsupp: 80000000
14:29:04 [starrocks] 14:29:04 count(*) orders: 150000000
14:29:04 [starrocks] 14:29:04 count(*) lineitem: 600037902
14:29:04 [starrocks] 14:29:04 load: total 182.8 s
14:31:24 [starrocks] 14:31:24 analyze: 139.3 s
14:31:30 [starrocks] 14:31:30 Q01 PASS first 2080 ms, best of three 1270 ms
14:31:30 [starrocks] 14:31:30 Q02 PASS first 310 ms, best of three 118 ms
14:31:32 [starrocks] 14:31:32 Q03 PASS first 553 ms, best of three 315 ms
14:31:33 [starrocks] 14:31:33 Q04 PASS first 547 ms, best of three 253 ms
14:31:36 [starrocks] 14:31:36 Q05 PASS first 681 ms, best of three 569 ms
14:31:36 [starrocks] 14:31:36 Q06 PASS first 59 ms, best of three 49 ms
14:31:38 [starrocks] 14:31:38 Q07 PASS first 591 ms, best of three 547 ms
14:31:40 [starrocks] 14:31:40 Q08 PASS first 592 ms, best of three 488 ms
14:31:47 [starrocks] 14:31:47 Q09 PASS first 1711 ms, best of three 1620 ms
14:31:50 [starrocks] 14:31:50 Q10 PASS first 740 ms, best of three 600 ms
14:31:50 [starrocks] 14:31:50 Q11 PASS first 132 ms, best of three 97 ms
14:31:51 [starrocks] 14:31:51 Q12 PASS first 186 ms, best of three 131 ms
14:31:55 [starrocks] 14:31:55 Q13 PASS first 1196 ms, best of three 1012 ms
14:31:55 [starrocks] 14:31:55 Q14 PASS first 119 ms, best of three 111 ms
14:31:56 [starrocks] 14:31:56 Q15 PASS first 163 ms, best of three 139 ms
14:31:58 [starrocks] 14:31:58 Q16 PASS first 294 ms, best of three 198 ms
14:31:59 [starrocks] 14:31:59 Q17 PASS first 211 ms, best of three 168 ms
14:32:06 [starrocks] 14:32:06 Q18 PASS first 1820 ms, best of three 1771 ms
14:32:07 [starrocks] 14:32:07 Q19 PASS first 351 ms, best of three 182 ms
14:32:08 [starrocks] 14:32:08 Q20 PASS first 226 ms, best of three 167 ms
14:32:12 [starrocks] 14:32:12 Q21 PASS first 957 ms, best of three 784 ms
14:32:12 [starrocks] 14:32:12 Q22 PASS first 237 ms, best of three 206 ms
14:32:12 [starrocks] 14:32:12 StarRocks 4.0.8-2090bfc: 22/22 rows as the reference, total of the best 10793 ms
14:32:12 [starrocks] 14:32:12 three engines: DuckDB 13355 ms, RapidsSE 9244 ms, StarRocks 10793 ms
14:32:20 [starrocks] 14:32:20 starrocks: DONE
14:32:20 [starrocks] done in 501 s three engines in the report
14:32:20 [starrocks] DONE (run_all exit 0; exit 1 means not every query passed)

14:30:51 mem_used_gb=5 shm_used=0 load=3.02 disk_used=146G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=3.04
14:31:21 mem_used_gb=5 shm_used=0 load=2.39 disk_used=148G rapidsse_rss_gb=0.0 node2: mem_used_gb=3 load=2.35
14:31:52 mem_used_gb=34 shm_used=0 load=14.17 disk_used=148G rapidsse_rss_gb=0.0 node2: mem_used_gb=32 load=9.11
```
