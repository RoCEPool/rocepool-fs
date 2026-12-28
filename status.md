# TPC-H SF100 on 2 x r6a.8xlarge, run 52310717757 (starrocks-compare-1228 against starrocks)

Elapsed 25 min, updated 2026-12-28 14:29:23 UTC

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

14:28:19 mem_used_gb=38 shm_used=0 load=11.19 disk_used=132G rapidsse_rss_gb=0.0 node2: mem_used_gb=36 load=9.43
14:28:49 mem_used_gb=17 shm_used=0 load=8.14 disk_used=136G rapidsse_rss_gb=0.0 node2: mem_used_gb=15 load=7.06
14:29:20 mem_used_gb=5 shm_used=0 load=6.25 disk_used=141G rapidsse_rss_gb=0.0 node2: mem_used_gb=4 load=5.26
```
