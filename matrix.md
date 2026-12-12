# TPC-H SF100 correctness: 22/22 PASS

| | |
|---|---|
| Commit | `195e9ad7dee10a9afcda1aae69f3910b5c9dc823` |
| Run | 2026-12-12 13:43:47 UTC, 1 round(s) |
| Engine | RapidsSE `bin/rapidsse`, 2 node(s), 24 partitions and 48 threads each |
| Data | TPC-H scale factor 100, dbgen (dbgen/ of this repository) |
| Load | RapidsSE 79.8 s (create, load and index of all tables); reference 36.3 s |
| Reference | DuckDB 2.0.1 |
| Numeric tolerance | 0.01 on decimal columns; everything else exact |
| Client overhead | about 449 ms of every time below is the JDBC client starting |

| Query | Parser | Binder | Logical plan | Optimizer | Physical plan | Runtime | Result | Time ms | Failure class | Final status | Fixed by |
|---|---|---|---|---|---|---|---|---:|---|---|---|
| Q01 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 2208 |  | **PASS** | PR #19 |
| Q02 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1647 |  | **PASS** | PR #9 |
| Q03 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1255 |  | **PASS** |  |
| Q04 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 907 |  | **PASS** |  |
| Q05 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1557 |  | **PASS** |  |
| Q06 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 758 |  | **PASS** |  |
| Q07 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1941 |  | **PASS** |  |
| Q08 | PASS | PASS | PASS | NOT_RUN | NOT_RUN | PASS | PASS | 3507 |  | **PASS** |  |
| Q09 | PASS | PASS | PASS | NOT_RUN | NOT_RUN | PASS | PASS | 8732 |  | **PASS** |  |
| Q10 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1881 |  | **PASS** |  |
| Q11 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1663 |  | **PASS** |  |
| Q12 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 2333 |  | **PASS** |  |
| Q13 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1819 |  | **PASS** |  |
| Q14 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1032 |  | **PASS** |  |
| Q15 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 2284 |  | **PASS** | PR #21 |
| Q16 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 3243 |  | **PASS** | PR #20 |
| Q17 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1118 |  | **PASS** |  |
| Q18 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 2494 |  | **PASS** | PR #18 |
| Q19 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1541 |  | **PASS** |  |
| Q20 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 2268 |  | **PASS** | PR #11, #12, #13, #15 |
| Q21 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 2656 |  | **PASS** | PR #16 |
| Q22 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1009 |  | **PASS** | PR #16 |

## Remaining blockers

None.

## Time against DuckDB on the same machine

RapidsSE: time in the engine, best of 3 runs of the last round, from the start of the SQL compiler to the end of the job (the /phaseTimes marks; the JDBC client and the printing of the rows are left out); the compiled code comes from the cache. Wall: one run as the JDBC client sees it, minus the client overhead (449 ms). DuckDB 2.0.1: best of three executions in process, 48 threads. RapidsSE built with -O2.

| Query | RapidsSE ms | Wall ms | DuckDB ms | RapidsSE / DuckDB |
|---|---:|---:|---:|---:|
| Q01 | 1709 | 1759 | 689 | 2.5 |
| Q02 | 1049 | 1198 | 77 | 13.7 |
| Q03 | 750 | 806 | 519 | 1.4 |
| Q04 | 416 | 458 | 292 | 1.4 |
| Q05 | 1031 | 1108 | 365 | 2.8 |
| Q06 | 287 | 309 | 189 | 1.5 |
| Q07 | 1391 | 1492 | 417 | 3.3 |
| Q08 | 1225 | 3058 | 314 | 3.9 |
| Q09 | 6679 | 8283 | 1696 | 3.9 |
| Q10 | 1421 | 1432 | 690 | 2.1 |
| Q11 | 1178 | 1214 | 65 | 18.1 |
| Q12 | 1867 | 1884 | 325 | 5.7 |
| Q13 | 1356 | 1370 | 1206 | 1.1 |
| Q14 | 540 | 583 | 306 | 1.8 |
| Q15 | 1738 | 1835 | 246 | 7.1 |
| Q16 | 1936 | 2794 | 357 | 5.4 |
| Q17 | 574 | 669 | 273 | 2.1 |
| Q18 | 1948 | 2045 | 1758 | 1.1 |
| Q19 | 1037 | 1092 | 325 | 3.2 |
| Q20 | 1397 | 1819 | 278 | 5.0 |
| Q21 | 2126 | 2207 | 853 | 2.5 |
| Q22 | 502 | 560 | 234 | 2.1 |
| **Total** | **32157** | | **11475** | **2.8** |

## RapidsSE phases and first runs

Phases of the best RapidsSE run, ms: SQL compiler, run-time optimiser, C compile (0 when the code comes from the cache), execution, the rest of the job. First: the engine time of the first timed run, which follows one earlier run of the query (that one decodes the columns it reads into the column cache; its time as the client sees it is in the Wall column above). DuckDB first: its first execution after its load.

| Query | SQL | Optimise | C compile | Execute | Other | First | Runs | DuckDB first |
|---|---:|---:|---:|---:|---:|---:|---|---:|
| Q01 | 2 | 0 | 0 | 1698 | 9 | 1770 | 1770 1730 1709 | 720 |
| Q02 | 2 | 2 | 1 | 993 | 51 | 1235 | 1235 1049 1068 | 121 |
| Q03 | 2 | 0 | 0 | 728 | 20 | 878 | 878 763 750 | 576 |
| Q04 | 2 | 1 | 0 | 392 | 20 | 474 | 474 495 416 | 292 |
| Q05 | 2 | 0 | 1 | 998 | 29 | 1140 | 1140 1031 1050 | 408 |
| Q06 | 2 | 0 | 0 | 271 | 14 | 303 | 303 313 287 | 191 |
| Q07 | 2 | 1 | 1 | 1352 | 37 | 1467 | 1467 1391 1393 | 428 |
| Q08 | 2 | 1 | 1 | 1172 | 50 | 3149 | 3149 1225 1273 | 318 |
| Q09 | 2 | 1 | 1 | 6633 | 43 | 8343 | 8343 6879 6679 | 1703 |
| Q10 | 2 | 0 | 1 | 1387 | 32 | 1481 | 1481 1421 1444 | 718 |
| Q11 | 32 | 13 | 0 | 1114 | 19 | 1178 | 1178 1239 1288 | 74 |
| Q12 | 2 | 0 | 0 | 1851 | 14 | 1964 | 1964 1867 1918 | 331 |
| Q13 | 2 | 0 | 0 | 1340 | 13 | 1396 | 1396 1356 1395 | 1218 |
| Q14 | 2 | 0 | 0 | 520 | 18 | 589 | 589 540 547 | 343 |
| Q15 | 2 | 0 | 0 | 1717 | 19 | 1825 | 1825 1813 1738 | 255 |
| Q16 | 2 | 0 | 0 | 1908 | 25 | 1995 | 1995 1972 1936 | 386 |
| Q17 | 2 | 0 | 1 | 537 | 34 | 703 | 703 625 574 | 274 |
| Q18 | 2 | 0 | 0 | 1916 | 29 | 2004 | 2004 1948 2001 | 1787 |
| Q19 | 2 | 0 | 0 | 1012 | 22 | 1124 | 1124 1037 1043 | 353 |
| Q20 | 2 | 1 | 1 | 1347 | 46 | 1539 | 1539 1447 1397 | 287 |
| Q21 | 2 | 1 | 1 | 2081 | 42 | 2136 | 2136 2132 2126 | 860 |
| Q22 | 2 | 0 | 0 | 465 | 34 | 569 | 569 511 502 | 242 |

First statement on each table after the load (count(*)), s: region 0.6, nation 0.6, supplier 0.6, customer 0.7, part 0.7, partsupp 1.0, orders 2.0, lineitem 8.7.

## Load, by table and step

RapidsSE indexes: **before** (TPCH_SE_LOAD_INDEXES). Every statement of schema.sql in its own client call, seconds, the client start-up (0.47 s, a trivial statement) taken off each. DuckDB: create and insert from the same .tbl file, no index.

| Table | Create table | Create index | Load | compactidx | RapidsSE total | DuckDB | RapidsSE / DuckDB |
|---|---:|---:|---:|---:|---:|---:|---:|
| region | 0.00 | 0.05 | 0.00 | 0.00 | 0.05 | 0.01 | 7.8 |
| nation | 0.00 | 0.01 | 0.05 | 0.00 | 0.06 | 0.00 | 20.0 |
| supplier | 0.00 | 0.01 | 0.71 | 0.00 | 0.72 | 0.32 | 2.3 |
| customer | 0.00 | 0.00 | 2.58 | 0.03 | 2.61 | 1.34 | 1.9 |
| part | 0.00 | 0.00 | 2.66 | 0.00 | 2.66 | 1.94 | 1.4 |
| partsupp | 0.00 | 0.02 | 8.87 | 0.00 | 8.89 | 3.32 | 2.7 |
| orders | 0.02 | 0.00 | 15.16 | 0.00 | 15.18 | 5.06 | 3.0 |
| lineitem | 0.00 | 0.00 | 49.66 | 0.00 | 49.66 | 24.35 | 2.0 |
| **All** | 0.02 | 0.09 | 79.69 | 0.03 | 79.83 | 36.33 | 2.2 |

Stage columns: Parser, Binder and Logical plan come from `EXPLAIN` (SQL compiler); Optimizer and Physical plan from the optimised pipeline of the run-time optimiser; Runtime from the execution; Result from the comparison with the reference. Plans, logs and rows of every query are next to this file.

## RapidsSE: main against sf100-check on the same machine(s)

2 nodes. Scale factor 100. Each build loaded the data and ran the queries itself, one build after the other.

| | main | sf100-check | change |
|---|---:|---:|---:|
| Load, s | 80.2 | 0.0 |  |
| First count(*) of region after the load, s | 0.6 | 0.3 | -43% |
| First count(*) of nation after the load, s | 0.6 | 0.3 | -39% |
| First count(*) of supplier after the load, s | 0.6 | 0.3 | -42% |
| First count(*) of customer after the load, s | 0.7 | 0.3 | -53% |
| First count(*) of part after the load, s | 0.7 | 0.3 | -51% |
| First count(*) of partsupp after the load, s | 1.0 | 0.3 | -69% |
| First count(*) of orders after the load, s | 2.0 | 0.3 | -84% |
| First count(*) of lineitem after the load, s | 8.8 | 0.3 | -96% |

| Query | main first, ms | sf100-check first, ms | change | main best, ms | sf100-check best, ms | change |
|---|---:|---:|---:|---:|---:|---:|
| Q01 | 7907 | 322 | -96% | 1207 | - |  |
| Q02 | 6237 | - |  | 2403 | - |  |
| Q03 | 27730 | - |  | 1092 | - |  |
| Q04 | 5206 | - |  | 931 | - |  |
| Q05 | 6204 | - |  | 1719 | - |  |
| Q06 | 1248 | - |  | 304 | - |  |
| Q07 | 3675 | - |  | 1876 | - |  |
| Q08 | 7739 | - |  | 2619 | - |  |
| Q09 | 11844 | - |  | 10224 | - |  |
| Q10 | 4539 | - |  | 2272 | - |  |
| Q11 | 6256 | - |  | 1182 | - |  |
| Q12 | 8182 | - |  | 1915 | - |  |
| Q13 | 2973 | - |  | 1341 | - |  |
| Q14 | 2369 | - |  | 909 | - |  |
| Q15 | 2940 | - |  | 1701 | - |  |
| Q16 | 4018 | - |  | 2245 | - |  |
| Q17 | 61561 | - |  | 716 | - |  |
| Q18 | 3845 | - |  | 2417 | - |  |
| Q19 | 2420 | - |  | 1027 | - |  |
| Q20 | 3991 | - |  | 1900 | - |  |
| Q21 | 60906 | - |  | 3112 | - |  |
| Q22 | 2508 | - |  | 480 | - |  |
| **Total** (queries timed on both) | **0** | **0** | **** | **0** | **0** | **** |

### Stages: handler time summed over the partitions (ms), the five largest of each build

| Query | main stages, ms | main largest | sf100-check stages, ms | sf100-check largest |
|---|---:|---|---:|---|
| Q01 | 43110 | S01 43109 (600037902 rows), S02 1 (192 rows), S03 0 (8 rows), S04 0 (4 rows) | - | - |
| Q02 | 2101 | S01 643 (20000000 rows), S03 385 (318364 rows), S02 275 (79591 rows), S04 164 (318364 rows), S08 121 (47107 rows) | - | - |
| Q03 | 16707 | S03 8610 (14567861 rows), S02 5895 (3000188 rows), S04 1843 (1131041 rows), S01 358 (15000000 rows), S05 1 (480 rows) | - | - |
| Q04 | 15663 | S02 12146 (5733776 rows), S01 2753 (150000000 rows), S03 493 (5257429 rows), S04 269 (5257429 rows), S05 1 (240 rows) | - | - |
| Q05 | 16236 | S05 9907 (4553091 rows), S04 3640 (2999759 rows), S06 2083 (18210128 rows), S03 600 (240 rows), S02 3 (48 rows) | - | - |
| Q06 | 7156 | S01 6979 (600037902 rows), S02 177 (11421368 rows), S03 0 (48 rows), S04 0 (2 rows) | - | - |
| Q07 | 22661 | S04 12413 (11997461 rows), S03 4719 (1200139 rows), S05 3963 (14578165 rows), S06 1105 (14578165 rows), S02 276 (96 rows) | - | - |
| Q08 | 41861 | S05 34730 (9121411 rows), S04 3993 (3001905 rows), R02 2042 (6444384 rows), S03 374 (240 rows), S06 279 (244954 rows) | - | - |
| Q09 | 223496 | S02 140972 (150000000 rows), S01 23600 (150000000 rows), R02 19681 (52223136 rows), S03 16029 (32664145 rows), S06 12448 (32636547 rows) | - | - |
| Q10 | 36074 | S07 12115 (3884218 rows), S02 7803 (5730378 rows), S06 6140 (3884218 rows), S04 3398 (3884218 rows), S05 2443 (3884218 rows) | - | - |
| Q11 | 3641 | S03 2500 (1922160 rows), S05 678 (3016843 rows), S04 451 (3016843 rows), S02 8 (48 rows), S01 3 (1200 rows) | - | - |
| Q12 | 53489 | S02 43712 (149536368 rows), S01 9776 (600037902 rows), S03 0 (96 rows), S04 0 (4 rows) | - | - |
| Q13 | 46588 | S02 45464 (15000000 rows), S01 918 (15000000 rows), S03 207 (15000000 rows), S04 0 (45 rows) | - | - |
| Q14 | 7854 | S01 4648 (600037902 rows), S02 2964 (7484260 rows), S03 241 (7484260 rows), S04 0 (48 rows), S05 0 (2 rows) | - | - |
| Q15 | 13674 | S01 11254 (600037902 rows), S02 2129 (18075464 rows), S03 289 (1999974 rows), S04 1 (48 rows), S05 0 (1 rows) | - | - |
| Q16 | 19697 | S05 5405 (11881344 rows), S03 5247 (12295912 rows), S02 4917 (3073978 rows), S04 1724 (12290066 rows), S01 1266 (20000000 rows) | - | - |
| Q17 | 9373 | S02 4429 (961488 rows), S09 4210 (961488 rows), S01 375 (20000000 rows), S07 222 (961488 rows), S03 106 (600982 rows) | - | - |
| Q18 | 47201 | S01 45970 (600037902 rows), S04 1115 (307104 rows), S06 56 (6398 rows), S05 42 (6398 rows), S09 5 (6398 rows) | - | - |
| Q19 | 26712 | S02 24976 (34529808 rows), S01 1589 (20000000 rows), S03 143 (771252 rows), S04 3 (11319 rows), S05 0 (48 rows) | - | - |
| Q20 | 16786 | S02 8222 (10426656 rows), S05 5739 (28477344 rows), S11 1254 (21480384 rows), S01 485 (20000000 rows), S03 411 (989835 rows) | - | - |
| Q21 | 81892 | S04 37600 (15146702 rows), S03 21961 (1917744 rows), S06 19993 (64583856 rows), S07 1854 (661744 rows), S05 169 (1345497 rows) | - | - |
| Q22 | 2813 | S06 1074 (48 rows), S08 668 (1909662 rows), S01 655 (15000000 rows), S07 240 (1909662 rows), S02 66 (3819172 rows) | - | - |

First: the first run of the query after the load as the client sees it (it includes the client, about half a second, the decoding of the columns it reads into the cache and the compile of its code). Best: the best of the timed runs, time in the engine.
