# TPC-H SF100 correctness: 19/22 PASS

| | |
|---|---|
| Commit | `a5faf4aff55fe1d724e210f9c856830dac693829` |
| Run | 2026-12-05 06:55:50 UTC, 1 round(s) |
| Engine | RapidsSE `bin/rapidsse`, 2 node(s), 24 partitions and 48 threads each |
| Data | TPC-H scale factor 100, dbgen (dbgen/ of this repository) |
| Load | RapidsSE 79.2 s (create, load and index of all tables); reference 35.4 s |
| Reference | DuckDB 2.0.1 |
| Numeric tolerance | 0.01 on decimal columns; everything else exact |
| Client overhead | about 491 ms of every time below is the JDBC client starting |

| Query | Parser | Binder | Logical plan | Optimizer | Physical plan | Runtime | Result | Time ms | Failure class | Final status | Fixed by |
|---|---|---|---|---|---|---|---|---:|---|---|---|
| Q01 | PASS | PASS | PASS | PASS | PASS | PASS | FAIL | 1752 | WRONG_RESULT | **WRONG_RESULT** | PR #19 |
| Q02 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 2642 |  | **PASS** | PR #9 |
| Q03 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 3168 |  | **PASS** |  |
| Q04 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1282 |  | **PASS** |  |
| Q05 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 2141 |  | **PASS** |  |
| Q06 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 761 |  | **PASS** |  |
| Q07 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 2982 |  | **PASS** |  |
| Q08 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 3761 |  | **PASS** |  |
| Q09 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 53002 |  | **PASS** |  |
| Q10 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 20867 |  | **PASS** |  |
| Q11 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1692 |  | **PASS** |  |
| Q12 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 2430 |  | **PASS** |  |
| Q13 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1885 |  | **PASS** |  |
| Q14 | PASS | PASS | PASS | PASS | PASS | PASS | FAIL | 1392 | WRONG_RESULT | **WRONG_RESULT** |  |
| Q15 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 2166 |  | **PASS** | PR #21 |
| Q16 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 3479 |  | **PASS** | PR #20 |
| Q17 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1244 |  | **PASS** |  |
| Q18 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 2799 |  | **PASS** | PR #18 |
| Q19 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1510 |  | **PASS** |  |
| Q20 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 2913 |  | **PASS** | PR #11, #12, #13, #15 |
| Q21 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 2947 |  | **PASS** | PR #16 |
| Q22 | PASS | PASS | PASS | PASS | PASS | PASS | FAIL | 981 | WRONG_RESULT | **WRONG_RESULT** | PR #16 |

## Remaining blockers

- **Q01** WRONG_RESULT: row 1 is not in the reference: ['A', 'F', '3775127758.00', '5660776097194.45', '5377736398183.937', '5592847429515.971']
- **Q14** WRONG_RESULT: row 1 is not in the reference: ['-9.8528']
- **Q22** WRONG_RESULT: row 5 is not in the reference: ['29', '91123', '683678024.88']

## Time against DuckDB on the same machine

RapidsSE: time in the engine, best of 3 runs of the last round, from the start of the SQL compiler to the end of the job (the /phaseTimes marks; the JDBC client and the printing of the rows are left out); the compiled code comes from the cache. Wall: one run as the JDBC client sees it, minus the client overhead (491 ms). DuckDB 2.0.1: best of three executions in process, 48 threads. RapidsSE built with -O2.

| Query | RapidsSE ms | Wall ms | DuckDB ms | RapidsSE / DuckDB |
|---|---:|---:|---:|---:|
| Q01 | 1214 | 1261 | 708 | 1.7 |
| Q02 | 1929 | 2151 | 77 | 25.1 |
| Q03 | 2727 | 2677 | 537 | 5.1 |
| Q04 | 802 | 791 | 297 | 2.7 |
| Q05 | 1643 | 1650 | 397 | 4.1 |
| Q06 | 281 | 270 | 191 | 1.5 |
| Q07 | 2348 | 2491 | 405 | 5.8 |
| Q08 | 3201 | 3270 | 311 | 10.3 |
| Q09 | 52376 | 52511 | 1728 | 30.3 |
| Q10 | 19837 | 20376 | 686 | 28.9 |
| Q11 | 1097 | 1201 | 64 | 17.2 |
| Q12 | 1917 | 1939 | 334 | 5.7 |
| Q13 | 1389 | 1394 | 1201 | 1.2 |
| Q14 | 909 | 901 | 310 | 2.9 |
| Q15 | 1730 | 1675 | 244 | 7.1 |
| Q16 | 2124 | 2988 | 358 | 5.9 |
| Q17 | 563 | 753 | 257 | 2.2 |
| Q18 | 2223 | 2308 | 1738 | 1.3 |
| Q19 | 1037 | 1019 | 327 | 3.2 |
| Q20 | 1995 | 2422 | 279 | 7.2 |
| Q21 | 2357 | 2456 | 862 | 2.7 |
| Q22 | 473 | 490 | 241 | 2.0 |
| **Total** | **104172** | | **11551** | **9.0** |

## RapidsSE phases and first runs

Phases of the best RapidsSE run, ms: SQL compiler, run-time optimiser, C compile (0 when the code comes from the cache), execution, the rest of the job. First: the engine time of the first timed run, which follows one earlier run of the query (that one decodes the columns it reads into the column cache; its time as the client sees it is in the Wall column above). DuckDB first: its first execution after its load.

| Query | SQL | Optimise | C compile | Execute | Other | First | Runs | DuckDB first |
|---|---:|---:|---:|---:|---:|---:|---|---:|
| Q01 | 2 | 0 | 0 | 1202 | 10 | 1258 | 1258 1214 1254 | 744 |
| Q02 | 2 | 1 | 1 | 1872 | 52 | 2132 | 2132 1929 1957 | 117 |
| Q03 | 2 | 0 | 0 | 2708 | 17 | 2752 | 2752 2731 2727 | 536 |
| Q04 | 2 | 0 | 0 | 779 | 21 | 891 | 891 802 845 | 294 |
| Q05 | 2 | 0 | 1 | 1611 | 28 | 1722 | 1722 1643 1663 | 411 |
| Q06 | 2 | 0 | 0 | 266 | 13 | 333 | 333 281 318 | 192 |
| Q07 | 2 | 1 | 1 | 2290 | 54 | 2437 | 2437 2348 2356 | 412 |
| Q08 | 2 | 1 | 1 | 3160 | 38 | 3328 | 3328 3201 3241 | 318 |
| Q09 | 44 | 47 | 1 | 52252 | 32 | 52376 | 52376 52480 53284 | 1726 |
| Q10 | 43 | 45 | 1 | 19720 | 29 | 19837 | 19837 20101 19910 | 715 |
| Q11 | 2 | 0 | 0 | 1035 | 59 | 1136 | 1136 1097 1188 | 72 |
| Q12 | 2 | 0 | 0 | 1902 | 12 | 1960 | 1960 1917 1936 | 335 |
| Q13 | 2 | 0 | 0 | 1372 | 14 | 1452 | 1452 1431 1389 | 1240 |
| Q14 | 2 | 0 | 0 | 890 | 17 | 951 | 951 911 909 | 320 |
| Q15 | 2 | 0 | 0 | 1709 | 18 | 1746 | 1746 1792 1730 | 254 |
| Q16 | 2 | 0 | 0 | 2096 | 25 | 2160 | 2160 2157 2124 | 386 |
| Q17 | 2 | 1 | 1 | 528 | 33 | 646 | 646 563 565 | 261 |
| Q18 | 2 | 0 | 0 | 2192 | 29 | 2305 | 2305 2250 2223 | 1767 |
| Q19 | 2 | 0 | 0 | 1012 | 23 | 1132 | 1132 1038 1037 | 334 |
| Q20 | 2 | 1 | 1 | 1945 | 46 | 2066 | 2066 2002 1995 | 294 |
| Q21 | 2 | 1 | 1 | 2313 | 41 | 2505 | 2505 2357 2411 | 883 |
| Q22 | 2 | 0 | 0 | 437 | 34 | 529 | 529 499 473 | 251 |

First statement on each table after the load (count(*)), s: region 0.6, nation 0.6, supplier 0.6, customer 0.7, part 0.7, partsupp 1.1, orders 2.1, lineitem 9.0.

## Load, by table and step

RapidsSE indexes: **before** (TPCH_SE_LOAD_INDEXES). Every statement of schema.sql in its own client call, seconds, the client start-up (0.46 s, a trivial statement) taken off each. DuckDB: create and insert from the same .tbl file, no index.

| Table | Create table | Create index | Load | compactidx | RapidsSE total | DuckDB | RapidsSE / DuckDB |
|---|---:|---:|---:|---:|---:|---:|---:|
| region | 0.01 | 0.02 | 0.03 | 0.00 | 0.06 | 0.01 | 11.6 |
| nation | 0.00 | 0.01 | 0.07 | 0.01 | 0.09 | 0.00 | 30.7 |
| supplier | 0.00 | 0.00 | 0.78 | 0.01 | 0.78 | 0.31 | 2.5 |
| customer | 0.01 | 0.03 | 2.57 | 0.00 | 2.61 | 2.26 | 1.2 |
| part | 0.00 | 0.00 | 2.68 | 0.00 | 2.68 | 1.59 | 1.7 |
| partsupp | 0.00 | 0.05 | 8.80 | 0.00 | 8.85 | 2.34 | 3.8 |
| orders | 0.00 | 0.00 | 14.63 | 0.01 | 14.64 | 4.79 | 3.1 |
| lineitem | 0.00 | 0.00 | 49.48 | 0.00 | 49.48 | 24.06 | 2.1 |
| **All** | 0.02 | 0.12 | 79.02 | 0.03 | 79.19 | 35.36 | 2.2 |

Stage columns: Parser, Binder and Logical plan come from `EXPLAIN` (SQL compiler); Optimizer and Physical plan from the optimised pipeline of the run-time optimiser; Runtime from the execution; Result from the comparison with the reference. Plans, logs and rows of every query are next to this file.

## RapidsSE: main against lazy-cluster on the same machine(s)

2 nodes. Scale factor 100. Each build loaded the data and ran the queries itself, one build after the other.

| | main | lazy-cluster | change |
|---|---:|---:|---:|
| Load, s | 233.6 | 0.2 | -100% |
| First count(*) of region after the load, s | 0.6 | 0.3 | -44% |
| First count(*) of nation after the load, s | 0.6 | 0.3 | -43% |
| First count(*) of supplier after the load, s | 0.6 | 0.3 | -44% |
| First count(*) of customer after the load, s | 0.7 | 0.3 | -51% |
| First count(*) of part after the load, s | 0.7 | 0.3 | -51% |
| First count(*) of partsupp after the load, s | 1.0 | 0.3 | -67% |
| First count(*) of orders after the load, s | 2.0 | 0.3 | -84% |
| First count(*) of lineitem after the load, s | 8.7 | 0.3 | -96% |

| Query | main first, ms | lazy-cluster first, ms | change | main best, ms | lazy-cluster best, ms | change |
|---|---:|---:|---:|---:|---:|---:|
| Q01 | 7787 | 325 | -96% | 1251 | - |  |
| Q02 | 5808 | - |  | 1957 | - |  |
| Q03 | 12531 | - |  | 2665 | - |  |
| Q04 | 4924 | - |  | 790 | - |  |
| Q05 | 6273 | - |  | 1654 | - |  |
| Q06 | 1271 | - |  | 282 | - |  |
| Q07 | 9954 | - |  | 2359 | - |  |
| Q08 | 5121 | - |  | 3183 | - |  |
| Q09 | 59977 | - |  | 54616 | - |  |
| Q10 | 22737 | - |  | 20459 | - |  |
| Q11 | 2369 | - |  | 1292 | - |  |
| Q12 | 7641 | - |  | 2008 | - |  |
| Q13 | 2414 | - |  | 1430 | - |  |
| Q14 | 2223 | - |  | 907 | - |  |
| Q15 | 3258 | - |  | 1886 | - |  |
| Q16 | 4123 | - |  | 2149 | - |  |
| Q17 | 67659 | - |  | 683 | - |  |
| Q18 | 3830 | - |  | 2484 | - |  |
| Q19 | 2566 | - |  | 1107 | - |  |
| Q20 | 4385 | - |  | 2089 | - |  |
| Q21 | 70449 | - |  | 2578 | - |  |
| Q22 | 1869 | - |  | 479 | - |  |
| **Total** (queries timed on both) | **0** | **0** | **** | **0** | **0** | **** |

First: the first run of the query after the load as the client sees it (it includes the client, about half a second, the decoding of the columns it reads into the cache and the compile of its code). Best: the best of the timed runs, time in the engine.
