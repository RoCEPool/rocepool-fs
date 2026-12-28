# TPC-H SF100 correctness: 22/22 PASS

| | |
|---|---|
| Commit | `9d70fa39074a5216f5d4cc685c606b1b3a66434f` |
| Run | 2026-12-28 14:12:42 UTC, 1 round(s) |
| Engine | RapidsSE `bin/rapidsse`, 2 node(s), 16 partitions and 32 threads each |
| Data | TPC-H scale factor 100, dbgen (dbgen/ of this repository) |
| Load | RapidsSE 116.2 s (create, load and index of all tables); reference 49.6 s |
| Reference | DuckDB 2.0.1 |
| Numeric tolerance | 0.01 on decimal columns; everything else exact |
| Client overhead | about 495 ms of every time below is the JDBC client starting |

| Query | Parser | Binder | Logical plan | Optimizer | Physical plan | Runtime | Result | Time ms | Failure class | Final status | Fixed by |
|---|---|---|---|---|---|---|---|---:|---|---|---|
| Q01 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1107 |  | **PASS** | PR #19 |
| Q02 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 772 |  | **PASS** | PR #9 |
| Q03 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1033 |  | **PASS** |  |
| Q04 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 660 |  | **PASS** |  |
| Q05 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1075 |  | **PASS** |  |
| Q06 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 701 |  | **PASS** |  |
| Q07 | PASS | PASS | PASS | NOT_RUN | NOT_RUN | PASS | PASS | 3069 |  | **PASS** |  |
| Q08 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 914 |  | **PASS** |  |
| Q09 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1762 |  | **PASS** |  |
| Q10 | PASS | PASS | PASS | NOT_RUN | NOT_RUN | PASS | PASS | 1112 |  | **PASS** |  |
| Q11 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 684 |  | **PASS** |  |
| Q12 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 738 |  | **PASS** |  |
| Q13 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1223 |  | **PASS** |  |
| Q14 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 826 |  | **PASS** |  |
| Q15 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 883 |  | **PASS** | PR #21 |
| Q16 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 2249 |  | **PASS** | PR #20 |
| Q17 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 671 |  | **PASS** |  |
| Q18 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 945 |  | **PASS** | PR #18 |
| Q19 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 872 |  | **PASS** |  |
| Q20 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1678 |  | **PASS** | PR #11, #12, #13, #15 |
| Q21 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 1163 |  | **PASS** | PR #16 |
| Q22 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | 682 |  | **PASS** | PR #16 |

## Remaining blockers

None.

## Time against DuckDB on the same machine

RapidsSE: time in the engine, best of 3 runs of the last round, from the start of the SQL compiler to the end of the job (the /phaseTimes marks; the JDBC client and the printing of the rows are left out); the compiled code comes from the cache. Wall: one run as the JDBC client sees it, minus the client overhead (495 ms). DuckDB 2.0.1: best of three executions in process, 32 threads. RapidsSE built with -O2.

| Query | RapidsSE ms | Wall ms | DuckDB ms | RapidsSE / DuckDB |
|---|---:|---:|---:|---:|
| Q01 | 619 | 612 | 1059 | 0.6 |
| Q02 | 163 | 277 | 115 | 1.4 |
| Q03 | 490 | 538 | 579 | 0.8 |
| Q04 | 192 | 165 | 398 | 0.5 |
| Q05 | 485 | 580 | 458 | 1.1 |
| Q06 | 212 | 206 | 190 | 1.1 |
| Q07 | 662 | 2574 | 460 | 1.4 |
| Q08 | 304 | 419 | 402 | 0.8 |
| Q09 | 1158 | 1267 | 1848 | 0.6 |
| Q10 | 534 | 617 | 909 | 0.6 |
| Q11 | 199 | 189 | 66 | 3.0 |
| Q12 | 260 | 243 | 396 | 0.7 |
| Q13 | 709 | 728 | 1267 | 0.6 |
| Q14 | 329 | 331 | 341 | 1.0 |
| Q15 | 375 | 388 | 294 | 1.3 |
| Q16 | 590 | 1754 | 368 | 1.6 |
| Q17 | 155 | 176 | 371 | 0.4 |
| Q18 | 379 | 450 | 1711 | 0.2 |
| Q19 | 360 | 377 | 466 | 0.8 |
| Q20 | 289 | 1183 | 334 | 0.9 |
| Q21 | 607 | 668 | 1037 | 0.6 |
| Q22 | 173 | 187 | 286 | 0.6 |
| **Total** | **9244** | | **13355** | **0.7** |

## RapidsSE phases and first runs

Phases of the best RapidsSE run, ms: SQL compiler, run-time optimiser, C compile (0 when the code comes from the cache), execution, the rest of the job. First: the engine time of the first timed run, which follows one earlier run of the query (that one decodes the columns it reads into the column cache; its time as the client sees it is in the Wall column above). DuckDB first: its first execution after its load.

| Query | SQL | Optimise | C compile | Execute | Other | First | Runs | DuckDB first |
|---|---:|---:|---:|---:|---:|---:|---|---:|
| Q01 | 1 | 0 | 0 | 610 | 7 | 688 | 688 627 619 | 1393 |
| Q02 | 2 | 2 | 1 | 124 | 35 | 299 | 299 163 270 | 425 |
| Q03 | 2 | 1 | 0 | 466 | 21 | 576 | 576 490 516 | 954 |
| Q04 | 1 | 0 | 0 | 175 | 15 | 238 | 238 194 192 | 584 |
| Q05 | 2 | 0 | 1 | 461 | 22 | 621 | 621 495 485 | 548 |
| Q06 | 2 | 0 | 0 | 200 | 10 | 275 | 275 214 212 | 210 |
| Q07 | 2 | 1 | 1 | 616 | 42 | 2687 | 2687 662 670 | 546 |
| Q08 | 1 | 1 | 1 | 274 | 27 | 420 | 420 304 304 | 443 |
| Q09 | 2 | 1 | 1 | 1134 | 21 | 1288 | 1288 1199 1158 | 1873 |
| Q10 | 2 | 1 | 1 | 493 | 38 | 583 | 583 534 543 | 986 |
| Q11 | 2 | 1 | 1 | 168 | 28 | 264 | 264 199 227 | 97 |
| Q12 | 1 | 0 | 1 | 248 | 10 | 310 | 310 266 260 | 494 |
| Q13 | 1 | 0 | 0 | 694 | 13 | 744 | 744 709 719 | 1374 |
| Q14 | 1 | 0 | 0 | 310 | 16 | 383 | 383 329 378 | 356 |
| Q15 | 1 | 0 | 0 | 356 | 16 | 434 | 434 375 376 | 277 |
| Q16 | 2 | 0 | 0 | 565 | 23 | 673 | 673 590 620 | 401 |
| Q17 | 1 | 0 | 1 | 129 | 24 | 244 | 244 156 155 | 368 |
| Q18 | 2 | 1 | 0 | 352 | 24 | 443 | 443 379 384 | 1775 |
| Q19 | 1 | 0 | 0 | 341 | 17 | 413 | 413 360 364 | 612 |
| Q20 | 2 | 1 | 1 | 253 | 32 | 422 | 422 289 319 | 380 |
| Q21 | 2 | 1 | 1 | 570 | 33 | 714 | 714 643 607 | 1076 |
| Q22 | 2 | 0 | 0 | 145 | 26 | 229 | 229 187 173 | 292 |

First statement on each table after the load (count(*)), s: region 0.6, nation 0.6, supplier 0.6, customer 1.0, part 1.1, partsupp 2.3, orders 4.3, lineitem 17.7.

## Load, by table and step

RapidsSE indexes: **before** (TPCH_SE_LOAD_INDEXES). Every statement of schema.sql in its own client call, seconds, the client start-up (0.47 s, a trivial statement) taken off each. DuckDB: create and insert from the same .tbl file, no index.

| Table | Create table | Create index | Load | compactidx | RapidsSE total | DuckDB | RapidsSE / DuckDB |
|---|---:|---:|---:|---:|---:|---:|---:|
| region | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.01 | 0.0 |
| nation | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.0 |
| supplier | 0.00 | 0.00 | 0.32 | 0.00 | 0.32 | 0.31 | 1.0 |
| customer | 0.00 | 0.00 | 2.34 | 0.00 | 2.34 | 1.68 | 1.4 |
| part | 0.00 | 0.00 | 2.48 | 0.00 | 2.48 | 2.55 | 1.0 |
| partsupp | 0.00 | 0.00 | 8.02 | 0.00 | 8.02 | 2.79 | 2.9 |
| orders | 0.00 | 0.00 | 14.37 | 0.00 | 14.37 | 7.17 | 2.0 |
| orders_by_o_orderkey | 0.00 | 0.00 | 14.59 | 0.00 | 14.59 | - | - |
| lineitem | 0.00 | 0.00 | 74.07 | 0.00 | 74.08 | 35.15 | 2.1 |
| **All** | 0.00 | 0.00 | 116.19 | 0.00 | 116.19 | 49.65 | 2.3 |

Stage columns: Parser, Binder and Logical plan come from `EXPLAIN` (SQL compiler); Optimizer and Physical plan from the optimised pipeline of the run-time optimiser; Runtime from the execution; Result from the comparison with the reference. Plans, logs and rows of every query are next to this file.

## DuckDB, RapidsSE and StarRocks on the same data and machines

Milliseconds, the best run of each query. DuckDB on one machine; RapidsSE and StarRocks (4.0.8-2090bfc) on all the machines of the run.

| Query | DuckDB | RapidsSE | StarRocks | RapidsSE / DuckDB | RapidsSE / StarRocks | StarRocks rows |
|---|---:|---:|---:|---:|---:|---|
| Q01 | 1059 | 619 | 1270 | 0.58 | 0.49 | same |
| Q02 | 115 | 163 | 118 | 1.42 | 1.39 | same |
| Q03 | 579 | 490 | 315 | 0.85 | 1.55 | same |
| Q04 | 398 | 192 | 253 | 0.48 | 0.76 | same |
| Q05 | 458 | 485 | 569 | 1.06 | 0.85 | same |
| Q06 | 190 | 212 | 49 | 1.12 | 4.31 | same |
| Q07 | 460 | 662 | 547 | 1.44 | 1.21 | same |
| Q08 | 402 | 304 | 488 | 0.76 | 0.62 | same |
| Q09 | 1848 | 1158 | 1620 | 0.63 | 0.71 | same |
| Q10 | 909 | 534 | 600 | 0.59 | 0.89 | same |
| Q11 | 66 | 199 | 97 | 3.02 | 2.05 | same |
| Q12 | 396 | 260 | 131 | 0.66 | 1.98 | same |
| Q13 | 1267 | 709 | 1012 | 0.56 | 0.70 | same |
| Q14 | 341 | 329 | 111 | 0.96 | 2.96 | same |
| Q15 | 294 | 375 | 139 | 1.27 | 2.70 | same |
| Q16 | 368 | 590 | 198 | 1.60 | 2.98 | same |
| Q17 | 371 | 155 | 168 | 0.42 | 0.92 | same |
| Q18 | 1711 | 379 | 1771 | 0.22 | 0.21 | same |
| Q19 | 466 | 360 | 182 | 0.77 | 1.98 | same |
| Q20 | 334 | 289 | 167 | 0.87 | 1.73 | same |
| Q21 | 1037 | 607 | 784 | 0.59 | 0.77 | same |
| Q22 | 286 | 173 | 206 | 0.60 | 0.84 | same |
| **Total** | **13355** | **9244** | **10793** | **0.69** | **0.86** | |
