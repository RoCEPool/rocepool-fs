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
