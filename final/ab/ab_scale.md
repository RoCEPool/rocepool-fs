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
