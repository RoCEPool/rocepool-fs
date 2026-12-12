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
