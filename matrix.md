## Optimiser switches on one build: +join_bloom_chain.sort_keep.topn_late.wire_pack

2 nodes, scale factor 100, 24 partitions per node. Configuration "all off" has every switch off; each next one turns one more on. "First" is the first run of each configuration (with the optimiser trace; the first configuration also decodes the columns into the cache). Only the queries whose plan differs were timed (best of 3, the configurations taking turns).

Load 74.8 s.

| Query | plan differs | all off first, ms | +join_bloom_chain.sort_keep.topn_late.wire_pack first, ms | all off best, ms | +join_bloom_chain.sort_keep.topn_late.wire_pack best, ms | change of the last | rows as "all off" | rows as DuckDB |
|---|---|---:|---:|---:|---:|---:|---|---|
| Q01 | yes | 5377 | 1393 | - | - |  | yes | yes |
| Q02 | yes | 9675 | 5928 | - | - |  | yes | yes |
| Q03 | yes | 11443 | 2205 | - | - |  | yes | yes |
| Q04 | yes | 3650 | 1044 | - | - |  | yes | yes |
| Q05 | yes | 10564 | 2005 | - | - |  | yes | yes |
| Q06 | yes | 1388 | 851 | - | - |  | yes | yes |
| Q07 | yes | 4006 | 4409 | - | - |  | yes | yes |
| Q08 | yes | 133626 | 2524 | - | - |  | yes | yes |
| Q09 | yes | 5214 | 3871 | - | - |  | yes | yes |
| Q10 | yes | 3734 | 3831 | - | - |  | yes | yes |
| Q11 | yes | 7855 | 1521 | - | - |  | yes | yes |
| Q12 | yes | 3502 | 1149 | - | - |  | yes | yes |
| Q13 | yes | 2497 | 1565 | - | - |  | yes | yes |
| Q14 | yes | 1988 | 1087 | - | - |  | yes | yes |
| Q15 | yes | 2148 | 1289 | - | - |  | yes | yes |
| Q16 | yes | 3279 | 2639 | - | - |  | yes | yes |

### Stages of the timed queries: handler time summed over the partitions (ms), rows

#### Q01

Each cell: handler ms summed over the partitions, rows; the most ms of one partition; when the stage ran, ms from the start of the first stage (first call to end of the last call); when its last rows came; the most ms one partition spent at the end of its rows (a hash join probes there).

| Stage | all off | +join_bloom_chain.sort_keep.topn_late.wire_pack |
|---|---:|---:|

Optimiser lines (join filters, repartitioned GROUP BYs):

- all off: repart_gbyagg: GROUP BY 2: not followed by its node and origin merges
- +join_bloom_chain.sort_keep.topn_late.wire_pack: repart_gbyagg: GROUP BY 2: not followed by its node and origin merges

<details><summary>plans</summary>

all off:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      lineitem
  //| Inflate   lineitem
  //| Filter    " type BOOLEAN $11 casttype TIMESTAMP ( -1 -1 ) casttype TIMESTAMP CAST TIMESTAMP '1998-09-02 00:00:00' <= "
  //| Project   "   type VARCHAR ( 1 ) as C0_L_RETURNFLAG $9
  //              , type VARCHAR ( 1 ) as C1_L_LINESTATUS $10
  //              , type DECIMAL ( 15 2 ) as C2_L_QUANTITY $5
  //              , type DECIMAL ( 15 2 ) as C3_L_EXTENDEDPRICE $6
  //              , type DECIMAL ( 15 2 ) as C4_L_DISCOUNT $7
  //              , type DECIMAL ( 15 2 ) as C5_L_TAX $8 "
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 1 ) as C0_L_RETURNFLAG $1
  //              , type VARCHAR ( 1 ) as C1_L_LINESTATUS $2
  //              aggregates
  //                type VARCHAR ( 1 ) as C0_COL0 $K1
  //              , type VARCHAR ( 1 ) as C1_COL1 $K2
  //              , type DECIMAL ( 15 2 ) as C2_COL2 ) $3 sum
  //              , type DECIMAL ( 15 2 ) as C3_COL3 ) $4 sum
  //              , type DECIMAL ( 15 2 ) as C4_COL4 ) $4 1.00 $5 - * sum
  //              , type DECIMAL ( 15 2 ) as C5_COL5 ) $4 1.00 $5 - * 1.00 $6 + * sum
  //              , type INTEGER ( 19 ) as C6_COL6 ) $3 count
  //              , type INTEGER ( 19 ) as C7_COL7 ) $4 count
  //              , type DECIMAL ( 15 2 ) as C8_COL8 ) $5 sum
  //              , type INTEGER ( 19 ) as C9_COL9 ) $5 count
  //              , type INTEGER ( 19 ) as C10_COL10 ) countAll "
    | dynamic
    | next      

  stage S02 on all nodes : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 1 ) $1
  //              , type VARCHAR ( 1 ) $2
  //              aggregates
  //                type VARCHAR ( 1 ) as C0_COL0 $K1
  //              , type VARCHAR ( 1 ) as C1_COL1 $K2
  //              , type DECIMAL ( 15 2 ) as C2_COL2 ) $3 sum
  //              , type DECIMAL ( 15 2 ) as C3_COL3 ) $4 sum
  //              , type DECIMAL ( 15 2 ) as C4_COL4 ) $5 sum
  //              , type DECIMAL ( 15 2 ) as C5_COL5 ) $6 sum
  //              , type INTEGER ( 19 ) as C6_COL6 ) $7 sum
  //              , type INTEGER ( 19 ) as C7_COL7 ) $8 sum
  //              , type DECIMAL ( 15 2 ) as C8_COL8 ) $9 sum
  //              , type INTEGER ( 19 ) as C9_COL9 ) $10 sum
  //              , type INTEGER ( 19 ) as C10_COL10 ) $11 sum "
      dynamic
    | next      

  stage S03 on origin : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 1 ) $1
  //              , type VARCHAR ( 1 ) $2
  //              aggregates
  //                type VARCHAR ( 1 ) as C0_COL0 $K1
  //              , type VARCHAR ( 1 ) as C1_COL1 $K2
  //              , type DECIMAL ( 15 2 ) as C2_sum_qty ) $3 sum
  //              , type DECIMAL ( 15 2 ) as C3_sum_base_price ) $4 sum
  //              , type DECIMAL ( 15 2 ) as C4_sum_disc_price ) $5 sum
  //              , type DECIMAL ( 15 2 ) as C5_sum_charge ) $6 sum
  //              , type INTEGER ( 19 ) as C6_count_order ) $11 sum
  //              , type INTEGER ( 19 ) as C7_COL7 ) $7 sum
  //              , type INTEGER ( 19 ) as C8_COL8 ) $8 sum
  //              , type INTEGER ( 19 ) as C9_COL9 ) $10 sum
  //              , type DECIMAL ( 15 2 ) as C10_COL10 ) $9 sum "
      dynamic
    | next      

  stage S04 on origin : 
  //  PdsRow    
  //| Project   "   type VARCHAR ( 1 ) as C0_l_returnflag $1
  //              , type VARCHAR ( 1 ) as C1_l_linestatus $2
  //              , type DECIMAL ( 15 2 ) as C2_sum_qty $3
  //              , type DECIMAL ( 15 2 ) as C3_sum_base_price $4
  //              , type DECIMAL ( 15 2 ) as C4_sum_disc_price $5

End of optimised pipeline
```
+join_bloom_chain.sort_keep.topn_late.wire_pack:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      lineitem
  //| Inflate   lineitem
  //| Filter    " type BOOLEAN $11 casttype TIMESTAMP ( -1 -1 ) casttype TIMESTAMP CAST TIMESTAMP '1998-09-02 00:00:00' <= "
  //| Project   "   type VARCHAR ( 1 ) as C0_L_RETURNFLAG $9
  //              , type VARCHAR ( 1 ) as C1_L_LINESTATUS $10
  //              , type DECIMAL ( 15 2 ) as C2_L_QUANTITY $5
  //              , type DECIMAL ( 15 2 ) as C3_L_EXTENDEDPRICE $6
  //              , type DECIMAL ( 15 2 ) as C4_L_DISCOUNT $7
  //              , type DECIMAL ( 15 2 ) as C5_L_TAX $8 "
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 1 ) as C0_L_RETURNFLAG $1
  //              , type VARCHAR ( 1 ) as C1_L_LINESTATUS $2
  //              aggregates
  //                type VARCHAR ( 1 ) as C0_COL0 $K1
  //              , type VARCHAR ( 1 ) as C1_COL1 $K2
  //              , type DECIMAL ( 15 2 ) as C2_COL2 ) $3 sum
  //              , type DECIMAL ( 15 2 ) as C3_COL3 ) $4 sum
  //              , type DECIMAL ( 15 2 ) as C4_COL4 ) $4 1.00 $5 - * sum
  //              , type DECIMAL ( 15 2 ) as C5_COL5 ) $4 1.00 $5 - * 1.00 $6 + * sum
  //              , type INTEGER ( 19 ) as C6_COL6 ) $3 count
  //              , type INTEGER ( 19 ) as C7_COL7 ) $4 count
  //              , type DECIMAL ( 15 2 ) as C8_COL8 ) $5 sum
  //              , type INTEGER ( 19 ) as C9_COL9 ) $5 count
  //              , type INTEGER ( 19 ) as C10_COL10 ) countAll "
    | dynamic
    | next      

  stage S02 on all nodes : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 1 ) $1
  //              , type VARCHAR ( 1 ) $2
  //              aggregates
  //                type VARCHAR ( 1 ) as C0_COL0 $K1
  //              , type VARCHAR ( 1 ) as C1_COL1 $K2
  //              , type DECIMAL ( 15 2 ) as C2_COL2 ) $3 sum
  //              , type DECIMAL ( 15 2 ) as C3_COL3 ) $4 sum
  //              , type DECIMAL ( 15 2 ) as C4_COL4 ) $5 sum
  //              , type DECIMAL ( 15 2 ) as C5_COL5 ) $6 sum
  //              , type INTEGER ( 19 ) as C6_COL6 ) $7 sum
  //              , type INTEGER ( 19 ) as C7_COL7 ) $8 sum
  //              , type DECIMAL ( 15 2 ) as C8_COL8 ) $9 sum
  //              , type INTEGER ( 19 ) as C9_COL9 ) $10 sum
  //              , type INTEGER ( 19 ) as C10_COL10 ) $11 sum "
      dynamic
    | next      

  stage S03 on origin : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 1 ) $1
  //              , type VARCHAR ( 1 ) $2
  //              aggregates
  //                type VARCHAR ( 1 ) as C0_COL0 $K1
  //              , type VARCHAR ( 1 ) as C1_COL1 $K2
  //              , type DECIMAL ( 15 2 ) as C2_sum_qty ) $3 sum
  //              , type DECIMAL ( 15 2 ) as C3_sum_base_price ) $4 sum
  //              , type DECIMAL ( 15 2 ) as C4_sum_disc_price ) $5 sum
  //              , type DECIMAL ( 15 2 ) as C5_sum_charge ) $6 sum
  //              , type INTEGER ( 19 ) as C6_count_order ) $11 sum
  //              , type INTEGER ( 19 ) as C7_COL7 ) $7 sum
  //              , type INTEGER ( 19 ) as C8_COL8 ) $8 sum
  //              , type INTEGER ( 19 ) as C9_COL9 ) $10 sum
  //              , type DECIMAL ( 15 2 ) as C10_COL10 ) $9 sum "
      dynamic
    | next      

  stage S04 on origin : 
  //  PdsRow    
  //| Project   "   type VARCHAR ( 1 ) as C0_l_returnflag $1
  //              , type VARCHAR ( 1 ) as C1_l_linestatus $2
  //              , type DECIMAL ( 15 2 ) as C2_sum_qty $3
  //              , type DECIMAL ( 15 2 ) as C3_sum_base_price $4
  //              , type DECIMAL ( 15 2 ) as C4_sum_disc_price $5

End of optimised pipeline
```
</details>

#### Q02

Each cell: handler ms summed over the partitions, rows; the most ms of one partition; when the stage ran, ms from the start of the first stage (first call to end of the last call); when its last rows came; the most ms one partition spent at the end of its rows (a hash join probes there).

| Stage | all off | +join_bloom_chain.sort_keep.topn_late.wire_pack |
|---|---:|---:|

Optimiser lines (join filters, repartitioned GROUP BYs):

- all off: join filter: not for the join of nation, rows reach it behind a GROUP BY or a semi join; repart_gbyagg: GROUP BY 2: not followed by its node and origin merges; repart_gbyagg: GROUP BY 7: hash cast on key 1; repart_gbyagg: GROUP BY 7: not followed by its node and origin merges
- +join_bloom_chain.sort_keep.topn_late.wire_pack: join filter: not for the join of nation, rows reach it behind a GROUP BY or a semi join; join filter: not for the join of supplier, rows reach it behind a GROUP BY or a semi join; repart_gbyagg: GROUP BY 2: not followed by its node and origin merges; repart_gbyagg: GROUP BY 7: hash cast on key 1; repart_gbyagg: GROUP BY 7: not followed by its node and origin merges

<details><summary>plans</summary>

all off:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      part
  //| Inflate   part
  //| Filter    " type BOOLEAN $6 15 == $5 '%BRASS' 6 matchTrailing and "
  //| Project   " type INTEGER ( 19 ) as C0_P_PARTKEY $1 "
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) as C0_P_PARTKEY $1
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1 "
    | dynamic
    | next      

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin partsupp IxPS_PARTKEY " BOUND $I1 $1 == "
  //| Hash      "type INTEGER $3"
      dynamic keyed partsupp IxPS_PARTKEY 0 1 0 1
    | next      hashcast

  stage S03 on all partitions : 
  //  PdsRow    
  //| IndexJoin supplier IxS_SUPPKEY " BOUND $I1 $3 == "
      dynamic keyed supplier IxS_SUPPKEY 2 6 32 0
    | next      

  stage S04 on all partitions : 
  //  PdsRow    
  //| IndexJoin nation IxN_NATIONKEY " BOUND $I1 $10 == "
      dynamic
    | next      

  stage S05 on all partitions : 
  //  PdsRow    
  //| IndexJoin region IxR_REGIONKEY " BOUND $I1 $16 == "
  //| Filter    " type BOOLEAN $19 'EUROPE' == "
  //| Hash      "type INTEGER $2"
      dynamic
    | next      hashcast

  stage S06 on all partitions : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) $2
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL0 ) $5 min "
      dynamic
    | next      

  stage S07 on all partitions : 
  //  PdsRow    
  //| IndexJoin part IxP_PARTKEY " BOUND $I1 $1 == "
  //| Filter    " type BOOLEAN $8 15 == $7 '%BRASS' 6 matchTrailing and $1 $3 == and "
      dynamic keyed part IxP_PARTKEY 0 2 0 0
    | next      

  stage S08 on all partitions : 
  //  PdsRow    
  //| IndexJoin partsupp IxPS_PARTKEY " BOUND $I1 $3 == "
  //| Filter    " type BOOLEAN $15 $2 == "
  //| Hash      "type INTEGER $13"
      dynamic keyed partsupp IxPS_PARTKEY 2 11 1400 1
    | next      hashcast

  stage S09 on all partitions : 
  //  PdsRow    
  //| IndexJoin supplier IxS_SUPPKEY " BOUND $I1 $13 == "
      dynamic keyed supplier IxS_SUPPKEY 12 16 34168 0
    | next      

  stage S10 on all partitions : 
  //  PdsRow    
  //| IndexJoin nation IxN_NATIONKEY " BOUND $I1 $20 == "
      dynamic
    | next      

  stage S11 on all partitions : 
  //  PdsRow    
  //| IndexJoin region IxR_REGIONKEY " BOUND $I1 $26 == "
  //| Filter    " type BOOLEAN $29 'EUROPE' == "
  //| Project   "   type DECIMAL ( 15 2 ) as C0_s_acctbal $22
  //              , type VARCHAR ( 25 ) as C1_s_name $18
  //              , type VARCHAR ( 25 ) as C2_n_name $25
  //              , type INTEGER ( 19 ) as C3_p_partkey $3
  //              , type VARCHAR ( 25 ) as C4_p_mfgr $5
  //              , type VARCHAR ( 40 ) as C5_s_address $19
  //              , type VARCHAR ( 15 ) as C6_s_phone $21
  //              , type VARCHAR ( 101 ) as C7_s_comment $23 "
      dynamic
    | next      

  stage S12 on all partitions : 
  //  PdsRow    
  //| Sort      " type DECIMAL ( 15 2 ) as C0_s_acctbal $1 DESC , type VARCHAR ( 25 ) as C1_n_name $3 ASC , type VARCHAR ( 25 ) as C2_s_name $2 ASC , type INTEGER ( 19 ) as C3_p_partkey $4 ASC "
  //| Limit      100
      dynamic
    | next      

  stage S13 on all nodes : 
  //  PdsRow    
  //| Sort      " type DECIMAL ( 15 2 ) $1 DESC , type VARCHAR ( 25 ) $3 ASC , type VARCHAR ( 25 ) $2 ASC , type INTEGER ( 19 ) $4 ASC "
  //| Limit      100
      dynamic
    | next      

  stage S14 on origin : 
  //  PdsRow    
  //| Sort      " type DECIMAL ( 15 2 ) $1 DESC , type VARCHAR ( 25 ) $3 ASC , type VARCHAR ( 25 ) $2 ASC , type INTEGER ( 19 ) $4 ASC "

End of optimised pipeline
```
+join_bloom_chain.sort_keep.topn_late.wire_pack:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      part
  //| Inflate   part
  //| Filter    " type BOOLEAN $6 15 == $5 '%BRASS' 6 matchTrailing and "
  //| Project   " type INTEGER ( 19 ) as C0_P_PARTKEY $1 "
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) as C0_P_PARTKEY $1
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1 "
    | dynamic
    | next      

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin partsupp IxPS_PARTKEY " BOUND $I1 $1 == "
  //| Hash      "type INTEGER $3"
      dynamic keyed partsupp IxPS_PARTKEY 0 1 0 1
    | next      hashcast

  stage S03 on all partitions : 
  //  PdsRow    
  //| IndexJoin supplier IxS_SUPPKEY " BOUND $I1 $3 == "
      dynamic keyed supplier IxS_SUPPKEY 2 6 32 0
    | next      

  stage S04 on all partitions : 
  //  PdsRow    
  //| IndexJoin nation IxN_NATIONKEY " BOUND $I1 $10 == "
      dynamic
    | next      

  stage S05 on all partitions : 
  //  PdsRow    
  //| IndexJoin region IxR_REGIONKEY " BOUND $I1 $16 == "
  //| Filter    " type BOOLEAN $19 'EUROPE' == "
  //| Hash      "type INTEGER $2"
      dynamic
    | next      hashcast

  stage S06 on all partitions : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) $2
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL0 ) $5 min "
      dynamic
    | next      

  stage S07 on all partitions : 
  //  PdsRow    
  //| IndexJoin part IxP_PARTKEY " BOUND $I1 $1 == "
  //| Filter    " type BOOLEAN $8 15 == $7 '%BRASS' 6 matchTrailing and $1 $3 == and "
      dynamic keyed part IxP_PARTKEY 0 2 0 0
    | next      

  stage S08 on all partitions : 
  //  PdsRow    
  //| IndexJoin partsupp IxPS_PARTKEY " BOUND $I1 $3 == "
  //| Filter    " type BOOLEAN $15 $2 == "
  //| Hash      "type INTEGER $13"
      dynamic keyed partsupp IxPS_PARTKEY 2 11 1400 1
    | next      hashcast

  stage S09 on all partitions : 
  //  PdsRow    
  //| IndexJoin supplier IxS_SUPPKEY " BOUND $I1 $13 == "
      dynamic keyed supplier IxS_SUPPKEY 12 16 34168 0
    | next      

  stage S10 on all partitions : 
  //  PdsRow    
  //| IndexJoin nation IxN_NATIONKEY " BOUND $I1 $20 == "
      dynamic
    | next      

  stage S11 on all partitions : 
  //  PdsRow    
  //| IndexJoin region IxR_REGIONKEY " BOUND $I1 $26 == "
  //| Filter    " type BOOLEAN $29 'EUROPE' == "
  //| Project   "   type DECIMAL ( 15 2 ) as C0_s_acctbal $22
  //              , type VARCHAR ( 25 ) as C1_s_name $18
  //              , type VARCHAR ( 25 ) as C2_n_name $25
  //              , type INTEGER ( 19 ) as C3_p_partkey $3
  //              , type VARCHAR ( 25 ) as C4_p_mfgr $5
  //              , type VARCHAR ( 40 ) as C5_s_address $19
  //              , type VARCHAR ( 15 ) as C6_s_phone $21
  //              , type VARCHAR ( 101 ) as C7_s_comment $23 "
      dynamic
    | next      

  stage S12 on all partitions : 
  //  PdsRow    
  //| Sort      " type DECIMAL ( 15 2 ) as C0_s_acctbal $1 DESC , type VARCHAR ( 25 ) as C1_n_name $3 ASC , type VARCHAR ( 25 ) as C2_s_name $2 ASC , type INTEGER ( 19 ) as C3_p_partkey $4 ASC "
  //| Limit      100
      dynamic
    | next      

  stage S13 on all nodes : 
  //  PdsRow    
  //| Sort      " type DECIMAL ( 15 2 ) $1 DESC , type VARCHAR ( 25 ) $3 ASC , type VARCHAR ( 25 ) $2 ASC , type INTEGER ( 19 ) $4 ASC "
  //| Limit      100
      dynamic
    | next      

  stage S14 on origin : 
  //  PdsRow    
  //| Sort      " type DECIMAL ( 15 2 ) $1 DESC , type VARCHAR ( 25 ) $3 ASC , type VARCHAR ( 25 ) $2 ASC , type INTEGER ( 19 ) $4 ASC "

End of optimised pipeline
```
</details>

#### Q03

Each cell: handler ms summed over the partitions, rows; the most ms of one partition; when the stage ran, ms from the start of the first stage (first call to end of the last call); when its last rows came; the most ms one partition spent at the end of its rows (a hash join probes there).

| Stage | all off | +join_bloom_chain.sort_keep.topn_late.wire_pack |
|---|---:|---:|

<details><summary>plans</summary>

all off:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      customer
  //| Inflate   customer
  //| Filter    " type BOOLEAN $7 'BUILDING' == "
  //| Project   " type INTEGER ( 19 ) as C0_C_CUSTKEY $1 "
    | dynamic
    | next      

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin orders IxO_CUSTKEY " BOUND $I1 $1 == "
  //| Filter    " type BOOLEAN $6 DATE '1995-03-15' < "
  //| Project   "   type DATE as C0_O_ORDERDATE $6
  //              , type INTEGER ( 19 ) as C1_O_SHIPPRIORITY $9
  //              , type INTEGER ( 19 ) as C2_O_ORDERKEY $2 "
  //| Hash      "type INTEGER $3"
      dynamic keyed orders IxO_CUSTKEY 0 1 0 1
    | next      hashcast

  stage S03 on all partitions : 
  //  PdsRow    
  //| IndexJoin lineitem IxL_ORDERKEY " BOUND $I1 $3 == "
  //| Filter    " type BOOLEAN $14 DATE '1995-03-15' > "
  //| Project   "   type INTEGER ( 19 ) as C0_L_ORDERKEY $4
  //              , type DECIMAL ( 15 2 ) as C1_L_EXTENDEDPRICE $9
  //              , type DECIMAL ( 15 2 ) as C2_L_DISCOUNT $10
  //              , type DATE as C3_O_ORDERDATE $1
  //              , type INTEGER ( 19 ) as C4_O_SHIPPRIORITY $2 "
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) as C0_L_ORDERKEY $1
  //              , type DATE as C1_O_ORDERDATE $4
  //              , type INTEGER ( 19 ) as C2_O_SHIPPRIORITY $5
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL1 ) $2 1.00 $3 - * sum
  //              , type DATE as C2_COL2 $K2
  //              , type INTEGER ( 19 ) as C3_COL3 $K3 "
      dynamic keyed lineitem IxL_ORDERKEY 2 3 0 1
    | next      

  stage S04 on all partitions : 
  //  PdsRow    
  //| Sort      " type DECIMAL ( 15 2 ) $2 DESC , type DATE $3 ASC "
  //| Limit      10
      dynamic
    | next      

  stage S05 on origin : 
  //  PdsRow    
  //| Sort      " type DECIMAL ( 15 2 ) $2 DESC , type DATE $3 ASC "
  //| Limit      10
      dynamic
    | next      

  stage S06 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
+join_bloom_chain.sort_keep.topn_late.wire_pack:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      customer
  //| Inflate   customer
  //| Filter    " type BOOLEAN $7 'BUILDING' == "
  //| Project   " type INTEGER ( 19 ) as C0_C_CUSTKEY $1 "
    | dynamic
    | next      

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin orders IxO_CUSTKEY " BOUND $I1 $1 == "
  //| Filter    " type BOOLEAN $6 DATE '1995-03-15' < "
  //| Project   "   type DATE as C0_O_ORDERDATE $6
  //              , type INTEGER ( 19 ) as C1_O_SHIPPRIORITY $9
  //              , type INTEGER ( 19 ) as C2_O_ORDERKEY $2 "
  //| Hash      "type INTEGER $3"
      dynamic keyed orders IxO_CUSTKEY 0 1 0 1
    | next      hashcast

  stage S03 on all partitions : 
  //  PdsRow    
  //| IndexJoin lineitem IxL_ORDERKEY " BOUND $I1 $3 == "
  //| Filter    " type BOOLEAN $14 DATE '1995-03-15' > "
  //| Project   "   type INTEGER ( 19 ) as C0_L_ORDERKEY $4
  //              , type DECIMAL ( 15 2 ) as C1_L_EXTENDEDPRICE $9
  //              , type DECIMAL ( 15 2 ) as C2_L_DISCOUNT $10
  //              , type DATE as C3_O_ORDERDATE $1
  //              , type INTEGER ( 19 ) as C4_O_SHIPPRIORITY $2 "
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) as C0_L_ORDERKEY $1
  //              , type DATE as C1_O_ORDERDATE $4
  //              , type INTEGER ( 19 ) as C2_O_SHIPPRIORITY $5
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL1 ) $2 1.00 $3 - * sum
  //              , type DATE as C2_COL2 $K2
  //              , type INTEGER ( 19 ) as C3_COL3 $K3 "
      dynamic keyed lineitem IxL_ORDERKEY 2 3 0 1
    | next      

  stage S04 on all partitions : 
  //  PdsRow    
  //| Sort      " type DECIMAL ( 15 2 ) $2 DESC , type DATE $3 ASC "
  //| Limit      10
      dynamic
    | next      

  stage S05 on origin : 
  //  PdsRow    
  //| Sort      " type DECIMAL ( 15 2 ) $2 DESC , type DATE $3 ASC "
  //| Limit      10
      dynamic
    | next      

  stage S06 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
</details>

#### Q04

Each cell: handler ms summed over the partitions, rows; the most ms of one partition; when the stage ran, ms from the start of the first stage (first call to end of the last call); when its last rows came; the most ms one partition spent at the end of its rows (a hash join probes there).

| Stage | all off | +join_bloom_chain.sort_keep.topn_late.wire_pack |
|---|---:|---:|

<details><summary>plans</summary>

all off:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      orders
  //| Inflate   orders
  //| Filter    " type BOOLEAN $5 DATE '1993-07-01' >= $5 DATE '1993-10-01' < and "
  //| Project   "   type VARCHAR ( 15 ) as C0_O_ORDERPRIORITY $6
  //              , type INTEGER ( 19 ) as C1_O_ORDERKEY $1 "
  //| Hash      "type INTEGER $2"
    | dynamic
    | next      hashcast

  stage S02 on all partitions : 
  //  PdsRow    
  //| KeyExists lineitem IxL_ORDERKEY " BOUND $I1 $2 == " " type BOOLEAN L_COMMITDATE L_RECEIPTDATE < "
      dynamic
    | next      

  stage S03 on all partitions : 
  //  PdsRow    
  //| Project   " type VARCHAR ( 15 ) as C0_O_ORDERPRIORITY $1 "
      dynamic
    | next      

  stage S04 on all partitions : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 15 ) as C0_O_ORDERPRIORITY $1
  //              aggregates
  //                type VARCHAR ( 15 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_COL1 ) countAll "
      dynamic
    | next      

  stage S05 on all nodes : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 15 ) $1
  //              aggregates
  //                type VARCHAR ( 15 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_COL1 ) $2 sum "
      dynamic
    | next      

  stage S06 on origin : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 15 ) $1
  //              aggregates
  //                type VARCHAR ( 15 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_order_count ) $2 sum "
      dynamic
    | next      

  stage S07 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
+join_bloom_chain.sort_keep.topn_late.wire_pack:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      orders
  //| Inflate   orders
  //| Filter    " type BOOLEAN $5 DATE '1993-07-01' >= $5 DATE '1993-10-01' < and "
  //| Project   "   type VARCHAR ( 15 ) as C0_O_ORDERPRIORITY $6
  //              , type INTEGER ( 19 ) as C1_O_ORDERKEY $1 "
  //| Hash      "type INTEGER $2"
    | dynamic
    | next      hashcast

  stage S02 on all partitions : 
  //  PdsRow    
  //| KeyExists lineitem IxL_ORDERKEY " BOUND $I1 $2 == " " type BOOLEAN L_COMMITDATE L_RECEIPTDATE < "
      dynamic
    | next      

  stage S03 on all partitions : 
  //  PdsRow    
  //| Project   " type VARCHAR ( 15 ) as C0_O_ORDERPRIORITY $1 "
      dynamic
    | next      

  stage S04 on all partitions : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 15 ) as C0_O_ORDERPRIORITY $1
  //              aggregates
  //                type VARCHAR ( 15 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_COL1 ) countAll "
      dynamic
    | next      

  stage S05 on all nodes : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 15 ) $1
  //              aggregates
  //                type VARCHAR ( 15 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_COL1 ) $2 sum "
      dynamic
    | next      

  stage S06 on origin : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 15 ) $1
  //              aggregates
  //                type VARCHAR ( 15 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_order_count ) $2 sum "
      dynamic
    | next      

  stage S07 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
</details>

#### Q05

Each cell: handler ms summed over the partitions, rows; the most ms of one partition; when the stage ran, ms from the start of the first stage (first call to end of the last call); when its last rows came; the most ms one partition spent at the end of its rows (a hash join probes there).

| Stage | all off | +join_bloom_chain.sort_keep.topn_late.wire_pack |
|---|---:|---:|

Optimiser lines (join filters, repartitioned GROUP BYs):

- all off: repart_gbyagg: GROUP BY 12: no integer key column with many values in the arriving row
- +join_bloom_chain.sort_keep.topn_late.wire_pack: repart_gbyagg: GROUP BY 12: no integer key column with many values in the arriving row

<details><summary>plans</summary>

all off:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      region
  //| Inflate   region
  //| Filter    " type BOOLEAN $2 'ASIA' == "
  //| Project   " type INTEGER ( 19 ) as C0_R_REGIONKEY $1 "
    | dynamic
    | next      

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin nation IxN_REGIONKEY " BOUND $I1 $1 == "
      dynamic
    | next      

  stage S03 on all partitions : 
  //  PdsRow    
  //| IndexJoin customer IxC_NATIONKEY " BOUND $I1 $2 == "
      dynamic keyed customer IxC_NATIONKEY 1 2 1 0
    | next      

  stage S04 on all partitions : 
  //  PdsRow    
  //| IndexJoin orders IxO_CUSTKEY " BOUND $I1 $4 == "
  //| Filter    " type BOOLEAN $9 DATE '1994-01-01' >= $9 DATE '1995-01-01' < and "
  //| Project   "   type VARCHAR ( 25 ) as C0_N_NAME $1
  //              , type INTEGER ( 19 ) as C1_C_NATIONKEY $2
  //              , type INTEGER ( 19 ) as C2_N_NATIONKEY $3
  //              , type INTEGER ( 19 ) as C3_O_ORDERKEY $5 "
  //| Hash      "type INTEGER $4"
      dynamic keyed orders IxO_CUSTKEY 3 4 1 1
    | next      hashcast

  stage S05 on all partitions : 
  //  PdsRow    
  //| IndexJoin lineitem IxL_ORDERKEY " BOUND $I1 $4 == "
  //| Hash      "type INTEGER $4"
      dynamic keyed lineitem IxL_ORDERKEY 3 4 1 1
    | next      hashcast

  stage S06 on all partitions : 
  //  PdsRow    
  //| IndexJoin supplier IxS_SUPPKEY " BOUND $I1 $4 == "
  //| Filter    " type BOOLEAN $5 $10 == $10 $6 == and "
  //| Project   "   type VARCHAR ( 25 ) as C0_N_NAME $1
  //              , type DECIMAL ( 15 2 ) as C1_L_EXTENDEDPRICE $2
  //              , type DECIMAL ( 15 2 ) as C2_L_DISCOUNT $3 "
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 25 ) as C0_N_NAME $1
  //              aggregates
  //                type VARCHAR ( 25 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL1 ) $2 1.00 $3 - * sum "
      dynamic keyed supplier IxS_SUPPKEY 3 6 1 0
    | next      

  stage S07 on all nodes : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 25 ) $1
  //              aggregates
  //                type VARCHAR ( 25 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL1 ) $2 sum "
      dynamic
    | next      

  stage S08 on origin : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 25 ) $1
  //              aggregates
  //                type VARCHAR ( 25 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_revenue ) $2 sum "
      dynamic
    | next      

  stage S09 on origin : 
  //  PdsRow    
  //| Sort      " type DECIMAL ( 15 2 ) $2 DESC "
      dynamic
    | next      

  stage S10 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
+join_bloom_chain.sort_keep.topn_late.wire_pack:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      region
  //| Inflate   region
  //| Filter    " type BOOLEAN $2 'ASIA' == "
  //| Project   " type INTEGER ( 19 ) as C0_R_REGIONKEY $1 "
    | dynamic
    | next      

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin nation IxN_REGIONKEY " BOUND $I1 $1 == "
      dynamic
    | next      

  stage S03 on all partitions : 
  //  PdsRow    
  //| IndexJoin customer IxC_NATIONKEY " BOUND $I1 $2 == "
      dynamic keyed customer IxC_NATIONKEY 1 2 1 0
    | next      

  stage S04 on all partitions : 
  //  PdsRow    
  //| IndexJoin orders IxO_CUSTKEY " BOUND $I1 $4 == "
  //| Filter    " type BOOLEAN $9 DATE '1994-01-01' >= $9 DATE '1995-01-01' < and "
  //| Project   "   type VARCHAR ( 25 ) as C0_N_NAME $1
  //              , type INTEGER ( 19 ) as C1_C_NATIONKEY $2
  //              , type INTEGER ( 19 ) as C2_N_NATIONKEY $3
  //              , type INTEGER ( 19 ) as C3_O_ORDERKEY $5 "
  //| Hash      "type INTEGER $4"
      dynamic keyed orders IxO_CUSTKEY 3 4 1 1
    | next      hashcast

  stage S05 on all partitions : 
  //  PdsRow    
  //| IndexJoin lineitem IxL_ORDERKEY " BOUND $I1 $4 == "
  //| Hash      "type INTEGER $4"
      dynamic keyed lineitem IxL_ORDERKEY 3 4 1 1
    | next      hashcast

  stage S06 on all partitions : 
  //  PdsRow    
  //| IndexJoin supplier IxS_SUPPKEY " BOUND $I1 $4 == "
  //| Filter    " type BOOLEAN $5 $10 == $10 $6 == and "
  //| Project   "   type VARCHAR ( 25 ) as C0_N_NAME $1
  //              , type DECIMAL ( 15 2 ) as C1_L_EXTENDEDPRICE $2
  //              , type DECIMAL ( 15 2 ) as C2_L_DISCOUNT $3 "
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 25 ) as C0_N_NAME $1
  //              aggregates
  //                type VARCHAR ( 25 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL1 ) $2 1.00 $3 - * sum "
      dynamic keyed supplier IxS_SUPPKEY 3 6 1 0
    | next      

  stage S07 on all nodes : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 25 ) $1
  //              aggregates
  //                type VARCHAR ( 25 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL1 ) $2 sum "
      dynamic
    | next      

  stage S08 on origin : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 25 ) $1
  //              aggregates
  //                type VARCHAR ( 25 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_revenue ) $2 sum "
      dynamic
    | next      

  stage S09 on origin : 
  //  PdsRow    
  //| Sort      " type DECIMAL ( 15 2 ) $2 DESC "
      dynamic
    | next      

  stage S10 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
</details>

#### Q06

Each cell: handler ms summed over the partitions, rows; the most ms of one partition; when the stage ran, ms from the start of the first stage (first call to end of the last call); when its last rows came; the most ms one partition spent at the end of its rows (a hash join probes there).

| Stage | all off | +join_bloom_chain.sort_keep.topn_late.wire_pack |
|---|---:|---:|

<details><summary>plans</summary>

all off:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      lineitem
  //| Inflate   lineitem
  //| Filter    " type BOOLEAN $11 DATE '1994-01-01' >= $11 DATE '1995-01-01' < and 0.06 0.01 - 0.06 0.01 + $7 between and $5 24.00 < and "
  //| Project   "   type DECIMAL ( 15 2 ) as C0_L_EXTENDEDPRICE $6
  //              , type DECIMAL ( 15 2 ) as C1_L_DISCOUNT $7 "
    | dynamic
    | next      

  stage S02 on all partitions : 
  //  PdsRow    
  //| Aggreg    "   type DECIMAL ( 15 2 ) as C0_COL0 ) $1 $2 * sum "
      dynamic
    | next      

  stage S03 on all nodes : 
  //  PdsRow    
  //| Aggreg    "   type DECIMAL ( 15 2 ) as C0_COL0 ) $1 sum "
      dynamic
    | next      

  stage S04 on origin : 
  //  PdsRow    
  //| Aggreg    "   type DECIMAL ( 15 2 ) as C0_revenue ) $1 sum "
      dynamic
    | next      

  stage S05 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
+join_bloom_chain.sort_keep.topn_late.wire_pack:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      lineitem
  //| Inflate   lineitem
  //| Filter    " type BOOLEAN $11 DATE '1994-01-01' >= $11 DATE '1995-01-01' < and 0.06 0.01 - 0.06 0.01 + $7 between and $5 24.00 < and "
  //| Project   "   type DECIMAL ( 15 2 ) as C0_L_EXTENDEDPRICE $6
  //              , type DECIMAL ( 15 2 ) as C1_L_DISCOUNT $7 "
    | dynamic
    | next      

  stage S02 on all partitions : 
  //  PdsRow    
  //| Aggreg    "   type DECIMAL ( 15 2 ) as C0_COL0 ) $1 $2 * sum "
      dynamic
    | next      

  stage S03 on all nodes : 
  //  PdsRow    
  //| Aggreg    "   type DECIMAL ( 15 2 ) as C0_COL0 ) $1 sum "
      dynamic
    | next      

  stage S04 on origin : 
  //  PdsRow    
  //| Aggreg    "   type DECIMAL ( 15 2 ) as C0_revenue ) $1 sum "
      dynamic
    | next      

  stage S05 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
</details>

#### Q07

Each cell: handler ms summed over the partitions, rows; the most ms of one partition; when the stage ran, ms from the start of the first stage (first call to end of the last call); when its last rows came; the most ms one partition spent at the end of its rows (a hash join probes there).

| Stage | all off | +join_bloom_chain.sort_keep.topn_late.wire_pack |
|---|---:|---:|

<details><summary>plans</summary>

all off:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      nation
  //| Inflate   nation
  //| Filter    " type BOOLEAN 'GERMANY' 'FRANCE' #2 $2 inList "
  //| Project   "   type VARCHAR ( 25 ) as C0_N_NAME $2
  //              , type VARCHAR ( 25 ) as C1_N_NAME $2
  //              , type INTEGER ( 19 ) as C2_N_NATIONKEY $1 "
    | dynamic
    | next      

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin customer IxC_NATIONKEY " BOUND $I1 $3 == "
      dynamic keyed customer IxC_NATIONKEY 2 3 3 0
    | next      

  stage S03 on all partitions : 
  //  PdsRow    
  //| IndexJoin orders IxO_CUSTKEY " BOUND $I1 $3 == "
  //| Hash      "type INTEGER $3"
      dynamic keyed orders IxO_CUSTKEY 2 3 3 1
    | next      hashcast

  stage S04 on all partitions : 
  //  PdsRow    
  //| IndexJoin lineitem IxL_ORDERKEY " BOUND $I1 $3 == "
  //| Filter    " type BOOLEAN DATE '1995-01-01' DATE '1996-12-31' $14 between "
  //| Project   "   type VARCHAR ( 25 ) as C0_N_NAME $1
  //              , type DATE as C1_l_SHIPDATE $14
  //              , type DECIMAL ( 15 2 ) as C2_L_EXTENDEDPRICE $9
  //              , type DECIMAL ( 15 2 ) as C3_L_DISCOUNT $10
  //              , type VARCHAR ( 25 ) as C4_N_NAME $1
  //              , type INTEGER ( 19 ) as C5_L_SUPPKEY $6 "
  //| Hash      "type INTEGER $6"
      dynamic keyed lineitem IxL_ORDERKEY 2 3 3 1
    | next      hashcast

  stage S05 on all partitions : 
  //  PdsRow    
  //| IndexJoin supplier IxS_SUPPKEY " BOUND $I1 $6 == "
      dynamic keyed supplier IxS_SUPPKEY 5 6 17 0
    | next      

  stage S06 on all partitions : 
  //  PdsRow    
  //| IndexJoin nation IxN_NATIONKEY " BOUND $I1 $5 == "
  //| Filter    " type BOOLEAN 'FRANCE' 'GERMANY' #2 $8 inList "
      dynamic
    | next      

  stage S07 on all partitions : 
  //  PdsRow    
  //| filter    " type BOOLEAN $8 'GERMANY' == $1 'FRANCE' == and $8 'FRANCE' == $1 'GERMANY' == and or "
  //| Project   "   type VARCHAR ( 25 ) as C0_supp_nation $8
  //              , type VARCHAR ( 25 ) as C1_cust_nation $1
  //              , type INTEGER ( 19 ) as C2_l_year $2 extract_year
  //              , type DECIMAL ( 15 2 ) as C3_volume $3 1.00 $4 - * "
      dynamic
    | next      

  stage S08 on all partitions : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 25 ) $1
  //              , type VARCHAR ( 25 ) $2
  //              , type INTEGER ( 19 ) $3
  //              aggregates
  //                type VARCHAR ( 25 ) as C0_COL0 $K1
  //              , type VARCHAR ( 25 ) as C1_COL1 $K2
  //              , type INTEGER ( 19 ) as C2_COL2 $K3
  //              , type DECIMAL ( 15 2 ) as C3_COL3 ) $4 sum "
      dynamic
    | next      

  stage S09 on all nodes : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 25 ) $1
  //              , type VARCHAR ( 25 ) $2
  //              , type INTEGER ( 19 ) $3
  //              aggregates
  //                type VARCHAR ( 25 ) as C0_COL0 $K1
  //              , type VARCHAR ( 25 ) as C1_COL1 $K2
  //              , type INTEGER ( 19 ) as C2_COL2 $K3
  //              , type DECIMAL ( 15 2 ) as C3_COL3 ) $4 sum "
      dynamic
    | next      

  stage S10 on origin : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 25 ) $1
  //              , type VARCHAR ( 25 ) $2
  //              , type INTEGER ( 19 ) $3
  //              aggregates
  //                type VARCHAR ( 25 ) as C0_COL0 $K1
  //              , type VARCHAR ( 25 ) as C1_COL1 $K2
  //              , type INTEGER ( 19 ) as C2_COL2 $K3
  //              , type DECIMAL ( 15 2 ) as C3_revenue ) $4 sum "
      dynamic
    | 
End of optimised pipeline
```
+join_bloom_chain.sort_keep.topn_late.wire_pack:
```
(none)
```
</details>

#### Q08

Each cell: handler ms summed over the partitions, rows; the most ms of one partition; when the stage ran, ms from the start of the first stage (first call to end of the last call); when its last rows came; the most ms one partition spent at the end of its rows (a hash join probes there).

| Stage | all off | +join_bloom_chain.sort_keep.topn_late.wire_pack |
|---|---:|---:|

Optimiser lines (join filters, repartitioned GROUP BYs):

- all off: join filter: not on region, a replicated table; repart_gbyagg: GROUP BY 16: the ORDER BY relies on the order of its merge
- +join_bloom_chain.sort_keep.topn_late.wire_pack: join filter: not on nation, a replicated table; join filter: not on region, a replicated table; repart_gbyagg: GROUP BY 16: the ORDER BY relies on the order of its merge

<details><summary>plans</summary>

all off:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      part
  //| Inflate   part
  //| Filter    " type BOOLEAN $5 'ECONOMY ANODIZED STEEL' == "
  //| Project   " type INTEGER ( 19 ) as C0_P_PARTKEY $1 "
    | dynamic
    | next      broadcast

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin lineitem IxL_PARTKEY " BOUND $I1 $1 == "
      dynamic keyed lineitem IxL_PARTKEY 0 1 0 1
    | next      broadcast

  stage S03 on all partitions : 
  //  PdsRow    
  //| IndexJoin orders IxO_ORDERKEY " BOUND $I1 $4 == "
  //| Filter    " type BOOLEAN DATE '1995-01-01' DATE '1996-12-31' $9 between "
  //| Project   "   type DATE as C0_O_ORDERDATE $9
  //              , type DECIMAL ( 15 2 ) as C1_L_EXTENDEDPRICE $1
  //              , type DECIMAL ( 15 2 ) as C2_L_DISCOUNT $2
  //              , type INTEGER ( 19 ) as C3_L_SUPPKEY $3
  //              , type INTEGER ( 19 ) as C4_O_CUSTKEY $6 "
      dynamic keyed orders IxO_ORDERKEY 3 4 0 1
    | next      

  stage S04 on all partitions : 
  //  PdsRow    
  //| IndexJoin customer IxC_CUSTKEY " BOUND $I1 $5 == "
      dynamic keyed customer IxC_CUSTKEY 4 5 0 0
    | next      

  stage S05 on all partitions : 
  //  PdsRow    
  //| IndexJoin nation IxN_NATIONKEY " BOUND $I1 $5 == "
      dynamic
    | next      

  stage S06 on all partitions : 
  //  PdsRow    
  //| IndexJoin region IxR_REGIONKEY " BOUND $I1 $5 == "
  //| Filter    " type BOOLEAN $7 'AMERICA' == "
  //| Project   "   type DATE as C0_O_ORDERDATE $1
  //              , type DECIMAL ( 15 2 ) as C1_L_EXTENDEDPRICE $2
  //              , type DECIMAL ( 15 2 ) as C2_L_DISCOUNT $3
  //              , type INTEGER ( 19 ) as C3_L_SUPPKEY $4 "
  //| Hash      "type INTEGER $4"
      dynamic
    | next      hashcast

  stage S07 on all partitions : 
  //  PdsRow    
  //| IndexJoin supplier IxS_SUPPKEY " BOUND $I1 $4 == "
      dynamic keyed supplier IxS_SUPPKEY 3 4 0 0
    | next      

  stage S08 on all partitions : 
  //  PdsRow    
  //| IndexJoin nation IxN_NATIONKEY " BOUND $I1 $4 == "
  //| Project   "   type INTEGER ( 19 ) as C0_o_year $1 extract_year
  //              , type DECIMAL ( 15 2 ) as C1_volume $2 1.00 $3 - *
  //              , type VARCHAR ( 25 ) as C2_nation $6 "
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) $1
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL1 ) $2 sum
  //              , type DECIMAL ( 19 2 ) as C2_COL2 } ) type DECIMAL ( 19 2 ) $3 'BRAZIL' == WHEN $2 THEN 0.00 ELSE ENDIF CASE sum "
      dynamic
    | next      

  stage S09 on all nodes : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) $1
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL1 ) $2 sum
  //              , type DECIMAL ( 19 2 ) as C2_COL2 ) $3 sum "
      dynamic
    | next      

  stage S10 on origin : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) $1
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL1 ) $2 sum
  //              , type DECIMAL ( 19 2 ) as C2_COL2 ) $3 sum "
      dynamic
    | next      

  stage S11 on origin : 
  //  PdsRow    
  //| Project   "   type INTEGER ( 19 ) as C0_o_year $1
  //              , type DECIMAL ( 15 2 ) as C1_mkt_share $3 $2 / "
      dynamic
    | next      

  stage S12 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
+join_bloom_chain.sort_keep.topn_late.wire_pack:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      part
  //| Inflate   part
  //| Filter    " type BOOLEAN $5 'ECONOMY ANODIZED STEEL' == "
  //| Project   " type INTEGER ( 19 ) as C0_P_PARTKEY $1 "
    | dynamic
    | next      broadcast

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin lineitem IxL_PARTKEY " BOUND $I1 $1 == "
      dynamic keyed lineitem IxL_PARTKEY 0 1 0 1
    | next      broadcast

  stage S03 on all partitions : 
  //  PdsRow    
  //| IndexJoin orders IxO_ORDERKEY " BOUND $I1 $4 == "
  //| Filter    " type BOOLEAN DATE '1995-01-01' DATE '1996-12-31' $9 between "
  //| Project   "   type DATE as C0_O_ORDERDATE $9
  //              , type DECIMAL ( 15 2 ) as C1_L_EXTENDEDPRICE $1
  //              , type DECIMAL ( 15 2 ) as C2_L_DISCOUNT $2
  //              , type INTEGER ( 19 ) as C3_L_SUPPKEY $3
  //              , type INTEGER ( 19 ) as C4_O_CUSTKEY $6 "
      dynamic keyed orders IxO_ORDERKEY 3 4 0 1
    | next      

  stage S04 on all partitions : 
  //  PdsRow    
  //| IndexJoin customer IxC_CUSTKEY " BOUND $I1 $5 == "
      dynamic keyed customer IxC_CUSTKEY 4 5 0 0
    | next      

  stage S05 on all partitions : 
  //  PdsRow    
  //| IndexJoin nation IxN_NATIONKEY " BOUND $I1 $5 == "
      dynamic
    | next      

  stage S06 on all partitions : 
  //  PdsRow    
  //| IndexJoin region IxR_REGIONKEY " BOUND $I1 $5 == "
  //| Filter    " type BOOLEAN $7 'AMERICA' == "
  //| Project   "   type DATE as C0_O_ORDERDATE $1
  //              , type DECIMAL ( 15 2 ) as C1_L_EXTENDEDPRICE $2
  //              , type DECIMAL ( 15 2 ) as C2_L_DISCOUNT $3
  //              , type INTEGER ( 19 ) as C3_L_SUPPKEY $4 "
  //| Hash      "type INTEGER $4"
      dynamic
    | next      hashcast

  stage S07 on all partitions : 
  //  PdsRow    
  //| IndexJoin supplier IxS_SUPPKEY " BOUND $I1 $4 == "
      dynamic keyed supplier IxS_SUPPKEY 3 4 0 0
    | next      

  stage S08 on all partitions : 
  //  PdsRow    
  //| IndexJoin nation IxN_NATIONKEY " BOUND $I1 $4 == "
  //| Project   "   type INTEGER ( 19 ) as C0_o_year $1 extract_year
  //              , type DECIMAL ( 15 2 ) as C1_volume $2 1.00 $3 - *
  //              , type VARCHAR ( 25 ) as C2_nation $6 "
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) $1
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL1 ) $2 sum
  //              , type DECIMAL ( 19 2 ) as C2_COL2 } ) type DECIMAL ( 19 2 ) $3 'BRAZIL' == WHEN $2 THEN 0.00 ELSE ENDIF CASE sum "
      dynamic
    | next      

  stage S09 on all nodes : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) $1
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL1 ) $2 sum
  //              , type DECIMAL ( 19 2 ) as C2_COL2 ) $3 sum "
      dynamic
    | next      

  stage S10 on origin : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) $1
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL1 ) $2 sum
  //              , type DECIMAL ( 19 2 ) as C2_COL2 ) $3 sum "
      dynamic
    | next      

  stage S11 on origin : 
  //  PdsRow    
  //| Project   "   type INTEGER ( 19 ) as C0_o_year $1
  //              , type DECIMAL ( 15 2 ) as C1_mkt_share $3 $2 / "
      dynamic
    | next      

  stage S12 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
</details>

#### Q09

Each cell: handler ms summed over the partitions, rows; the most ms of one partition; when the stage ran, ms from the start of the first stage (first call to end of the last call); when its last rows came; the most ms one partition spent at the end of its rows (a hash join probes there).

| Stage | all off | +join_bloom_chain.sort_keep.topn_late.wire_pack |
|---|---:|---:|

Optimiser lines (join filters, repartitioned GROUP BYs):

- all off: repart_gbyagg: GROUP BY 12: no integer key column with many values in the arriving row
- +join_bloom_chain.sort_keep.topn_late.wire_pack: repart_gbyagg: GROUP BY 12: no integer key column with many values in the arriving row

<details><summary>plans</summary>

all off:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      part
  //| Inflate   part
  //| Filter    " type BOOLEAN $2 '%green%' 5 matchMiddle "
  //| Project   " type INTEGER ( 19 ) as C0_P_PARTKEY $1 "
    | dynamic
    | next      

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin partsupp IxPS_PARTKEY " BOUND $I1 $1 == "
  //| Hash      "type INTEGER $3"
      dynamic keyed partsupp IxPS_PARTKEY 0 1 0 1
    | next      hashcast

  stage S03 on all partitions : 
  //  PdsRow    
  //| IndexJoin supplier IxS_SUPPKEY " BOUND $I1 $3 == "
      dynamic keyed supplier IxS_SUPPKEY 2 4 0 0
    | next      

  stage S04 on all partitions : 
  //  PdsRow    
  //| IndexJoin nation IxN_NATIONKEY " BOUND $I1 $6 == "
      dynamic
    | next      broadcast

  stage S05 on all partitions : 
  //  PdsRow    
  //| IndexJoin lineitem IxL_PARTKEY " BOUND $I1 $3 == "
  //| Filter    " type BOOLEAN $4 $9 == $5 $9 == and $6 $8 == and "
  //| Project   "   type VARCHAR ( 25 ) as C0_N_NAME $1
  //              , type DECIMAL ( 15 2 ) as C1_L_EXTENDEDPRICE $12
  //              , type DECIMAL ( 15 2 ) as C2_L_DISCOUNT $13
  //              , type DECIMAL ( 15 2 ) as C3_PS_SUPPLYCOST $2
  //              , type DECIMAL ( 15 2 ) as C4_L_QUANTITY $11
  //              , type INTEGER ( 19 ) as C5_L_ORDERKEY $7 "
      dynamic keyed lineitem IxL_PARTKEY 2 6 1 1
    | next      broadcast

  stage S06 on all partitions : 
  //  PdsRow    
  //| IndexJoin orders IxO_ORDERKEY " BOUND $I1 $6 == "
  //| Project   "   type VARCHAR ( 25 ) as C0_nation $1
  //              , type INTEGER ( 19 ) as C1_o_year $11 extract_year
  //              , type DECIMAL ( 15 2 ) as C2_amount $2 1.00 $3 - * $4 $5 * - "
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 25 ) $1
  //              , type INTEGER ( 19 ) $2
  //              aggregates
  //                type VARCHAR ( 25 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_COL1 $K2
  //              , type DECIMAL ( 15 2 ) as C2_COL2 ) $3 sum "
      dynamic keyed orders IxO_ORDERKEY 5 6 1 1
    | next      

  stage S07 on all nodes : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 25 ) $1
  //              , type INTEGER ( 19 ) $2
  //              aggregates
  //                type VARCHAR ( 25 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_COL1 $K2
  //              , type DECIMAL ( 15 2 ) as C2_COL2 ) $3 sum "
      dynamic
    | next      

  stage S08 on origin : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 25 ) $1
  //              , type INTEGER ( 19 ) $2
  //              aggregates
  //                type VARCHAR ( 25 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_COL1 $K2
  //              , type DECIMAL ( 15 2 ) as C2_sum_profit ) $3 sum "
      dynamic
    | next      

  stage S09 on origin : 
  //  PdsRow    
  //| Sort      " type VARCHAR ( 25 ) $1 ASC , type INTEGER ( 19 ) $2 DESC "
      dynamic
    | next      

  stage S10 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
+join_bloom_chain.sort_keep.topn_late.wire_pack:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      part
  //| Inflate   part
  //| Filter    " type BOOLEAN $2 '%green%' 5 matchMiddle "
  //| Project   " type INTEGER ( 19 ) as C0_P_PARTKEY $1 "
    | dynamic
    | next      

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin partsupp IxPS_PARTKEY " BOUND $I1 $1 == "
  //| Hash      "type INTEGER $3"
      dynamic keyed partsupp IxPS_PARTKEY 0 1 0 1
    | next      hashcast

  stage S03 on all partitions : 
  //  PdsRow    
  //| IndexJoin supplier IxS_SUPPKEY " BOUND $I1 $3 == "
      dynamic keyed supplier IxS_SUPPKEY 2 4 0 0
    | next      

  stage S04 on all partitions : 
  //  PdsRow    
  //| IndexJoin nation IxN_NATIONKEY " BOUND $I1 $6 == "
      dynamic
    | next      broadcast

  stage S05 on all partitions : 
  //  PdsRow    
  //| IndexJoin lineitem IxL_PARTKEY " BOUND $I1 $3 == "
  //| Filter    " type BOOLEAN $4 $9 == $5 $9 == and $6 $8 == and "
  //| Project   "   type VARCHAR ( 25 ) as C0_N_NAME $1
  //              , type DECIMAL ( 15 2 ) as C1_L_EXTENDEDPRICE $12
  //              , type DECIMAL ( 15 2 ) as C2_L_DISCOUNT $13
  //              , type DECIMAL ( 15 2 ) as C3_PS_SUPPLYCOST $2
  //              , type DECIMAL ( 15 2 ) as C4_L_QUANTITY $11
  //              , type INTEGER ( 19 ) as C5_L_ORDERKEY $7 "
      dynamic keyed lineitem IxL_PARTKEY 2 6 1 1
    | next      broadcast

  stage S06 on all partitions : 
  //  PdsRow    
  //| IndexJoin orders IxO_ORDERKEY " BOUND $I1 $6 == "
  //| Project   "   type VARCHAR ( 25 ) as C0_nation $1
  //              , type INTEGER ( 19 ) as C1_o_year $11 extract_year
  //              , type DECIMAL ( 15 2 ) as C2_amount $2 1.00 $3 - * $4 $5 * - "
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 25 ) $1
  //              , type INTEGER ( 19 ) $2
  //              aggregates
  //                type VARCHAR ( 25 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_COL1 $K2
  //              , type DECIMAL ( 15 2 ) as C2_COL2 ) $3 sum "
      dynamic keyed orders IxO_ORDERKEY 5 6 1 1
    | next      

  stage S07 on all nodes : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 25 ) $1
  //              , type INTEGER ( 19 ) $2
  //              aggregates
  //                type VARCHAR ( 25 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_COL1 $K2
  //              , type DECIMAL ( 15 2 ) as C2_COL2 ) $3 sum "
      dynamic
    | next      

  stage S08 on origin : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 25 ) $1
  //              , type INTEGER ( 19 ) $2
  //              aggregates
  //                type VARCHAR ( 25 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_COL1 $K2
  //              , type DECIMAL ( 15 2 ) as C2_sum_profit ) $3 sum "
      dynamic
    | next      

  stage S09 on origin : 
  //  PdsRow    
  //| Sort      " type VARCHAR ( 25 ) $1 ASC , type INTEGER ( 19 ) $2 DESC "
      dynamic
    | next      

  stage S10 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
</details>

#### Q10

Each cell: handler ms summed over the partitions, rows; the most ms of one partition; when the stage ran, ms from the start of the first stage (first call to end of the last call); when its last rows came; the most ms one partition spent at the end of its rows (a hash join probes there).

| Stage | all off | +join_bloom_chain.sort_keep.topn_late.wire_pack |
|---|---:|---:|

Optimiser lines (join filters, repartitioned GROUP BYs):

- all off: repart_gbyagg: GROUP BY 4: hash cast on key 1; repart_gbyagg: GROUP BY 4: not followed by its node and origin merges

<details><summary>plans</summary>

all off:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      orders
  //| Inflate   orders
  //| Filter    " type BOOLEAN $5 DATE '1993-10-01' >= $5 DATE '1994-01-01' < and "
  //| Project   "   type INTEGER ( 19 ) as C0_O_CUSTKEY $2
  //              , type INTEGER ( 19 ) as C1_O_ORDERKEY $1 "
  //| Hash      "type INTEGER $2"
    | dynamic
    | next      hashcast

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin lineitem IxL_ORDERKEY " BOUND $I1 $2 == "
  //| Filter    " type BOOLEAN $11 'R' == "
  //| Project   "   type INTEGER ( 19 ) as C0_O_CUSTKEY $1
  //              , type DECIMAL ( 15 2 ) as C1_L_EXTENDEDPRICE $8
  //              , type DECIMAL ( 15 2 ) as C2_L_DISCOUNT $9 "
  //| Hash      "type INTEGER $1"
      dynamic keyed lineitem IxL_ORDERKEY 1 2 0 1
    | next      hashcast

  stage S03 on all partitions : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) as C0_O_CUSTKEY $1
  //              aggregates
  //                type INTEGER ( 19 ) as C0_eagg_k0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL1 ) $2 1.00 $3 - * sum "
      dynamic
    | next      

  stage S04 on all partitions : 
  //  PdsRow    
  //| IndexJoin customer IxC_CUSTKEY " BOUND $I1 $1 == "
      dynamic keyed customer IxC_CUSTKEY 0 2 0 0
    | next      

  stage S05 on all partitions : 
  //  PdsRow    
  //| IndexJoin nation IxN_NATIONKEY " BOUND $I1 $6 == "
      dynamic
    | next      

  stage S06 on all partitions : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) as C0_C_CUSTKEY $3
  //              , type VARCHAR ( 25 ) as C1_C_NAME $4
  //              , type DECIMAL ( 15 2 ) $8
  //              , type VARCHAR ( 15 ) $7
  //              , type VARCHAR ( 25 ) $12
  //              , type VARCHAR ( 40 ) $5
  //              , type VARCHAR ( 117 ) $10
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type VARCHAR ( 25 ) as C1_COL1 $K2
  //              , type DECIMAL ( 15 2 ) as C2_COL2 ) $2 sum
  //              , type DECIMAL ( 15 2 ) as C3_COL3 $K3
  //              , type VARCHAR ( 25 ) as C4_COL4 $K5
  //              , type VARCHAR ( 40 ) as C5_COL5 $K6
  //              , type VARCHAR ( 15 ) as C6_COL6 $K4
  //              , type VARCHAR ( 117 ) as C7_COL7 $K7 "
      dynamic
    | next      

  stage S07 on all partitions : 
  //  PdsRow    
  //| Sort      " type DECIMAL ( 15 2 ) $3 DESC "
  //| Limit      20
      dynamic
    | next      

  stage S08 on origin : 
  //  PdsRow    
  //| Sort      " type DECIMAL ( 15 2 ) $3 DESC "
  //| Limit      20
      dynamic
    | next      

  stage S09 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
+join_bloom_chain.sort_keep.topn_late.wire_pack:
```
(none)
```
</details>

#### Q11

Each cell: handler ms summed over the partitions, rows; the most ms of one partition; when the stage ran, ms from the start of the first stage (first call to end of the last call); when its last rows came; the most ms one partition spent at the end of its rows (a hash join probes there).

| Stage | all off | +join_bloom_chain.sort_keep.topn_late.wire_pack |
|---|---:|---:|

Optimiser lines (join filters, repartitioned GROUP BYs):

- all off: repart_gbyagg: GROUP BY 16: its rows are in the partition of key 2; repart_gbyagg: GROUP BY 16: not followed by its node and origin merges
- +join_bloom_chain.sort_keep.topn_late.wire_pack: repart_gbyagg: GROUP BY 16: its rows are in the partition of key 2; repart_gbyagg: GROUP BY 16: not followed by its node and origin merges

<details><summary>plans</summary>

all off:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      nation
  //| Inflate   nation
  //| Filter    " type BOOLEAN $2 'GERMANY' == "
  //| Project   " type INTEGER ( 19 ) as C0_N_NATIONKEY $1 "
    | dynamic
    | next      

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin supplier IxS_NATIONKEY " BOUND $I1 $1 == "
      dynamic keyed supplier IxS_NATIONKEY 0 1 0 0
    | next      broadcast

  stage S03 on all partitions : 
  //  PdsRow    
  //| IndexJoin partsupp IxPS_SUPPKEY " BOUND $I1 $1 == "
      dynamic keyed partsupp IxPS_SUPPKEY 0 1 0 1
    | next      

  stage S04 on all partitions : 
  //  PdsRow    
  //| Aggreg    "   type DECIMAL ( 19 2 ) as C0_COL0 ) $1 $2 casttype DECIMAL ( 19 2 ) casttype DECIMAL ( 19 2 ) CAST * sum "
      dynamic
    | next      

  stage S05 on all nodes : 
  //  PdsRow    
  //| Aggreg    "   type DECIMAL ( 19 2 ) as C0_COL0 ) $1 sum "
      dynamic
    | next      

  stage S06 on origin : 
  //  PdsRow    
  //| Aggreg    "   type DECIMAL ( 19 2 ) as C0_COL0 ) $1 sum "
      dynamic
    | next      

  stage S07 on origin : 
  //  PdsRow    
  //| Project   " type DECIMAL ( 19 2 ) as C0__CRLKEY_Q1_ $1 0.0001 * "
      dynamic
    | next      broadcast

  stage S08 on all partitions : 
  //  PdsRow    
  //| indexJoin nation IxN_NATIONKEY " BOUND $I1 "
  //| Filter    " type BOOLEAN $3 'GERMANY' == "
      dynamic
    | next      

  stage S09 on all partitions : 
  //  PdsRow    
  //| Project   "   type DECIMAL ( 19 2 ) as C0__CRLKEY_Q1_ $1
  //              , type INTEGER ( 19 ) as C1_N_NATIONKEY $2 "
      dynamic
    | next      

  stage S10 on all partitions : 
  //  PdsRow    
  //| IndexJoin supplier IxS_NATIONKEY " BOUND $I1 $2 == "
      dynamic keyed supplier IxS_NATIONKEY 1 2 0 0
    | next      broadcast

  stage S11 on all partitions : 
  //  PdsRow    
  //| IndexJoin partsupp IxPS_SUPPKEY " BOUND $I1 $2 == "
  //| GbyAgg    " groupBy
  //                type DECIMAL ( 19 2 ) $1
  //              , type INTEGER ( 19 ) as C0_PS_PARTKEY $2
  //              aggregates
  //                type DECIMAL ( 19 2 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_COL0 $K2
  //              , type DECIMAL ( 19 2 ) as C2_COL1 ) $3 $4 casttype DECIMAL ( 19 2 ) casttype DECIMAL ( 19 2 ) CAST * sum "
      dynamic keyed partsupp IxPS_SUPPKEY 1 2 0 1
    | next      

  stage S12 on all partitions : 
  //  PdsRow    
  //| filter    " type BOOLEAN $3 $1 > "
      dynamic
    | next      

  stage S13 on origin : 
  //  PdsRow    
  //| Sort      " type DECIMAL ( 19 2 ) $3 DESC "
      dynamic
    | next      

  stage S14 on origin : 
  //  PdsRow    
  //| Project   "   type INTEGER ( 19 ) as C0_COL0 $2
  //              , type DECIMAL ( 19 2 ) as C1_value $3 "
      dynamic
    | next      

  stage S15 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
+join_bloom_chain.sort_keep.topn_late.wire_pack:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      nation
  //| Inflate   nation
  //| Filter    " type BOOLEAN $2 'GERMANY' == "
  //| Project   " type INTEGER ( 19 ) as C0_N_NATIONKEY $1 "
    | dynamic
    | next      

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin supplier IxS_NATIONKEY " BOUND $I1 $1 == "
      dynamic keyed supplier IxS_NATIONKEY 0 1 0 0
    | next      broadcast

  stage S03 on all partitions : 
  //  PdsRow    
  //| IndexJoin partsupp IxPS_SUPPKEY " BOUND $I1 $1 == "
      dynamic keyed partsupp IxPS_SUPPKEY 0 1 0 1
    | next      

  stage S04 on all partitions : 
  //  PdsRow    
  //| Aggreg    "   type DECIMAL ( 19 2 ) as C0_COL0 ) $1 $2 casttype DECIMAL ( 19 2 ) casttype DECIMAL ( 19 2 ) CAST * sum "
      dynamic
    | next      

  stage S05 on all nodes : 
  //  PdsRow    
  //| Aggreg    "   type DECIMAL ( 19 2 ) as C0_COL0 ) $1 sum "
      dynamic
    | next      

  stage S06 on origin : 
  //  PdsRow    
  //| Aggreg    "   type DECIMAL ( 19 2 ) as C0_COL0 ) $1 sum "
      dynamic
    | next      

  stage S07 on origin : 
  //  PdsRow    
  //| Project   " type DECIMAL ( 19 2 ) as C0__CRLKEY_Q1_ $1 0.0001 * "
      dynamic
    | next      broadcast

  stage S08 on all partitions : 
  //  PdsRow    
  //| indexJoin nation IxN_NATIONKEY " BOUND $I1 "
  //| Filter    " type BOOLEAN $3 'GERMANY' == "
      dynamic
    | next      

  stage S09 on all partitions : 
  //  PdsRow    
  //| Project   "   type DECIMAL ( 19 2 ) as C0__CRLKEY_Q1_ $1
  //              , type INTEGER ( 19 ) as C1_N_NATIONKEY $2 "
      dynamic
    | next      

  stage S10 on all partitions : 
  //  PdsRow    
  //| IndexJoin supplier IxS_NATIONKEY " BOUND $I1 $2 == "
      dynamic keyed supplier IxS_NATIONKEY 1 2 0 0
    | next      broadcast

  stage S11 on all partitions : 
  //  PdsRow    
  //| IndexJoin partsupp IxPS_SUPPKEY " BOUND $I1 $2 == "
  //| GbyAgg    " groupBy
  //                type DECIMAL ( 19 2 ) $1
  //              , type INTEGER ( 19 ) as C0_PS_PARTKEY $2
  //              aggregates
  //                type DECIMAL ( 19 2 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_COL0 $K2
  //              , type DECIMAL ( 19 2 ) as C2_COL1 ) $3 $4 casttype DECIMAL ( 19 2 ) casttype DECIMAL ( 19 2 ) CAST * sum "
      dynamic keyed partsupp IxPS_SUPPKEY 1 2 0 1
    | next      

  stage S12 on all partitions : 
  //  PdsRow    
  //| filter    " type BOOLEAN $3 $1 > "
      dynamic
    | next      

  stage S13 on origin : 
  //  PdsRow    
  //| Sort      " type DECIMAL ( 19 2 ) $3 DESC "
      dynamic
    | next      

  stage S14 on origin : 
  //  PdsRow    
  //| Project   "   type INTEGER ( 19 ) as C0_COL0 $2
  //              , type DECIMAL ( 19 2 ) as C1_value $3 "
      dynamic
    | next      

  stage S15 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
</details>

#### Q12

Each cell: handler ms summed over the partitions, rows; the most ms of one partition; when the stage ran, ms from the start of the first stage (first call to end of the last call); when its last rows came; the most ms one partition spent at the end of its rows (a hash join probes there).

| Stage | all off | +join_bloom_chain.sort_keep.topn_late.wire_pack |
|---|---:|---:|

<details><summary>plans</summary>

all off:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      lineitem
  //| Inflate   lineitem
  //| Filter    " type BOOLEAN 'MAIL' 'SHIP' #2 $15 inList $12 $13 < and $11 $12 < and $13 DATE '1994-01-01' >= and $13 DATE '1995-01-01' < and "
  //| Project   "   type VARCHAR ( 10 ) as C0_L_SHIPMODE $15
  //              , type INTEGER ( 19 ) as C1_L_ORDERKEY $1 "
    | dynamic
    | next      broadcast

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin orders IxO_ORDERKEY " BOUND $I1 $2 == "
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 10 ) as C0_L_SHIPMODE $1
  //              aggregates
  //                type VARCHAR ( 10 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_COL1 } ) type INTEGER ( 19 ) $2 '1-URGENT' == $2 '2-HIGH' == or WHEN 1 THEN 0 ELSE ENDIF CASE sum
  //              , type INTEGER ( 19 ) as C2_COL2 } ) type INTEGER ( 19 ) $2 '1-URGENT' != $2 '2-HIGH' != and WHEN 1 THEN 0 ELSE ENDIF CASE sum "
      dynamic keyed orders IxO_ORDERKEY 1 2 1 1
    | next      

  stage S03 on all nodes : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 10 ) $1
  //              aggregates
  //                type VARCHAR ( 10 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_COL1 ) $2 sum
  //              , type INTEGER ( 19 ) as C2_COL2 ) $3 sum "
      dynamic
    | next      

  stage S04 on origin : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 10 ) $1
  //              aggregates
  //                type VARCHAR ( 10 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_high_line_count ) $2 sum
  //              , type INTEGER ( 19 ) as C2_low_line_count ) $3 sum "
      dynamic
    | next      

  stage S05 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
+join_bloom_chain.sort_keep.topn_late.wire_pack:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      lineitem
  //| Inflate   lineitem
  //| Filter    " type BOOLEAN 'MAIL' 'SHIP' #2 $15 inList $12 $13 < and $11 $12 < and $13 DATE '1994-01-01' >= and $13 DATE '1995-01-01' < and "
  //| Project   "   type VARCHAR ( 10 ) as C0_L_SHIPMODE $15
  //              , type INTEGER ( 19 ) as C1_L_ORDERKEY $1 "
    | dynamic
    | next      broadcast

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin orders IxO_ORDERKEY " BOUND $I1 $2 == "
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 10 ) as C0_L_SHIPMODE $1
  //              aggregates
  //                type VARCHAR ( 10 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_COL1 } ) type INTEGER ( 19 ) $2 '1-URGENT' == $2 '2-HIGH' == or WHEN 1 THEN 0 ELSE ENDIF CASE sum
  //              , type INTEGER ( 19 ) as C2_COL2 } ) type INTEGER ( 19 ) $2 '1-URGENT' != $2 '2-HIGH' != and WHEN 1 THEN 0 ELSE ENDIF CASE sum "
      dynamic keyed orders IxO_ORDERKEY 1 2 1 1
    | next      

  stage S03 on all nodes : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 10 ) $1
  //              aggregates
  //                type VARCHAR ( 10 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_COL1 ) $2 sum
  //              , type INTEGER ( 19 ) as C2_COL2 ) $3 sum "
      dynamic
    | next      

  stage S04 on origin : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 10 ) $1
  //              aggregates
  //                type VARCHAR ( 10 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_high_line_count ) $2 sum
  //              , type INTEGER ( 19 ) as C2_low_line_count ) $3 sum "
      dynamic
    | next      

  stage S05 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
</details>

#### Q13

Each cell: handler ms summed over the partitions, rows; the most ms of one partition; when the stage ran, ms from the start of the first stage (first call to end of the last call); when its last rows came; the most ms one partition spent at the end of its rows (a hash join probes there).

| Stage | all off | +join_bloom_chain.sort_keep.topn_late.wire_pack |
|---|---:|---:|

<details><summary>plans</summary>

all off:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      customer
  //| Inflate   customer // fused project
  //| Project   " type INTEGER ( 19 ) as C0_C_CUSTKEY $1 "
    | dynamic
    | next      

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin orders IxO_CUSTKEY " LEFT_OUTER BOUND $I1 $1 == "
  //            " type BOOLEAN C9_O_COMMENT '%special%requests%' 7 8 matchMiddle1 not "
  //| Project   "   type INTEGER ( 19 ) as C0_C_CUSTKEY $1
  //              , type INTEGER ( 19 ) as C1_O_ORDERKEY $2 "
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) as C0_C_CUSTKEY $1
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_COL1 ) $2 count "
      dynamic
    | next      

  stage S03 on origin : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) $2
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_custdist ) countAll "
      dynamic
    | next      

  stage S04 on origin : 
  //  PdsRow    
  //| Sort      " type INTEGER ( 19 ) $2 DESC , type INTEGER ( 19 ) $1 DESC "
      dynamic
    | next      

  stage S05 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
+join_bloom_chain.sort_keep.topn_late.wire_pack:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      customer
  //| Inflate   customer // fused project
  //| Project   " type INTEGER ( 19 ) as C0_C_CUSTKEY $1 "
    | dynamic
    | next      

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin orders IxO_CUSTKEY " LEFT_OUTER BOUND $I1 $1 == "
  //            " type BOOLEAN C9_O_COMMENT '%special%requests%' 7 8 matchMiddle1 not "
  //| Project   "   type INTEGER ( 19 ) as C0_C_CUSTKEY $1
  //              , type INTEGER ( 19 ) as C1_O_ORDERKEY $2 "
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) as C0_C_CUSTKEY $1
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_COL1 ) $2 count "
      dynamic
    | next      

  stage S03 on origin : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) $2
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type INTEGER ( 19 ) as C1_custdist ) countAll "
      dynamic
    | next      

  stage S04 on origin : 
  //  PdsRow    
  //| Sort      " type INTEGER ( 19 ) $2 DESC , type INTEGER ( 19 ) $1 DESC "
      dynamic
    | next      

  stage S05 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
</details>

#### Q14

Each cell: handler ms summed over the partitions, rows; the most ms of one partition; when the stage ran, ms from the start of the first stage (first call to end of the last call); when its last rows came; the most ms one partition spent at the end of its rows (a hash join probes there).

| Stage | all off | +join_bloom_chain.sort_keep.topn_late.wire_pack |
|---|---:|---:|

<details><summary>plans</summary>

all off:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      lineitem
  //| Inflate   lineitem
  //| Filter    " type BOOLEAN $11 DATE '1995-09-01' >= $11 DATE '1995-10-01' < and "
  //| Project   "   type DECIMAL ( 15 2 ) as C0_L_EXTENDEDPRICE $6
  //              , type DECIMAL ( 15 2 ) as C1_L_DISCOUNT $7
  //              , type INTEGER ( 19 ) as C2_L_PARTKEY $2 "
  //| Hash      "type INTEGER $3"
    | dynamic
    | next      hashcast

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin part IxP_PARTKEY " BOUND $I1 $3 == "
      dynamic keyed part IxP_PARTKEY 2 3 0 0
    | next      

  stage S03 on all partitions : 
  //  PdsRow    
  //| Aggreg    "   type DECIMAL ( 15 2 ) as C0_COL0 ) $1 1.00 $2 - * sum
  //              , type DECIMAL ( 19 2 ) as C1_COL1 } ) type DECIMAL ( 19 2 ) } $3 'PROMO%' 6 matchLeading WHEN $1 1.00 $2 - * THEN 0.00 ELSE ENDIF CASE sum "
      dynamic
    | next      

  stage S04 on all nodes : 
  //  PdsRow    
  //| Aggreg    "   type DECIMAL ( 15 2 ) as C0_COL0 ) $1 sum
  //              , type DECIMAL ( 19 2 ) as C1_COL1 ) $2 sum "
      dynamic
    | next      

  stage S05 on origin : 
  //  PdsRow    
  //| Aggreg    "   type DECIMAL ( 15 2 ) as C0_COL0 ) $1 sum
  //              , type DECIMAL ( 19 2 ) as C1_COL1 ) $2 sum "
      dynamic
    | next      

  stage S06 on origin : 
  //  PdsRow    
  //| Project   " type DECIMAL ( 15 2 ) as C0_promo_revenue 100.00 $2 * $1 / "
      dynamic
    | next      

  stage S07 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
+join_bloom_chain.sort_keep.topn_late.wire_pack:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      lineitem
  //| Inflate   lineitem
  //| Filter    " type BOOLEAN $11 DATE '1995-09-01' >= $11 DATE '1995-10-01' < and "
  //| Project   "   type DECIMAL ( 15 2 ) as C0_L_EXTENDEDPRICE $6
  //              , type DECIMAL ( 15 2 ) as C1_L_DISCOUNT $7
  //              , type INTEGER ( 19 ) as C2_L_PARTKEY $2 "
  //| Hash      "type INTEGER $3"
    | dynamic
    | next      hashcast

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin part IxP_PARTKEY " BOUND $I1 $3 == "
      dynamic keyed part IxP_PARTKEY 2 3 0 0
    | next      

  stage S03 on all partitions : 
  //  PdsRow    
  //| Aggreg    "   type DECIMAL ( 15 2 ) as C0_COL0 ) $1 1.00 $2 - * sum
  //              , type DECIMAL ( 19 2 ) as C1_COL1 } ) type DECIMAL ( 19 2 ) } $3 'PROMO%' 6 matchLeading WHEN $1 1.00 $2 - * THEN 0.00 ELSE ENDIF CASE sum "
      dynamic
    | next      

  stage S04 on all nodes : 
  //  PdsRow    
  //| Aggreg    "   type DECIMAL ( 15 2 ) as C0_COL0 ) $1 sum
  //              , type DECIMAL ( 19 2 ) as C1_COL1 ) $2 sum "
      dynamic
    | next      

  stage S05 on origin : 
  //  PdsRow    
  //| Aggreg    "   type DECIMAL ( 15 2 ) as C0_COL0 ) $1 sum
  //              , type DECIMAL ( 19 2 ) as C1_COL1 ) $2 sum "
      dynamic
    | next      

  stage S06 on origin : 
  //  PdsRow    
  //| Project   " type DECIMAL ( 15 2 ) as C0_promo_revenue 100.00 $2 * $1 / "
      dynamic
    | next      

  stage S07 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
</details>

#### Q15

Each cell: handler ms summed over the partitions, rows; the most ms of one partition; when the stage ran, ms from the start of the first stage (first call to end of the last call); when its last rows came; the most ms one partition spent at the end of its rows (a hash join probes there).

| Stage | all off | +join_bloom_chain.sort_keep.topn_late.wire_pack |
|---|---:|---:|

Optimiser lines (join filters, repartitioned GROUP BYs):

- all off: repart_gbyagg: GROUP BY 2: hash cast on key 1; repart_gbyagg: GROUP BY 2: not followed by its node and origin merges
- +join_bloom_chain.sort_keep.topn_late.wire_pack: repart_gbyagg: GROUP BY 2: hash cast on key 1; repart_gbyagg: GROUP BY 2: not followed by its node and origin merges

<details><summary>plans</summary>

all off:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      lineitem
  //| Inflate   lineitem
  //| Filter    " type BOOLEAN $11 DATE '1996-01-01' >= $11 DATE '1996-04-01' < and "
  //| Project   "   type INTEGER ( 19 ) as C0_L_SUPPKEY $3
  //              , type DECIMAL ( 15 2 ) as C1_L_EXTENDEDPRICE $6
  //              , type DECIMAL ( 15 2 ) as C2_L_DISCOUNT $7 "
  //| Hash      "type INTEGER $1"
    | dynamic
    | next      hashcast

  stage S02 on all partitions : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) as C0_L_SUPPKEY $1
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL1 ) $2 1.00 $3 - * sum "
      dynamic
    | next      

  stage S03 on origin : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) $1
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL1 ) $2 sum "
      dynamic
    | next      broadcast

  stage S04 on all partitions : 
  //  PdsRow    
  //| IndexJoin supplier IxS_SUPPKEY " BOUND $I1 $1 == "
      dynamic keyed supplier IxS_SUPPKEY 0 2 0 0
    | next      

  stage S05 on all partitions : 
  //  PdsRow    
  //| Sort      " type INTEGER ( 19 ) as C0_s_suppkey $1 ASC "
      dynamic
    | next      

  stage S06 on all nodes : 
  //  PdsRow    
  //| Sort      " type INTEGER ( 19 ) $1 ASC "
      dynamic
    | next      

  stage S07 on origin : 
  //  PdsRow    
  //| Sort      " type INTEGER ( 19 ) $1 ASC "
      dynamic
    | next      

  stage S08 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
+join_bloom_chain.sort_keep.topn_late.wire_pack:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      lineitem
  //| Inflate   lineitem
  //| Filter    " type BOOLEAN $11 DATE '1996-01-01' >= $11 DATE '1996-04-01' < and "
  //| Project   "   type INTEGER ( 19 ) as C0_L_SUPPKEY $3
  //              , type DECIMAL ( 15 2 ) as C1_L_EXTENDEDPRICE $6
  //              , type DECIMAL ( 15 2 ) as C2_L_DISCOUNT $7 "
  //| Hash      "type INTEGER $1"
    | dynamic
    | next      hashcast

  stage S02 on all partitions : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) as C0_L_SUPPKEY $1
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL1 ) $2 1.00 $3 - * sum "
      dynamic
    | next      

  stage S03 on origin : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type INTEGER ( 19 ) $1
  //              aggregates
  //                type INTEGER ( 19 ) as C0_COL0 $K1
  //              , type DECIMAL ( 15 2 ) as C1_COL1 ) $2 sum "
      dynamic
    | next      broadcast

  stage S04 on all partitions : 
  //  PdsRow    
  //| IndexJoin supplier IxS_SUPPKEY " BOUND $I1 $1 == "
      dynamic keyed supplier IxS_SUPPKEY 0 2 0 0
    | next      

  stage S05 on all partitions : 
  //  PdsRow    
  //| Sort      " type INTEGER ( 19 ) as C0_s_suppkey $1 ASC "
      dynamic
    | next      

  stage S06 on all nodes : 
  //  PdsRow    
  //| Sort      " type INTEGER ( 19 ) $1 ASC "
      dynamic
    | next      

  stage S07 on origin : 
  //  PdsRow    
  //| Sort      " type INTEGER ( 19 ) $1 ASC "
      dynamic
    | next      

  stage S08 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
</details>

#### Q16

Each cell: handler ms summed over the partitions, rows; the most ms of one partition; when the stage ran, ms from the start of the first stage (first call to end of the last call); when its last rows came; the most ms one partition spent at the end of its rows (a hash join probes there).

| Stage | all off | +join_bloom_chain.sort_keep.topn_late.wire_pack |
|---|---:|---:|

<details><summary>plans</summary>

all off:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      part
  //| Inflate   part
  //| Filter    " type BOOLEAN $4 'Brand#45' != $5 'MEDIUM POLISHED%' 16 matchLeading not and 49 14 23 45 19 3 36 9 #8 $6 inList and "
  //| Project   "   type VARCHAR ( 10 ) as C0_P_BRAND $4
  //              , type VARCHAR ( 25 ) as C1_P_TYPE $5
  //              , type INTEGER ( 19 ) as C2_P_SIZE $6
  //              , type INTEGER ( 19 ) as C3_P_PARTKEY $1 "
    | dynamic
    | next      

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin partsupp IxPS_PARTKEY " BOUND $I1 $4 == "
  //| Hash      "type INTEGER $4"
      dynamic keyed partsupp IxPS_PARTKEY 3 4 3 1
    | next      hashcast

  stage S03 on all partitions : 
  //  PdsRow    
  //| KeyNotExists supplier IxS_SUPPKEY " BOUND $I1 $4 == " " type BOOLEAN S_COMMENT '%Customer%Complaints%' 8 10 matchMiddle1 "
      dynamic
    | next      

  stage S04 on all partitions : 
  //  PdsRow    
  //| Project   "   type VARCHAR ( 10 ) as C0_P_BRAND $1
  //              , type VARCHAR ( 25 ) as C1_P_TYPE $2
  //              , type INTEGER ( 19 ) as C2_P_SIZE $3
  //              , type INTEGER ( 19 ) as C3_PS_SUPPKEY $4 "
      dynamic
    | next      

  stage S05 on all partitions : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 10 ) as C0_P_BRAND $1
  //              , type VARCHAR ( 25 ) as C1_P_TYPE $2
  //              , type INTEGER ( 19 ) as C2_P_SIZE $3
  //              , type INTEGER ( 19 ) as C3_PS_SUPPKEY $4
  //              aggregates
  //                type VARCHAR ( 10 ) as C0_COL0 $K1
  //              , type VARCHAR ( 25 ) as C1_COL1 $K2
  //              , type INTEGER ( 19 ) as C2_COL2 $K3
  //              , type INTEGER ( 19 ) as C3_COL3 $K4 "
      dynamic
    | next      

  stage S06 on all partitions : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 10 ) $1
  //              , type VARCHAR ( 25 ) $2
  //              , type INTEGER ( 19 ) $3
  //              aggregates
  //                type VARCHAR ( 10 ) as C0_COL0 $K1
  //              , type VARCHAR ( 25 ) as C1_COL1 $K2
  //              , type INTEGER ( 19 ) as C2_COL2 $K3
  //              , type INTEGER ( 19 ) as C3_supplier_cnt ) $4 count "
  //| Hash      "type VARCHAR $2"
      dynamic
    | next      hashcast

  stage S07 on all partitions : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 10 ) $1
  //              , type VARCHAR ( 25 ) $2
  //              , type INTEGER ( 19 ) $3
  //              aggregates
  //                type VARCHAR ( 10 ) as C0_COL0 $K1
  //              , type VARCHAR ( 25 ) as C1_COL1 $K2
  //              , type INTEGER ( 19 ) as C2_COL2 $K3
  //              , type INTEGER ( 19 ) as C3_supplier_cnt ) $4 SUM "
      dynamic
    | next      

  stage S08 on origin : 
  //  PdsRow    
  //| Sort      " type INTEGER ( 19 ) $4 DESC , type VARCHAR ( 10 ) $1 ASC , type VARCHAR ( 25 ) $2 ASC , type INTEGER ( 19 ) $3 ASC "
      dynamic
    | next      

  stage S09 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
+join_bloom_chain.sort_keep.topn_late.wire_pack:
```
Optimised pipeline:
pipeline unamed
  tag <optimised> = 1 endTag
  tag <singleEnd> = 1 endTag
begin

  stage S00 on origin : 
      start
    | pulse     once
    | next

  stage S01 on all partitions : 
      Scan      part
  //| Inflate   part
  //| Filter    " type BOOLEAN $4 'Brand#45' != $5 'MEDIUM POLISHED%' 16 matchLeading not and 49 14 23 45 19 3 36 9 #8 $6 inList and "
  //| Project   "   type VARCHAR ( 10 ) as C0_P_BRAND $4
  //              , type VARCHAR ( 25 ) as C1_P_TYPE $5
  //              , type INTEGER ( 19 ) as C2_P_SIZE $6
  //              , type INTEGER ( 19 ) as C3_P_PARTKEY $1 "
    | dynamic
    | next      

  stage S02 on all partitions : 
  //  PdsRow    
  //| IndexJoin partsupp IxPS_PARTKEY " BOUND $I1 $4 == "
  //| Hash      "type INTEGER $4"
      dynamic keyed partsupp IxPS_PARTKEY 3 4 3 1
    | next      hashcast

  stage S03 on all partitions : 
  //  PdsRow    
  //| KeyNotExists supplier IxS_SUPPKEY " BOUND $I1 $4 == " " type BOOLEAN S_COMMENT '%Customer%Complaints%' 8 10 matchMiddle1 "
      dynamic
    | next      

  stage S04 on all partitions : 
  //  PdsRow    
  //| Project   "   type VARCHAR ( 10 ) as C0_P_BRAND $1
  //              , type VARCHAR ( 25 ) as C1_P_TYPE $2
  //              , type INTEGER ( 19 ) as C2_P_SIZE $3
  //              , type INTEGER ( 19 ) as C3_PS_SUPPKEY $4 "
      dynamic
    | next      

  stage S05 on all partitions : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 10 ) as C0_P_BRAND $1
  //              , type VARCHAR ( 25 ) as C1_P_TYPE $2
  //              , type INTEGER ( 19 ) as C2_P_SIZE $3
  //              , type INTEGER ( 19 ) as C3_PS_SUPPKEY $4
  //              aggregates
  //                type VARCHAR ( 10 ) as C0_COL0 $K1
  //              , type VARCHAR ( 25 ) as C1_COL1 $K2
  //              , type INTEGER ( 19 ) as C2_COL2 $K3
  //              , type INTEGER ( 19 ) as C3_COL3 $K4 "
      dynamic
    | next      

  stage S06 on all partitions : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 10 ) $1
  //              , type VARCHAR ( 25 ) $2
  //              , type INTEGER ( 19 ) $3
  //              aggregates
  //                type VARCHAR ( 10 ) as C0_COL0 $K1
  //              , type VARCHAR ( 25 ) as C1_COL1 $K2
  //              , type INTEGER ( 19 ) as C2_COL2 $K3
  //              , type INTEGER ( 19 ) as C3_supplier_cnt ) $4 count "
  //| Hash      "type VARCHAR $2"
      dynamic
    | next      hashcast

  stage S07 on all partitions : 
  //  PdsRow    
  //| GbyAgg    " groupBy
  //                type VARCHAR ( 10 ) $1
  //              , type VARCHAR ( 25 ) $2
  //              , type INTEGER ( 19 ) $3
  //              aggregates
  //                type VARCHAR ( 10 ) as C0_COL0 $K1
  //              , type VARCHAR ( 25 ) as C1_COL1 $K2
  //              , type INTEGER ( 19 ) as C2_COL2 $K3
  //              , type INTEGER ( 19 ) as C3_supplier_cnt ) $4 SUM "
      dynamic
    | next      

  stage S08 on origin : 
  //  PdsRow    
  //| Sort      " type INTEGER ( 19 ) $4 DESC , type VARCHAR ( 10 ) $1 ASC , type VARCHAR ( 25 ) $2 ASC , type INTEGER ( 19 ) $3 ASC "
      dynamic
    | next      

  stage S09 on origin :
      output
    | sink
    | first

end ;

End of optimised pipeline
```
</details>

