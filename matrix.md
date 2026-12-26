## Optimiser switches on one build: +join_bloom_chain.sort_keep.topn_late.wire_pack

2 nodes, scale factor 100, 24 partitions per node. Configuration "all off" has every switch off; each next one turns one more on. "First" is the first run of each configuration (with the optimiser trace; the first configuration also decodes the columns into the cache). Only the queries whose plan differs were timed (best of 3, the configurations taking turns).

Load 74.8 s.

| Query | plan differs | all off first, ms | +join_bloom_chain.sort_keep.topn_late.wire_pack first, ms | all off best, ms | +join_bloom_chain.sort_keep.topn_late.wire_pack best, ms | change of the last | rows as "all off" | rows as DuckDB |
|---|---|---:|---:|---:|---:|---:|---|---|
| Q01 | yes | 5377 | 1393 | - | - |  | yes | yes |
| Q02 | yes | 9675 | 5928 | - | - |  | yes | yes |
| Q03 | yes | 11443 | 2205 | - | - |  | yes | yes |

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

