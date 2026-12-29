# databricks-olist-lakehouse
## Spark Optimization

![CI](https://github.com/ygorguerra1996-collab/databricks-olist-lakehouse/actions/workflows/ci.yml/badge.svg)


### Broadcast join vs sort-merge join
Join between `order_items` (112k rows) and `sellers` (~3k rows), counting the result, 2nd run:

| Strategy | Time | Plan |
|---|---|---|
| Sort-merge (`hint("merge")`) | 0.91 s | `SortMergeJoin` with 2 shuffles (`hashpartitioning(seller_id, 16)`) and 2 sorts |
| Broadcast (`F.broadcast`) | 0.75 s | `PhotonBroadcastHashJoin`, no shuffle or sort on the large table |

Broadcast was ~18% faster. In the sort-merge plan, Photon reported that it does not support the `SortMergeJoin` node, so that step ran on standard Spark. The broadcast join ran fully on Photon.
With tables this small, the absolute difference is minor. It grows with data volume, because the shuffle moves more data.

### Liquid clustering
Table `order_items_enriched`, clustered by `order_month`. Query: GMV by category filtered on `order_month = '2017-11'`, 2nd run:

| | Before | After |
|---|---|---|
| Time | 0.47 s | 0.45 s |
| `numFiles` | 1 | 1 |
| `clusteringColumns` | empty | `order_month` |

Almost no difference, as expected: with 112k rows in a single file, there are no files to skip.
The gain shows up on tables with many files and millions of rows, where Spark reads only the files for the filtered month.

## Delta Lake: incremental load and time travel

**Incremental MERGE:** a new batch of 100 orders was dropped into the landing zone. Auto Loader picked up only the new file, and `MERGE INTO` on `silver.orders` inserted 100 rows and updated 99,441 (same values). Total: 99,541.

**Time travel:** I deleted all canceled orders on purpose (625 rows, table dropped to 98,916), then ran `RESTORE TABLE ... TO VERSION AS OF 3` and the table returned to 99,541 rows.

![History](docs/history.png)
![Delete](docs/delete.png)
![After delete](docs/count_after_delete.png)
![After restore](docs/count after restore.png)
