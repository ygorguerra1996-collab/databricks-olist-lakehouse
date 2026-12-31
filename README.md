# Olist Lakehouse: Databricks + PySpark + AI/Dashboards with Genie

![CI](https://github.com/ygorguerra1996-collab/databricks-olist-lakehouse/actions/workflows/ci.yml/badge.svg)

An end-to-end lakehouse pipeline built on **Databricks Free Edition**, using **PySpark**, **Delta Lake**, **Auto Loader** and **Unity Catalog**. It ingests the Brazilian Olist e-commerce dataset, models it in a bronze / silver / gold (medallion) architecture, and ships with data quality checks, unit tests, CI and a Databricks Job.

## Business context

You are the data engineer at a Brazilian marketplace. Leadership wants to answer three questions:

1. How do GMV and average ticket evolve by month, category and state?
2. Which sellers deliver late, and how much does it hurt their review scores?
3. Do customers come back to buy again? What is the retention by first-purchase cohort?

**Dataset:** [Olist Brazilian E-Commerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (Kaggle), 9 relational CSV files, ~100k orders from 2016 to 2018.

## Dashboard

This dashboard was developed in Databricks with Genie AI (in only 1 day). It seeks to answer a part of the business questions, giving an overview of the business, while the queries below in this README answer the rest of them

![dash](docs/dashboard-ready.png)

Note: Sellers with less than 3 late deliveries were excluded from the graph in order to bring more impactfull cases to the business. Avoiding to bring noise to the graph (i.e. sellers with 1 sell and 1 delay)

## Architecture

```mermaid
flowchart LR
    A[Kaggle CSVs<br/>Unity Catalog Volume] --> B[Landing<br/>orders split by month]
    B -->|Auto Loader| C[(Bronze<br/>raw Delta tables)]
    A -->|spark.read| C
    C -->|clean, dedupe, MERGE| D[(Silver<br/>clean tables + enriched)]
    D -->|validate| Q[(quarantine)]
    D -->|aggregate| E[(Gold<br/>revenue, sellers, cohorts)]
    E --> F[Checks<br/>asserts on gold]
```

The whole pipeline runs as a **Databricks Job** with four chained tasks: `bronze → silver → gold → checks`.

![Job graph](docs/job-graph.png)

### Layers

| Layer | Tables | What happens |
|---|---|---|
| Landing | `landing.raw` volume | Raw CSVs; `orders` is split into monthly files to simulate data arriving over time |
| Bronze | 9 tables | Raw data as ingested, plus audit columns (`_ingested_at`, `_source_file`). `orders` is loaded incrementally with Auto Loader |
| Silver | `orders`, `order_items`, `customers`, `sellers`, `products`, `reviews`, `order_items_enriched`, `quarantine` | Types fixed, duplicates removed, categories translated, one denormalized item-level table, invalid rows isolated |
| Gold | `revenue_monthly`, `seller_performance`, `customer_cohorts`, `pipeline_runs` | Business-ready aggregates that answer the three questions |

### Data lineage

![Unity Catalog lineage](docs/lineage.png)

## Repository structure

```
├── notebooks/
│   ├── 00_setup              # catalog, schemas, volume
│   ├── 01_simulate_landing   # splits orders into monthly files
│   ├── 02_bronze             # Auto Loader + static table loads
│   ├── 03_silver             # cleaning, MERGE, enriched table, quarantine
│   ├── 04_gold               # the three gold tables
│   ├── 05_optimization       # broadcast vs sort-merge, liquid clustering
│   ├── 06_new_batch          # simulates a new batch of orders arriving
│   └── 07_checks             # data quality asserts (last task of the Job)
├── src/
│   └── quality.py            # reusable validation function
├── tests/                    # pytest unit tests
├── dags/                     # reserved for the Airflow phase
├── docs/                     # screenshots
├── .github/workflows/ci.yml  # lint + tests on every push and pull request
├── pytest.ini
└── requirements-dev.txt
```

## Key features

### Incremental ingestion with Auto Loader
`orders` is split into one CSV per month and ingested with `cloudFiles` using `trigger(availableNow=True)`. A checkpoint records which files were already read, so re-running never duplicates rows and a new file only adds its own rows.

### Idempotent loads with `MERGE INTO`
`silver.orders` is upserted by `order_id`. To prove it, a new batch of 100 orders was dropped into the landing zone:

| Metric | Value |
|---|---|
| Rows inserted | 100 |
| Rows updated (same values) | 99,441 |
| Final row count | 99,541 |

### Time travel and recovery

All canceled orders were deleted on purpose (625 rows, table dropped to 98,916). `RESTORE TABLE ... TO VERSION AS OF 3` brought the table back to 99,541 rows.

### Time travel

Table below shows the timetravel with the delete and later the restore
![Delta history](docs/history.png)

### Delete
![After delete](docs/count_after_delete.png)

### Restore
![After restore](docs/count_after_restore.png)

### Data quality: two layers
- **Row-level validation** (`src/quality.py`): a reusable `validate(df, rules)` function that takes rules written as SQL expressions and splits a DataFrame into valid rows and invalid rows. Invalid rows carry the list of rules they broke and go to `silver.quarantine`. The Olist data is clean, so the quarantine is empty in the real run; the unit tests prove the function works on dirty data.
- **Table-level checks** (`07_checks`): 10 asserts on the gold tables, run as the last task of the Job. If any fails, the task fails and the Job turns red.

![Checks output](docs/checks-output.png)

### Tests and CI
10 `pytest` tests cover the validation function: valid rows, negative / zero / null prices, null IDs, rows breaking two rules, row-count conservation and a date rule. GitHub Actions runs `ruff` and `pytest` on every push to `main` and every pull request.

### Parameterized notebooks
Every pipeline notebook reads two widgets, `catalog` and `run_date`, so nothing is hard-coded. The Job passes them as job parameters. Each notebook logs its run in `gold.pipeline_runs`.

## Spark optimization

### Broadcast join vs sort-merge join
Join between `order_items` (112k rows) and `sellers` (~3k rows), counting the result, 2nd run:

| Strategy | Time | Plan |
|---|---|---|
| Sort-merge (`hint("merge")`) | 0.91 s | `SortMergeJoin` with 2 shuffles (`hashpartitioning(seller_id, 16)`) and 2 sorts |
| Broadcast (`F.broadcast`) | 0.75 s | `PhotonBroadcastHashJoin`, no shuffle or sort on the large table |

Broadcast was ~18% faster. In the sort-merge plan, Photon reported that it does not support the `SortMergeJoin` node, so that step ran on standard Spark. The broadcast join ran fully on Photon. With tables this small the absolute difference is minor; it grows with data volume because the shuffle moves more data.

### Liquid clustering
Table `order_items_enriched`, clustered by `order_month`. Query: GMV by category filtered on `order_month = '2017-11'`, 2nd run:

| | Before | After |
|---|---|---|
| Time | 0.47 s | 0.45 s |
| `numFiles` | 1 | 1 |
| `clusteringColumns` | empty | `order_month` |

Almost no difference, as expected: with 112k rows in a single file there are no files to skip. The gain shows up on tables with many files and millions of rows, where Spark reads only the files for the filtered month.

## Modeling decisions

- **Auto Loader only for `orders`.** It is the only table that receives data over time. The other eight are static reference data, loaded once with `spark.read`.
- **Bronze keeps raw values.** Columns stay as text, with audit columns added. Types are fixed in silver.
- **`MERGE` only on `silver.orders`.** It is the only table fed incrementally. The other silver and gold tables are rebuilt with `overwrite`, which is idempotent and cheap at this size.
- **`order_items_enriched` lives in silver.** It acts as an intermediate layer that all three gold tables read from, so joins are not repeated. The alternative (a star-schema fact table in gold) is a valid next step.
- **One review per order.** Olist allows several reviews per order. A `row_number` keeps only the most recent one, which stops the join from multiplying rows and inflating GMV.
- **GMV definition.** Sum of `price` per item, excluding freight, over orders that are not `canceled` or `unavailable`. The month is the purchase month.
- **Delay definition.** Only `delivered` orders with a delivery date. A delay is `delivered date − estimated date` greater than 0. `pct_atraso` counts distinct orders (not items) on both sides of the ratio. Average delay days only considers late orders.
- **Seller ranking.** `rank_atraso = 1` is the best seller (lowest late percentage, ties broken by order volume, then by average review score). Sellers with few orders are kept in the table; filter on `count_of_orders` when consuming it.
- **Cohorts.** Customers are identified by `customer_unique_id` (`customer_id` changes on every order). Return windows are cumulative (30 / 60 / 90 days after the first purchase), and a second purchase on the same day does not count as a return.

## Answers to the business questions

### 1. Revenue by month, category and state

```sql
SELECT order_month, category, customer_state, GMV, count_of_orders, ticket
FROM portfolio.gold.revenue_monthly
WHERE order_month = '2017-11'
ORDER BY GMV DESC
LIMIT 10;
```

![GMV query result](docs/query_gmv.png)

### 2. Late sellers and their impact on reviews



```sql
SELECT seller_id, seller_state, count_of_orders, pct_atraso, media_dias_atraso, nota_media
FROM portfolio.gold.seller_performance
WHERE count_of_orders >= 50
ORDER BY pct_atraso DESC
LIMIT 10;
```
![sellers result](docs/sellers_result.png)


```sql
SELECT
  CASE WHEN order_delivered_customer_date > order_estimated_delivery_date
       THEN 'late' ELSE 'on_time' END AS delivery,
  COUNT(DISTINCT order_id) AS orders,
  ROUND(AVG(review_score), 2) AS avg_review_score
FROM portfolio.silver.order_items_enriched
WHERE order_status = 'delivered'
  AND order_delivered_customer_date IS NOT NULL
GROUP BY 1;
```

![late deliveries](docs/late.png)

### 3. Customer retention by cohort

```sql
SELECT mes_de_cohort_primeiro_pedido AS cohort_month,
       total_clientes_inicial AS customers,
       pct_30d, pct_60d, pct_90d
FROM portfolio.gold.customer_cohorts
ORDER BY cohort_month;
```

![retention](docs/cohort.png)

```sql
SELECT ROUND(SUM(voltou_90d) / SUM(total_clientes_inicial) * 100, 2) AS pct_returned_within_90d
FROM portfolio.gold.customer_cohorts;
```
![general](docs/general_retention.png)


## How to run

1. Create a [Databricks Free Edition](https://www.databricks.com/learn/free-edition) account.
2. Link your GitHub account (Settings → Linked accounts) and create a **Git folder** pointing to this repo.
3. Download the [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) from Kaggle and unzip it.
4. Run `notebooks/00_setup` to create the catalog, schemas and volume.
5. Upload the 9 CSVs to the volume at `/Volumes/portfolio/landing/raw/data/` (Catalog Explorer → `portfolio` → `landing` → `raw` → Upload to this volume).
6. Run `notebooks/01_simulate_landing` to split `orders` into monthly files.
7. Create a Job with four notebook tasks in this order, each depending on the previous one: `02_bronze` → `03_silver` → `04_gold` → `07_checks`. Compute: Serverless. Add the job parameters `catalog = portfolio` and `run_date` (optional), then click **Run now**.
8. To simulate a new batch, run `notebooks/06_new_batch`, then run the Job again.

To run the tests locally:

```bash
pip install -r requirements-dev.txt
pytest -v
```

Free Edition limits to keep in mind: serverless compute only, a daily compute quota, and restricted outbound internet (which is why the dataset is uploaded manually).

## Limitations and next steps

- **Airflow orchestration (next phase).** The Databricks Job is already shaped as a DAG. Each notebook is one task, takes `catalog` and `run_date` as parameters and is idempotent, so Airflow can trigger the Job (or each task) on a schedule and backfill past dates. The `dags/` folder is reserved for it.
- **`run_date` is only logged for now.** It is recorded in `gold.pipeline_runs` but does not yet filter which data is processed. Next step: process only the `year_month` folder matching the date.
- **Review score weighting.** `nota_media` is averaged per item, so an order with several items counts its score several times. Deduplicating by order first would fix it.
- **Gold tables use full `overwrite`.** Fine at this size; incremental gold loads would be the next step for larger volumes.
- **Possible extensions:** Lakeflow Spark Declarative Pipelines with expectations, an AI/BI dashboard on the gold tables, Databricks Asset Bundles to deploy the Job as code, and Unity Catalog governance (comments, tags, grants).
