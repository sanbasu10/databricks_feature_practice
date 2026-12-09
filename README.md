# databricks_feature_practice

Practice project for Databricks Lakeflow Spark Declarative Pipelines: a
retail point-of-sale feed for five regions (England, Ireland, Wales,
Scotland, Northern Ireland), loaded through bronze, silver and gold, with
CDC applied to transactions.

```
feed_generators/     Python scripts that write JSON test files to a UC volume
retail_pipeline/     Two declarative pipelines + Databricks Asset Bundle config
```

## 1. Feed generators

Each script writes JSON-array files under
`/Volumes/de_prod/dbx_landing_prod/landing/`.

| Script | Run | Folder(s) |
|---|---|---|
| `transaction_feed.py` | continuously (one file per region every 10 s) | `json_transaction_feed_england`, `_ireland`, `_wales`, `_scotland`, `_northern_ireland` |
| `product_feed.py` | once a day | `json_product_feed_1` |
| `store_feed.py` | once a day | `json_store_feed_1` |
| `customer_feed.py` | once a day | `json_customer_feed_1` |

- The scripts import `feed_common.py`, so keep the folder together.
- Run the three daily feeds once before the transaction feed, so
  transactions use real product, store and customer IDs.
- Stores and customers have a `county` and a `region`. Stores are spread
  evenly over the five regions (5 each at the start); each regional
  transaction feed sells only from its own region's stores.
- Daily feeds: the first run writes a full load; later runs write only new
  and changed records (`--mode snapshot` writes the full table instead).

### Transaction CDC events

Every transaction record carries `operation` and `operation_time`:

| operation | meaning |
|---|---|
| `INSERT` | a new sale |
| `UPDATE` | a correction to an earlier sale (quantity changed, line removed or added); the record is the full corrected sale |
| `DELETE` | the sale was voided |

Options: `--regions england,wales` (default: all five), `--update-pct 5`
and `--delete-pct 2` (CDC events per file, as a percent of new sales),
`--bad-record-pct 2` (invalid records, for expectations), `--late-pct 5`
(late data), `--run-minutes 30` / `--max-files 10` (stop automatically),
`--base-path <folder>` (write somewhere other than the volume).

## 2. Pipelines

| Pipeline | Mode | Source folder |
|---|---|---|
| `retail_transactions_stream` | continuous | `transformations/transactions_stream/` |
| `retail_master_and_gold` | triggered, daily job | `transformations/master_and_gold/` |

```
5 regional feeds --append flows--> bronze.transactions
                                        |
                       AUTO CDC (SCD1) -+-> silver.transactions          current state; voids removed
                       AUTO CDC (SCD2) -+-> silver.transactions_history  every version
                                        +-> silver.transactions_quarantine
                                                  |
   (triggered) silver.transaction_items <---------+  materialized view, one row per line
               bronze/silver products, stores, customers (AUTO CDC SCD2 / SCD1)
               gold: dim_*, fact_sales, daily_region_sales, daily_store_sales,
                     daily_product_sales, customer_summary
```

Schemas: `de_prod.dbx_bronze_prod`, `de_prod.dbx_silver_prod`,
`de_prod.dbx_gold_prod`. Features covered: Auto Loader, multiple append
flows into one table, expectations (drop / warn) with a quarantine table,
AUTO CDC with deletes (SCD Type 1 and 2), point-in-time joins,
materialized views.

### Deploy

1. Run `retail_pipeline/setup/00_create_schemas.sql` once. It also lists
   queries for checking the results.
2. From `retail_pipeline/`:
   ```bash
   databricks bundle deploy
   databricks bundle run retail_master_and_gold
   databricks bundle run retail_transactions_stream
   ```
   In the dev target the daily job's schedule is created paused; unpause
   it in the job's page.

Or create the two pipelines in the UI (Jobs & Pipelines → Create → ETL
pipeline) with the settings from the files in `retail_pipeline/resources/`.

### Notes

- Run the code only through a pipeline. In a notebook, `pyspark.pipelines`
  has no expectations or AUTO CDC, and `CREATE STREAMING TABLE` statements
  create standalone `ST-...` pipelines that take over table names.
- A continuous serverless pipeline is billed while it runs: stop it, and
  the transaction generator, when you finish practicing.
