# databricks_feature_practice

Practice project for Databricks Lakeflow Spark Declarative Pipelines: a
retail point-of-sale feed, loaded through bronze, silver and gold layers.

```
feed_generators/     Python scripts that write JSON test files to a UC volume
retail_pipeline/     Two declarative pipelines + Databricks Asset Bundle config
```

## 1. Feed generators

Each script writes JSON-array files to
`/Volumes/de_prod/dbx_landing_prod/landing/<feed folder>/`.

| Script | Run | Folder |
|---|---|---|
| `transaction_feed.py` | continuously (one file every 10 s) | `json_transaction_feed_1` |
| `product_feed.py` | once a day | `json_product_feed_1` |
| `store_feed.py` | once a day | `json_store_feed_1` |
| `customer_feed.py` | once a day | `json_customer_feed_1` |

- The scripts import `feed_common.py`, so keep the folder together.
- Run the three daily feeds once before the transaction feed, so
  transactions use real product, store and customer IDs.
- The first daily run writes a full load; later runs write only new and
  changed records (`--mode snapshot` writes the full table instead).
- Practice options for the transaction feed: `--bad-record-pct 2`
  (invalid records, for expectations), `--late-pct 5` (late data, for
  watermarks), `--run-minutes 30` / `--max-files 10` (stop automatically).
- `--base-path <folder>` writes somewhere other than the volume.

## 2. Pipelines

| Pipeline | Mode | Source folder | Tables |
|---|---|---|---|
| `retail_transactions_stream` | continuous | `transformations/transactions_stream/` | bronze `transactions`; silver `transactions`, `transaction_items`, `transactions_quarantine` |
| `retail_master_and_gold` | triggered, daily job | `transformations/master_and_gold/` | bronze + silver `products`, `stores`, `customers`; gold `dim_*`, `fact_sales`, `daily_store_sales`, `daily_product_sales`, `customer_summary` |

Schemas: `de_prod.dbx_bronze_prod`, `de_prod.dbx_silver_prod`,
`de_prod.dbx_gold_prod`. Features covered: Auto Loader, expectations
(drop / warn) with a quarantine table, watermark deduplication, AUTO CDC
(SCD Type 1 and 2), point-in-time joins, materialized views.

### Deploy

1. Run `retail_pipeline/setup/00_create_schemas.sql` once.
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
