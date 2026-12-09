"""
SILVER transactions -> de_prod.dbx_silver_prod
Part of the CONTINUOUS pipeline (retail_transactions_stream): new
transaction files flow bronze -> silver within seconds of landing.

  transactions             one row per transaction, typed, deduplicated,
                           header data-quality rules applied
  transaction_items        one row per scanned line item, item rules applied
  transactions_quarantine  every bronze line that broke a rule, with the
                           names of the rules it broke

Expectation actions used here:
  @dp.expect_all_or_drop -> bad rows are dropped; counts appear in the
                            pipeline UI and event log.
The quarantine table keeps the dropped rows so you can inspect them.

Flow of this file:
  STEP 1  Settings
  STEP 2  Data-quality rules, written once as SQL expressions
  STEP 3  silver.transactions        bronze -> typed, deduplicated, checked
  STEP 4  silver.transaction_items   explode products into line items
  STEP 5  silver.transactions_quarantine   keep the rows that failed

  bronze.transactions --> silver.transactions --> silver.transaction_items
          |
          +-----------> silver.transactions_quarantine
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

# -----------------------------------------------------------------------------
# STEP 1: settings (from the pipeline configuration)
# -----------------------------------------------------------------------------
BRONZE = spark.conf.get("bronze_schema", "de_prod.dbx_bronze_prod")
SILVER = spark.conf.get("silver_schema", "de_prod.dbx_silver_prod")

# -----------------------------------------------------------------------------
# STEP 2: data-quality rules
# -----------------------------------------------------------------------------
# Each rule is {name: SQL boolean expression}. A row passes when the
# expression is TRUE. The names appear in the pipeline UI's data-quality
# tab and in the event log, with pass/fail counts per rule.
#
# The rules are kept in dicts so the same definitions drive both the
# expectations (STEP 3/4) and the quarantine table (STEP 5). They can't
# drift apart.

# Rules about the transaction as a whole (the "header").
HEADER_RULES = {
    "valid_transaction_id": "transaction_id IS NOT NULL",
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_store_id": "store_id IS NOT NULL",
    "valid_billing_time": "billing_ts IS NOT NULL",   # NULL if billing_time didn't parse
    "has_products": "products IS NOT NULL AND size(products) > 0",
}

# Rules about one scanned product line.
ITEM_RULES = {
    "valid_product_id": "product_id IS NOT NULL",
    "positive_product_count": "product_count IS NOT NULL AND product_count > 0",
    "scanned_before_billing": "scan_ts IS NOT NULL AND scan_ts <= billing_ts",
}


# -----------------------------------------------------------------------------
# STEP 3: silver.transactions (header level)
# -----------------------------------------------------------------------------
# Decorators apply bottom-up, but read them as:
#   "a streaming table named silver.transactions, whose rows must pass all
#    HEADER_RULES; rows that fail are dropped."
# cluster_by = liquid clustering on billing_date. It physically groups
# rows by date, so queries that filter on a date range read fewer files.
@dp.table(name=f"{SILVER}.transactions",
          comment="Clean, deduplicated transactions (header level).",
          table_properties={"quality": "silver"},
          cluster_by=["billing_date"])
@dp.expect_all_or_drop(HEADER_RULES)
def silver_transactions():
    return (
        # 3a. Read bronze as a STREAM: each update sees only rows added to
        #     bronze since the last update.
        spark.readStream.table(f"{BRONZE}.transactions")
        # 3b. Convert the string "2026-12-09 14:05:31" to a real TIMESTAMP.
        #     A value that can't be parsed becomes NULL, and the
        #     valid_billing_time rule then drops the row.
        .withColumn("billing_ts", F.to_timestamp("billing_time"))
        # 3c. Remove duplicates (the same transaction_id delivered twice).
        #     A stream can't remember every ID forever, so a WATERMARK sets
        #     how long to remember: here, IDs seen within 3 hours (in
        #     billing time) of the latest data. The generator's late data
        #     is at most 2 hours late, so 3 hours covers it. Older state is
        #     discarded automatically.
        .withWatermark("billing_ts", "3 hours")
        #     The event-time column (billing_ts) has to be part of the dedup
        #     key, or the watermark can't clean up state.
        .dropDuplicates(["transaction_id", "billing_ts"])
        # 3d. Choose and order the output columns. billing_date is added for
        #     clustering and for easy daily grouping later.
        .select(
            "transaction_id", "customer_id", "store_id", "billing_ts",
            F.to_date("billing_ts").alias("billing_date"),
            "products", "_source_file", "_ingested_at",
        )
    )
    # 3e. (done by the decorator) HEADER_RULES are checked against these
    #     output columns, and failing rows are dropped before the write.


# -----------------------------------------------------------------------------
# STEP 4: silver.transaction_items (line-item level)
# -----------------------------------------------------------------------------
# Reads silver.transactions, not bronze, so it only gets transactions that
# are already deduplicated and passed the header rules. Then ITEM_RULES
# drop individual bad lines. A transaction with one bad line keeps its
# good lines.
@dp.table(name=f"{SILVER}.transaction_items",
          comment="One row per scanned product line.",
          table_properties={"quality": "silver"},
          cluster_by=["billing_date"])
@dp.expect_all_or_drop(ITEM_RULES)
def silver_transaction_items():
    return (
        spark.readStream.table(f"{SILVER}.transactions")
        # 4a. posexplode turns the products array into rows: a transaction
        #     with 5 products becomes 5 rows. It also returns each
        #     element's position (line_pos, starting at 0), which gives
        #     every line a stable number within its transaction.
        .select(
            "transaction_id", "customer_id", "store_id", "billing_ts", "billing_date",
            F.posexplode("products").alias("line_pos", "item"),
        )
        # 4b. Unpack the struct fields into ordinary columns and convert
        #     scan_time to a timestamp. (transaction_id, line_no) is the
        #     unique key of this table.
        .select(
            "transaction_id",
            (F.col("line_pos") + 1).alias("line_no"),      # 1-based line number
            "customer_id", "store_id", "billing_ts", "billing_date",
            F.col("item.product_id").alias("product_id"),
            F.col("item.product_count").alias("product_count"),
            F.to_timestamp("item.scan_time").alias("scan_ts"),
        )
    )


# -----------------------------------------------------------------------------
# STEP 5: silver.transactions_quarantine
# -----------------------------------------------------------------------------
# Expectations with DROP only *count* the bad rows. This table *keeps* them
# so you can see exactly what was wrong. It reads bronze directly and
# applies the opposite filter: rows where at least one rule FAILED.
@dp.table(name=f"{SILVER}.transactions_quarantine",
          comment="Bronze line items that broke at least one rule, with failed_rules.",
          table_properties={"quality": "quarantine"})
def silver_transactions_quarantine():
    # 5a. Check header and item rules together, at line-item level.
    all_rules = {**HEADER_RULES, **ITEM_RULES}

    # 5b. Shape bronze rows like the silver tables, so the rule expressions
    #     find the same column names (billing_ts, product_id, scan_ts...).
    df = (
        spark.readStream.table(f"{BRONZE}.transactions")
        .withColumn("billing_ts", F.to_timestamp("billing_time"))
        # posexplode_OUTER (not posexplode) keeps a transaction whose
        # products array is empty or NULL, as one row with NULL item, so
        # the has_products failure is still captured.
        .select("*", F.posexplode_outer("products").alias("line_pos", "item"))
        .withColumn("product_id", F.col("item.product_id"))
        .withColumn("product_count", F.col("item.product_count"))
        .withColumn("scan_ts", F.to_timestamp("item.scan_time"))
    )

    # 5c. Build failed_rules: an array of the names of the rules this row broke.
    #     - F.expr(rule)      evaluates the SQL text of one rule
    #     - coalesce(..., F)  a rule that evaluates to NULL counts as FAILED
    #     - when(~passed, n)  gives the rule name if it failed, else NULL
    #     - array_compact     removes the NULLs, leaving only failed names
    #     Example result: ["valid_customer_id", "scanned_before_billing"]
    failed = F.array_compact(F.array(*[
        F.when(~F.coalesce(F.expr(rule), F.lit(False)), F.lit(name))
        for name, rule in all_rules.items()
    ]))

    # 5d. Keep only rows that failed something, and output the original raw
    #     values (strings, as received) plus the reasons.
    return (
        df.withColumn("failed_rules", failed)
        .where(F.size("failed_rules") > 0)
        .select(
            "transaction_id", (F.col("line_pos") + 1).alias("line_no"),
            "customer_id", "store_id", "billing_time", "product_id",
            "product_count", F.col("item.scan_time").alias("scan_time"),
            "failed_rules", "_source_file", "_ingested_at",
        )
    )
