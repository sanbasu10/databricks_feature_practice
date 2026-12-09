"""
SILVER transactions with AUTO CDC -> de_prod.dbx_silver_prod
Part of the CONTINUOUS pipeline (retail_transactions_stream).

  transactions_cdc_clean   (temporary view) typed CDC events that passed
                           the header data-quality rules
  transactions             SCD Type 1: the CURRENT state of each sale.
                           UPDATEs overwrite it, DELETEs (voids) remove it.
  transactions_history     SCD Type 2: every version of each sale, with
                           __START_AT / __END_AT. A void closes the last
                           version instead of removing it.
  transactions_quarantine  every bronze line that broke a rule, with the
                           names of the rules it broke

  bronze.transactions --> transactions_cdc_clean --AUTO CDC (SCD1)--> silver.transactions
          |                          |
          |                          +------------AUTO CDC (SCD2)--> silver.transactions_history
          +-----------------------------------------------------> silver.transactions_quarantine

Example: TXN_1 is sold (INSERT), corrected (UPDATE: quantity 2 -> 3),
then voided (DELETE):
  transactions          after INSERT: 1 row; after UPDATE: same row, qty 3;
                        after DELETE: no row
  transactions_history  v1 qty 2 (closed at UPDATE), v2 qty 3 (closed at DELETE)

Line items (transaction_items) are built from silver.transactions by the
triggered pipeline: an AUTO CDC target changes in place, so it can't be
read as an append-only stream.

Flow of this file:
  STEP 1  Settings
  STEP 2  Data-quality rules, written once as SQL expressions
  STEP 3  Clean, typed CDC source view (expectations drop bad events)
  STEP 4  silver.transactions          AUTO CDC, SCD Type 1, deletes applied
  STEP 5  silver.transactions_history  AUTO CDC, SCD Type 2
  STEP 6  silver.transactions_quarantine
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
# Each rule is {name: SQL boolean expression}; a row passes when it's TRUE.
# The same dicts drive the expectations and the quarantine table, so the
# two can't drift apart.

# Rules about the event / transaction as a whole. An event failing these
# can't be applied safely (no key, no sequence value, unknown operation).
HEADER_RULES = {
    "valid_transaction_id": "transaction_id IS NOT NULL",
    "valid_operation": "operation IN ('INSERT', 'UPDATE', 'DELETE')",
    "valid_operation_time": "operation_ts IS NOT NULL",   # NULL if it didn't parse
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_store_id": "store_id IS NOT NULL",
    "valid_billing_time": "billing_ts IS NOT NULL",
    "has_products": "products IS NOT NULL AND size(products) > 0",
}

# Rules about one scanned line. They're applied per line in
# silver.transaction_items (triggered pipeline), which drops only the bad
# line and keeps the rest of the sale. Here they're used for the
# quarantine table only. Keep both copies of these rules in sync.
ITEM_RULES = {
    "valid_product_id": "product_id IS NOT NULL",
    "positive_product_count": "product_count IS NOT NULL AND product_count > 0",
    "scanned_before_billing": "scan_ts IS NOT NULL AND scan_ts <= billing_ts",
}


# -----------------------------------------------------------------------------
# STEP 3: clean, typed CDC source
# -----------------------------------------------------------------------------
# A temporary view exists only inside this pipeline (it's not published to
# Unity Catalog). Both AUTO CDC flows below read from it, so cleaning and
# the expectations happen once.
@dp.temporary_view()
@dp.expect_all_or_drop(HEADER_RULES)
def transactions_cdc_clean():
    return (
        # Stream of new CDC events from all five regions.
        spark.readStream.table(f"{BRONZE}.transactions")
        # String -> TIMESTAMP. operation_time keeps its milliseconds.
        .withColumn("billing_ts", F.to_timestamp("billing_time"))
        .withColumn("operation_ts", F.to_timestamp("operation_time"))
        # Standardize so "update" or " UPDATE" still count as UPDATE.
        .withColumn("operation", F.upper(F.trim("operation")))
        .select(
            "transaction_id", "region", "source_feed", "store_id", "customer_id",
            "billing_ts", F.to_date("billing_ts").alias("billing_date"),
            "products", "operation", "operation_ts", "_source_file", "_ingested_at",
        )
    )


# -----------------------------------------------------------------------------
# STEP 4: silver.transactions (current state, SCD Type 1)
# -----------------------------------------------------------------------------
# 4a. Declare the target. AUTO CDC needs it to exist; the flow fills it.
dp.create_streaming_table(
    name=f"{SILVER}.transactions",
    comment="Current state of each transaction (CDC applied; voided sales removed).",
    table_properties={"quality": "silver"},
    cluster_by=["billing_date", "region"],
)

# 4b. The AUTO CDC flow: a MERGE per event, by key.
#   keys              which column identifies "the same transaction"
#   sequence_by       which event is newer. Events are ordered by
#                     operation_ts, NOT by arrival: if an UPDATE's file
#                     lands after a newer UPDATE's, the older one is
#                     ignored. A re-delivered event (same key, same
#                     sequence) changes nothing, so duplicates are handled
#                     too.
#   apply_as_deletes  events matching this condition DELETE the row.
#                     The key is remembered for a while as a "tombstone",
#                     so an older event for it arriving late can't bring it
#                     back.
#   stored_as_scd_type=1  keep only the latest version.
dp.create_auto_cdc_flow(
    target=f"{SILVER}.transactions",
    source="transactions_cdc_clean",
    keys=["transaction_id"],
    sequence_by=F.col("operation_ts"),
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    stored_as_scd_type=1,
)


# -----------------------------------------------------------------------------
# STEP 5: silver.transactions_history (every version, SCD Type 2)
# -----------------------------------------------------------------------------
# Same source, same keys and ordering, but history is kept: each UPDATE
# closes the current version (sets __END_AT) and opens a new one; a DELETE
# closes the last version. Use it to audit corrections and voids, e.g.
#   SELECT * FROM transactions_history WHERE transaction_id = 'TXN_...'
#   ORDER BY __START_AT
dp.create_streaming_table(
    name=f"{SILVER}.transactions_history",
    comment="Every version of each transaction (SCD Type 2), including voided ones.",
    table_properties={"quality": "silver"},
    cluster_by=["billing_date", "region"],
)

dp.create_auto_cdc_flow(
    target=f"{SILVER}.transactions_history",
    source="transactions_cdc_clean",
    keys=["transaction_id"],
    sequence_by=F.col("operation_ts"),
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    stored_as_scd_type=2,
    # Every column is tracked, so each applied UPDATE opens a new version.
    # A re-delivered event (same key and operation_ts) is ignored, so
    # duplicates don't create versions.
)


# -----------------------------------------------------------------------------
# STEP 6: silver.transactions_quarantine
# -----------------------------------------------------------------------------
# Expectations that DROP only *count* the bad rows. This table *keeps* the
# rows that broke a header or item rule, at line level, with the reasons.
@dp.table(name=f"{SILVER}.transactions_quarantine",
          comment="Bronze event lines that broke at least one rule, with failed_rules.",
          table_properties={"quality": "quarantine"})
def silver_transactions_quarantine():
    all_rules = {**HEADER_RULES, **ITEM_RULES}

    # 6a. Shape bronze rows like the silver data, so the rule expressions
    #     find the same column names.
    df = (
        spark.readStream.table(f"{BRONZE}.transactions")
        .withColumn("billing_ts", F.to_timestamp("billing_time"))
        .withColumn("operation_ts", F.to_timestamp("operation_time"))
        .withColumn("operation", F.upper(F.trim("operation")))
        # posexplode_OUTER keeps events with an empty or NULL products
        # array as one row, so the has_products failure is captured.
        .select("*", F.posexplode_outer("products").alias("line_pos", "item"))
        .withColumn("product_id", F.col("item.product_id"))
        .withColumn("product_count", F.col("item.product_count"))
        .withColumn("scan_ts", F.to_timestamp("item.scan_time"))
    )

    # 6b. failed_rules = names of the rules this row broke. A rule that
    #     evaluates to NULL counts as failed. array_compact drops the NULLs
    #     for rules that passed.
    failed = F.array_compact(F.array(*[
        F.when(~F.coalesce(F.expr(rule), F.lit(False)), F.lit(name))
        for name, rule in all_rules.items()
    ]))

    # 6c. Keep only rows that failed something, with the raw values.
    return (
        df.withColumn("failed_rules", failed)
        .where(F.size("failed_rules") > 0)
        .select(
            "transaction_id", "region", "operation", "operation_time",
            (F.col("line_pos") + 1).alias("line_no"),
            "customer_id", "store_id", "billing_time", "product_id",
            "product_count", F.col("item.scan_time").alias("scan_time"),
            "failed_rules", "_source_file", "_ingested_at",
        )
    )
