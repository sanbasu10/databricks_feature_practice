"""
SILVER line items -> de_prod.dbx_silver_prod.transaction_items
Part of the TRIGGERED pipeline (retail_master_and_gold).

One row per scanned product line, built from silver.transactions (the
current state after CDC, owned by the continuous pipeline).

Why a MATERIALIZED VIEW and not a streaming table?
  silver.transactions is an AUTO CDC target: corrections UPDATE rows in
  place and voids DELETE them. A streaming read expects append-only input
  and would fail on those changes. A materialized view recomputes from the
  current data, so a corrected sale shows its corrected lines and a voided
  sale's lines disappear.

  silver.transactions --(explode products)--> silver.transaction_items
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

SILVER = spark.conf.get("silver_schema", "de_prod.dbx_silver_prod")

# Per-line rules: a failing line is dropped, the rest of the sale is kept.
# Same rules as ITEM_RULES in transactions_stream/02_silver_transactions.py
# (used there for the quarantine table); keep the two in sync.
ITEM_RULES = {
    "valid_product_id": "product_id IS NOT NULL",
    "positive_product_count": "product_count IS NOT NULL AND product_count > 0",
    "scanned_before_billing": "scan_ts IS NOT NULL AND scan_ts <= billing_ts",
}


@dp.materialized_view(name=f"{SILVER}.transaction_items",
                      comment="One row per scanned product line of current (not voided) sales.",
                      table_properties={"quality": "silver"},
                      cluster_by=["billing_date", "region"])
@dp.expect_all_or_drop(ITEM_RULES)
def silver_transaction_items():
    return (
        # Batch read (spark.read): the current state of every sale.
        spark.read.table(f"{SILVER}.transactions")
        # posexplode: a sale with 5 products becomes 5 rows; line_pos is
        # each product's position (0-based) within the sale.
        .select(
            "transaction_id", "region", "store_id", "customer_id",
            "billing_ts", "billing_date", "operation",
            F.posexplode("products").alias("line_pos", "item"),
        )
        # Unpack the struct; (transaction_id, line_no) is the unique key.
        .select(
            "transaction_id",
            (F.col("line_pos") + 1).alias("line_no"),
            "region", "store_id", "customer_id", "billing_ts", "billing_date",
            F.col("item.product_id").alias("product_id"),
            F.col("item.product_count").alias("product_count"),
            F.to_timestamp("item.scan_time").alias("scan_ts"),
            # INSERT = never changed; UPDATE = the sale was corrected.
            F.col("operation").alias("last_operation"),
        )
    )
