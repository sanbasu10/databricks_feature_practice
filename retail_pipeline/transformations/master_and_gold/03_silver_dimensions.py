"""
SILVER master data with AUTO CDC -> de_prod.dbx_silver_prod
Part of the TRIGGERED pipeline (retail_master_and_gold), run once a day.

  customers  SCD Type 2: full history of moves, tier and email changes
  products   SCD Type 2: price history, used to price each sale at the
             price in effect at billing time
  stores     SCD Type 1: current values only

Pattern for each one:
  1. A temporary view cleans and types the bronze stream and applies
     expectations.
  2. create_streaming_table defines the target.
  3. create_auto_cdc_flow merges changes in, ordered by updated_at, so
     out-of-order or repeated files are handled correctly.
SCD2 targets get __START_AT / __END_AT columns; the current row has
__END_AT IS NULL.

  bronze.customers --> customers_clean (view) --AUTO CDC--> silver.customers
  bronze.products  --> products_clean  (view) --AUTO CDC--> silver.products
  bronze.stores    --> stores_clean    (view) --AUTO CDC--> silver.stores

SCD Type 1 vs Type 2, for example when Cust_42 moves from Cardiff to
Glasgow on Dec 10:
  Type 1: the one row for Cust_42 is overwritten: city = Glasgow.
  Type 2: the old row is closed and a new one opened:
          Cust_42 | Cardiff | Wales    | __START_AT 2026-12-09 | __END_AT 2026-12-10
          Cust_42 | Glasgow | Scotland | __START_AT 2026-12-10 | __END_AT NULL  <- current
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE = spark.conf.get("bronze_schema", "de_prod.dbx_bronze_prod")
SILVER = spark.conf.get("silver_schema", "de_prod.dbx_silver_prod")

# Bronze lineage columns. They're dropped before CDC: otherwise the same
# record re-sent in a new file would look "changed" (different
# _source_file) and SCD2 would open a pointless new version.
META_COLS = ["_source_file", "_file_modified_at", "_ingested_at", "_rescued_data"]


# =============================================================================
# CUSTOMERS (SCD Type 2)
# =============================================================================

# STEP 1: clean, typed source view.
# @dp.temporary_view = a view that exists only inside this pipeline. It's
# not published to Unity Catalog and stores no data. It's a named step that
# the AUTO CDC flow below reads from.
@dp.temporary_view()
# Rows without a key or a sequence value can't be merged, so drop them.
@dp.expect_all_or_drop({
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_updated_at": "updated_at IS NOT NULL",
})
# @dp.expect with no action = WARN: the row is kept, and the failure is only
# counted in the data-quality metrics. Good for "suspicious but usable".
@dp.expect("valid_email", "email LIKE '%@%.%'")
def customers_clean():
    return (
        spark.readStream.table(f"{BRONZE}.customers")   # stream of new extract rows
        .withColumn("signup_date", F.to_date("signup_date"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))  # becomes the CDC sequence
        .withColumn("email", F.lower(F.trim("email")))           # standardize
        .drop(*META_COLS)
    )


# STEP 2: declare the target table, empty for now.
# AUTO CDC needs a target to exist first. This creates the streaming table;
# the flow in STEP 3 fills it.
dp.create_streaming_table(
    name=f"{SILVER}.customers",
    comment="Customer master, SCD Type 2.",
    table_properties={"quality": "silver"},
)

# STEP 3: the AUTO CDC flow (formerly APPLY CHANGES).
# For each new row from customers_clean it does a MERGE by key:
#   keys        which column identifies "the same customer"
#   sequence_by which version is newer. Rows are ordered by updated_at,
#               not by arrival time, so a late or replayed file can't
#               overwrite newer data with older data.
#   stored_as_scd_type=2   keep history. When a tracked column changes,
#               close the current row (set __END_AT) and insert a new
#               current row (__START_AT = its updated_at, __END_AT = NULL).
#               A re-sent record with nothing changed creates no new version.
dp.create_auto_cdc_flow(
    target=f"{SILVER}.customers",
    source="customers_clean",
    keys=["customer_id"],
    sequence_by=F.col("updated_at"),
    stored_as_scd_type=2,
)


# =============================================================================
# PRODUCTS (SCD Type 2): same 3 steps
# =============================================================================
# History matters here: gold uses it to look up the price that was valid
# when each sale happened, not today's price.

# STEP 1: clean source view.
@dp.temporary_view()
@dp.expect_all_or_drop({
    "valid_product_id": "product_id IS NOT NULL",
    "valid_updated_at": "updated_at IS NOT NULL",
    "positive_price": "unit_price > 0",
})
def products_clean():
    return (
        spark.readStream.table(f"{BRONZE}.products")
        # Money as DECIMAL, not DOUBLE: exact cents, with no floating-point
        # rounding errors when amounts are summed in gold.
        .withColumn("unit_price", F.col("unit_price").cast("decimal(10,2)"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))
        .drop(*META_COLS)
    )


# STEP 2: target.
dp.create_streaming_table(
    name=f"{SILVER}.products",
    comment="Product master, SCD Type 2 (price history).",
    table_properties={"quality": "silver"},
)

# STEP 3: merge with history. Discontinued products (is_active = false)
# are just another tracked change, not a delete, so their history and
# past sales stay intact.
dp.create_auto_cdc_flow(
    target=f"{SILVER}.products",
    source="products_clean",
    keys=["product_id"],
    sequence_by=F.col("updated_at"),
    stored_as_scd_type=2,
)


# =============================================================================
# STORES (SCD Type 1): same 3 steps, no history
# =============================================================================

# STEP 1: clean source view.
@dp.temporary_view()
@dp.expect_all_or_drop({
    "valid_store_id": "store_id IS NOT NULL",
    "valid_updated_at": "updated_at IS NOT NULL",
})
def stores_clean():
    return (
        spark.readStream.table(f"{BRONZE}.stores")
        .withColumn("opened_date", F.to_date("opened_date"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))
        .drop(*META_COLS)
    )


# STEP 2: target.
dp.create_streaming_table(
    name=f"{SILVER}.stores",
    comment="Store master, SCD Type 1 (latest values only).",
    table_properties={"quality": "silver"},
)

# STEP 3: SCD Type 1 = plain upsert. There is exactly one row per store_id,
# overwritten with the newest values. No __START_AT/__END_AT columns.
# sequence_by still matters: an older update arriving late is ignored.
dp.create_auto_cdc_flow(
    target=f"{SILVER}.stores",
    source="stores_clean",
    keys=["store_id"],
    sequence_by=F.col("updated_at"),
    stored_as_scd_type=1,
)
