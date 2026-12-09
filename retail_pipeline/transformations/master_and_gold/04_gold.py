"""
GOLD: business-ready materialized views -> de_prod.dbx_gold_prod
Part of the TRIGGERED pipeline (retail_master_and_gold).

Sales come from silver.transaction_items, which this pipeline builds from
silver.transactions. silver.transactions is owned by the CONTINUOUS
pipeline; this one only READS it (a pipeline may read any table; only one
pipeline may WRITE a given table). Each gold refresh therefore reflects all
CDC events applied up to that moment: corrected sales show their corrected
lines, and voided sales are gone from every total.

  dim_customer, dim_product, dim_store   current version of each entity
  fact_sales                             one row per line item, priced at
                                         the product price in effect at
                                         billing time (point-in-time join
                                         on the SCD2 product history)
  daily_region_sales                     revenue / baskets per region per day
  daily_store_sales                      revenue / baskets per store per day
  daily_product_sales                    units / revenue per product per day
  customer_summary                       lifetime value per customer

Materialized views recompute from silver on each update. On serverless,
Databricks refreshes them incrementally where it can.

Why materialized views here, not streaming tables?
  Streaming tables only append new rows. Gold needs results that can
  CHANGE: a store's daily revenue goes up as more sales arrive, and a
  customer's tier changes in dim_customer. A materialized view always
  equals the result of its query over the current silver data.
  Note: spark.read (batch), not spark.readStream.

Flow of this file:
  STEP 1  dimensions        current rows of silver master data
  STEP 2  fact_sales        line items + price at time of sale + checks
  STEP 3  aggregates        built on top of fact_sales and the dimensions

  silver.customers ---------> dim_customer -------------+
  silver.products  ---------> dim_product  -----------+ |
  silver.stores    ---------> dim_store    ---------+ | |
  silver.transaction_items -> fact_sales --+-> daily_region_sales
                                           +-> daily_store_sales
     (+ products history,                  +-> daily_product_sales
        stores, customers)                 +-> customer_summary
"""
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

SILVER = spark.conf.get("silver_schema", "de_prod.dbx_silver_prod")
GOLD = spark.conf.get("gold_schema", "de_prod.dbx_gold_prod")

# Columns that AUTO CDC adds to SCD2 tables.
SCD_COLS = ["__START_AT", "__END_AT"]


def current(table):
    """Current rows of an SCD2 table: the open version (__END_AT IS NULL)
    of each key, without the SCD bookkeeping columns."""
    return spark.read.table(table).where(F.col("__END_AT").isNull()).drop(*SCD_COLS)


# -----------------------------------------------------------------------------
# STEP 1: dimensions (what reports and BI tools join to)
# -----------------------------------------------------------------------------
# @dp.materialized_view + a function returning a BATCH DataFrame
# = a materialized view in Unity Catalog.

@dp.materialized_view(name=f"{GOLD}.dim_customer", comment="Current customers.")
def dim_customer():
    # One row per customer (latest version), plus a convenience column.
    return current(f"{SILVER}.customers").withColumn(
        "full_name", F.concat_ws(" ", "first_name", "last_name"))


@dp.materialized_view(name=f"{GOLD}.dim_product", comment="Current products.")
def dim_product():
    return current(f"{SILVER}.products")


@dp.materialized_view(name=f"{GOLD}.dim_store", comment="Current stores.")
def dim_store():
    return spark.read.table(f"{SILVER}.stores")  # SCD1: already current


# -----------------------------------------------------------------------------
# STEP 2: fact_sales
# -----------------------------------------------------------------------------
# Grain: one row per sold line item (transaction_id, line_no).
#
# These expectations have no action, so they WARN: rows are kept, but
# failures are counted in the data-quality metrics. They flag orphan
# references (e.g. the generator's fake "Store_99999") without losing
# revenue rows.
@dp.materialized_view(name=f"{GOLD}.fact_sales",
                      comment="Sales line items priced at time of sale.",
                      cluster_by=["billing_date", "store_id"])
@dp.expect("price_found", "unit_price IS NOT NULL")
@dp.expect("known_store", "store_known")
@dp.expect("known_customer", "customer_known")
def fact_sales():
    # 2a. The line items, cleaned in silver.
    items = spark.read.table(f"{SILVER}.transaction_items").alias("i")

    # 2b. Product price history, with a validity window per version:
    #       valid_from = __START_AT   (when this price became effective)
    #       valid_to   = __END_AT     (when it was replaced; NULL = still valid)
    #     Edge case: a late transaction billed BEFORE the product's first
    #     extract would match no version. To avoid that, the earliest
    #     version of each product is made valid from 1900-01-01.
    first_start = F.min("__START_AT").over(Window.partitionBy("product_id"))
    prices = (
        spark.read.table(f"{SILVER}.products")
        .withColumn("valid_from", F.when(F.col("__START_AT") == first_start,
                                         F.lit("1900-01-01").cast("timestamp"))
                                   .otherwise(F.col("__START_AT")))
        .select("product_id", "unit_price", "category", "valid_from",
                F.col("__END_AT").alias("valid_to"))
        .alias("p")
    )

    # 2c. Key-only lookups, used just to check that the store and customer
    #     exist.
    stores = spark.read.table(f"{SILVER}.stores").select("store_id").alias("s")
    customers = current(f"{SILVER}.customers").select("customer_id").alias("c")

    # 2d. POINT-IN-TIME join condition: pick the product version whose
    #     validity window contains the billing time.
    #       same product AND valid_from <= billing_ts < valid_to
    #     Example: price 3.49 from Dec 9, then 3.79 from Dec 11.
    #       A sale on Dec 10 -> 3.49.  A sale on Dec 12 -> 3.79.
    point_in_time = (
        (F.col("i.product_id") == F.col("p.product_id"))
        & (F.col("i.billing_ts") >= F.col("p.valid_from"))
        & (F.col("p.valid_to").isNull() | (F.col("i.billing_ts") < F.col("p.valid_to")))
    )

    # 2e. LEFT joins: a sale is never lost because a reference is missing.
    #     Missing matches give NULLs, which the expectations above count.
    return (
        items.join(prices, point_in_time, "left")
        .join(stores, F.col("i.store_id") == F.col("s.store_id"), "left")
        .join(customers, F.col("i.customer_id") == F.col("c.customer_id"), "left")
        .select(
            "i.transaction_id", "i.line_no", "i.billing_ts", "i.billing_date",
            "i.region", "i.store_id", "i.customer_id", "i.product_id", "p.category",
            "i.product_count", "p.unit_price",
            # Line revenue = quantity x price at time of sale (exact decimal).
            (F.col("i.product_count") * F.col("p.unit_price"))
                .cast("decimal(12,2)").alias("line_amount"),
            # True/False flags for the expectations (and for filtering in BI).
            F.col("s.store_id").isNotNull().alias("store_known"),
            F.col("c.customer_id").isNotNull().alias("customer_known"),
            # UPDATE = the sale was corrected after it was first sent.
            "i.last_operation",
        )
    )


# -----------------------------------------------------------------------------
# STEP 3: aggregates (read gold fact + gold dims; the pipeline runs them
#         after fact_sales and the dims automatically, because it sees
#         these reads)
# -----------------------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.daily_region_sales",
                      comment="Daily revenue and basket metrics per region (one per feed).")
def daily_region_sales():
    sales = spark.read.table(f"{GOLD}.fact_sales")
    return (
        # One row per (day, region): compare the five regional feeds.
        sales.groupBy("billing_date", "region")
        .agg(
            F.countDistinct("transaction_id").alias("transaction_count"),
            F.countDistinct("store_id").alias("active_stores"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.sum("product_count").alias("units_sold"),
            F.sum("line_amount").alias("revenue"),
            # Sales corrected by an UPDATE event (count of distinct sales).
            F.countDistinct(F.when(F.col("last_operation") == "UPDATE",
                                   F.col("transaction_id"))).alias("corrected_transactions"),
        )
        .withColumn("avg_basket_value",
                    (F.col("revenue") / F.col("transaction_count")).cast("decimal(12,2)"))
    )


@dp.materialized_view(name=f"{GOLD}.daily_store_sales",
                      comment="Daily revenue and basket metrics per store.")
def daily_store_sales():
    sales = spark.read.table(f"{GOLD}.fact_sales")
    stores = spark.read.table(f"{GOLD}.dim_store").select(
        "store_id", "store_name", "city", "county", "store_type")
    return (
        # 3a. One row per (day, store). A store is in exactly one region, so
        #     region can be part of the grouping.
        sales.groupBy("billing_date", "region", "store_id")
        .agg(
            # countDistinct, because fact rows are line items: a
            # transaction with 5 lines must count once.
            F.countDistinct("transaction_id").alias("transaction_count"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.sum("product_count").alias("units_sold"),
            F.sum("line_amount").alias("revenue"),
        )
        # 3b. Average spend per basket (transaction).
        .withColumn("avg_basket_value",
                    (F.col("revenue") / F.col("transaction_count")).cast("decimal(12,2)"))
        # 3c. Add store attributes for reporting. A LEFT join keeps unknown
        #     stores with NULL names instead of hiding their revenue.
        .join(stores, "store_id", "left")
    )


@dp.materialized_view(name=f"{GOLD}.daily_product_sales",
                      comment="Daily units and revenue per product.")
def daily_product_sales():
    sales = spark.read.table(f"{GOLD}.fact_sales")
    products = spark.read.table(f"{GOLD}.dim_product").select(
        "product_id", "product_name", "brand")
    return (
        # One row per (day, product). Category comes from the fact (the
        # value at time of sale); name and brand come from the current
        # dimension.
        sales.groupBy("billing_date", "product_id", "category")
        .agg(
            F.sum("product_count").alias("units_sold"),
            F.sum("line_amount").alias("revenue"),
            F.countDistinct("transaction_id").alias("transaction_count"),
        )
        .join(products, "product_id", "left")
    )


@dp.materialized_view(name=f"{GOLD}.customer_summary",
                      comment="Lifetime purchase metrics per customer.")
def customer_summary():
    sales = spark.read.table(f"{GOLD}.fact_sales")
    customers = spark.read.table(f"{GOLD}.dim_customer").select(
        "customer_id", "full_name", "loyalty_tier", "city", "county",
        F.col("region").alias("home_region"), "signup_date")
    return (
        # One row per customer, over all of their history.
        sales.groupBy("customer_id")
        .agg(
            F.min("billing_ts").alias("first_purchase_at"),
            F.max("billing_ts").alias("last_purchase_at"),
            F.countDistinct("transaction_id").alias("transaction_count"),
            F.countDistinct("store_id").alias("stores_visited"),
            F.countDistinct("region").alias("regions_shopped_in"),
            F.sum("product_count").alias("units_bought"),
            F.sum("line_amount").alias("lifetime_spend"),
        )
        .withColumn("avg_basket_value",
                    (F.col("lifetime_spend") / F.col("transaction_count")).cast("decimal(12,2)"))
        # Current profile (tier, city) attached for segmentation.
        .join(customers, "customer_id", "left")
    )
