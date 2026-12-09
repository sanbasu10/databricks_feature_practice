"""
BRONZE (master data): raw ingestion with Auto Loader -> de_prod.dbx_bronze_prod
Part of the TRIGGERED pipeline (retail_master_and_gold), run once a day.

Transactions are loaded by the continuous pipeline instead, in
transactions_stream/01_bronze_transactions.py.

Each file is a JSON array, so multiLine=true turns every array element
into its own row. Values stay as the source sent them (timestamps as
strings); typing and cleaning happen in silver. Columns the schema
doesn't expect go to _rescued_data instead of being lost.

Flow of this file:
  STEP 1  Read pipeline settings (landing path, target schema)
  STEP 2  Declare the expected JSON schema of each feed
  STEP 3  One reusable Auto Loader reader
  STEP 4  Declare the three bronze master-data streaming tables
"""
# `dp` is the declarative-pipelines API. Decorators from it (@dp.table, ...)
# don't run anything themselves: they register a dataset definition. When
# the pipeline starts, Databricks collects every definition from every
# file, works out the dependency graph (which table reads which) and runs
# them in the right order. File order and function order don't matter.
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, DoubleType, StringType, StructField,
                               StructType)

# -----------------------------------------------------------------------------
# STEP 1: pipeline settings
# -----------------------------------------------------------------------------
# `spark` is provided automatically inside a pipeline. spark.conf.get reads
# the key/value pairs from the pipeline's "configuration" section
# (resources/retail_master_and_gold.pipeline.yml). The second argument is the
# default, used if the key isn't set.
LANDING = spark.conf.get("landing_path", "/Volumes/de_prod/dbx_landing_prod/landing")
BRONZE = spark.conf.get("bronze_schema", "de_prod.dbx_bronze_prod")


# -----------------------------------------------------------------------------
# STEP 2: expected schema of each feed
# -----------------------------------------------------------------------------
# An explicit schema means no inference: every run reads the same columns
# and types, and a bad file can't silently change the table's schema.
# Timestamps are kept as StringType on purpose: bronze stores what the
# source sent, and silver converts it.

def s(*fields):
    """Shorthand: s(("col", Type), ...) -> StructType."""
    return StructType([StructField(name, dtype) for name, dtype in fields])


PRODUCT_SCHEMA = s(
    ("product_id", StringType()), ("product_name", StringType()),
    ("category", StringType()), ("brand", StringType()),
    ("unit_price", DoubleType()), ("is_active", BooleanType()),
    ("updated_at", StringType()),
)

STORE_SCHEMA = s(
    ("store_id", StringType()), ("store_name", StringType()),
    ("city", StringType()), ("county", StringType()), ("region", StringType()),
    ("store_type", StringType()), ("manager_name", StringType()),
    ("opened_date", StringType()), ("is_open", BooleanType()),
    ("updated_at", StringType()),
)

CUSTOMER_SCHEMA = s(
    ("customer_id", StringType()), ("first_name", StringType()),
    ("last_name", StringType()), ("email", StringType()),
    ("phone", StringType()), ("city", StringType()), ("county", StringType()),
    ("region", StringType()),
    ("loyalty_tier", StringType()), ("signup_date", StringType()),
    ("updated_at", StringType()),
)


# -----------------------------------------------------------------------------
# STEP 3: one reusable Auto Loader reader
# -----------------------------------------------------------------------------
def autoload(folder: str, schema: StructType):
    """Incrementally read new JSON files from a landing folder."""
    return (
        # "cloudFiles" = Auto Loader. It's a streaming source that tracks
        # which files it has already read (in the pipeline's checkpoint),
        # so each pipeline update picks up only new files. A file is never
        # loaded twice, and none is skipped.
        spark.readStream.format("cloudFiles")
        # The files are JSON.
        .option("cloudFiles.format", "json")
        # Each file is ONE JSON array spread over many lines, not one record
        # per line. multiLine=true parses the whole file, and a top-level
        # array becomes one row per element.
        .option("multiLine", "true")
        # Any field that isn't in the schema, or doesn't fit its type, goes
        # into this column as JSON text instead of being dropped.
        .option("rescuedDataColumn", "_rescued_data")
        .schema(schema)
        # Auto Loader skips files whose names start with "_" or ".", so the
        # generators' half-written "_tmp_..." files are never read.
        .load(f"{LANDING}/{folder}")
        # Lineage columns: _metadata is a hidden column every file source
        # provides. Keeping the file path and time lets you trace any row
        # back to the exact file it came from.
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_modified_at", F.col("_metadata.file_modification_time"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


# -----------------------------------------------------------------------------
# STEP 4: the bronze tables
# -----------------------------------------------------------------------------
# @dp.table + a function that returns a STREAMING DataFrame (readStream)
# = a STREAMING TABLE. It's append-only and incremental: each update
# processes only new input, not the whole history.
#
# name=  a fully qualified catalog.schema.table name. That's what lets one
#        pipeline write to the bronze, silver and gold schemas.
# comment / table_properties show up in Unity Catalog. "quality" is just a
# label that makes the medallion layer easy to search for.

@dp.table(name=f"{BRONZE}.products",
          comment="Raw daily product master extracts.",
          table_properties={"quality": "bronze"})
def bronze_products():
    # Every daily file is appended, so a product changed on 3 days has 3
    # rows here. Silver (AUTO CDC) turns that into history.
    return autoload("json_product_feed_1", PRODUCT_SCHEMA)


@dp.table(name=f"{BRONZE}.stores",
          comment="Raw daily store master extracts.",
          table_properties={"quality": "bronze"})
def bronze_stores():
    return autoload("json_store_feed_1", STORE_SCHEMA)


@dp.table(name=f"{BRONZE}.customers",
          comment="Raw daily customer master extracts.",
          table_properties={"quality": "bronze"})
def bronze_customers():
    return autoload("json_customer_feed_1", CUSTOMER_SCHEMA)
