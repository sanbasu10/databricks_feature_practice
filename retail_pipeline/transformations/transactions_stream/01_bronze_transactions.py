"""
BRONZE (transactions): raw ingestion with Auto Loader -> de_prod.dbx_bronze_prod
Part of the CONTINUOUS pipeline (retail_transactions_stream).

The master feeds (products/stores/customers) are loaded by the triggered
pipeline instead, in master_and_gold/01_bronze_master.py.

Each file is a JSON array, so multiLine=true turns every array element
into its own row. Values stay as the source sent them (timestamps as
strings); typing and cleaning happen in silver. Columns the schema
doesn't expect go to _rescued_data instead of being lost.

Flow of this file:
  STEP 1  Read pipeline settings (landing path, target schema)
  STEP 2  Declare the expected JSON schema of the feed
  STEP 3  One reusable Auto Loader reader
  STEP 4  Declare the bronze transactions streaming table
"""
# `dp` is the declarative-pipelines API. Decorators from it (@dp.table, ...)
# don't run anything themselves: they register a dataset definition. When
# the pipeline starts, Databricks collects every definition from every
# file, works out the dependency graph (which table reads which) and runs
# them in the right order. File order and function order don't matter.
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, IntegerType, StringType, StructField,
                               StructType)

# -----------------------------------------------------------------------------
# STEP 1: pipeline settings
# -----------------------------------------------------------------------------
# `spark` is provided automatically inside a pipeline. spark.conf.get reads
# the key/value pairs from the pipeline's "configuration" section
# (resources/retail_transactions_stream.pipeline.yml). The second argument is the
# default, used if the key isn't set.
LANDING = spark.conf.get("landing_path", "/Volumes/de_prod/dbx_landing_prod/landing")
BRONZE = spark.conf.get("bronze_schema", "de_prod.dbx_bronze_prod")


# -----------------------------------------------------------------------------
# STEP 2: expected schema of the feed
# -----------------------------------------------------------------------------
# An explicit schema means no inference: every run reads the same columns
# and types, and a bad file can't silently change the table's schema.
# Timestamps are kept as StringType on purpose: bronze stores what the
# source sent, and silver converts it.

def s(*fields):
    """Shorthand: s(("col", Type), ...) -> StructType."""
    return StructType([StructField(name, dtype) for name, dtype in fields])


# A transaction holds a nested array of products, so the schema nests too:
# products = ARRAY<STRUCT<product_id, product_count, scan_time>>
TRANSACTION_SCHEMA = s(
    ("transaction_id", StringType()),
    ("customer_id", StringType()),
    ("store_id", StringType()),
    ("billing_time", StringType()),
    ("products", ArrayType(s(
        ("product_id", StringType()),
        ("product_count", IntegerType()),
        ("scan_time", StringType()),
    ))),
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
# STEP 4: the bronze table
# -----------------------------------------------------------------------------
# @dp.table + a function that returns a STREAMING DataFrame (readStream)
# = a STREAMING TABLE. It's append-only and incremental: each update
# processes only new input, not the whole history.
#
# name=  a fully qualified catalog.schema.table name. That's what lets one
#        pipeline write to the bronze, silver and gold schemas.
# comment / table_properties show up in Unity Catalog. "quality" is just a
# label that makes the medallion layer easy to search for.

@dp.table(name=f"{BRONZE}.transactions",
          comment="Raw POS transactions, one row per transaction (products nested).",
          table_properties={"quality": "bronze"})
def bronze_transactions():
    # One row per transaction. `products` stays a nested array here;
    # silver flattens it.
    return autoload("json_transaction_feed_1", TRANSACTION_SCHEMA)
