"""
BRONZE (transactions): 5 regional feeds -> ONE table -> de_prod.dbx_bronze_prod
Part of the CONTINUOUS pipeline (retail_transactions_stream).

  json_transaction_feed_england          --append flow-->+
  json_transaction_feed_ireland          --append flow-->|
  json_transaction_feed_wales            --append flow-->+--> bronze.transactions
  json_transaction_feed_scotland         --append flow-->|
  json_transaction_feed_northern_ireland --append flow-->+

Each landing file is a JSON array of CDC events (operation = INSERT /
UPDATE / DELETE, with operation_time). Bronze keeps every event exactly as
received; silver applies them with AUTO CDC.

The master feeds (products/stores/customers) are loaded by the triggered
pipeline instead, in master_and_gold/01_bronze_master.py.

Flow of this file:
  STEP 1  Read pipeline settings (landing path, target schema, regions)
  STEP 2  Declare the expected JSON schema of the feed
  STEP 3  One reusable Auto Loader reader
  STEP 4  Declare the bronze table, then one APPEND FLOW per region into it
"""
# `dp` is the declarative-pipelines API. Decorators and functions from it
# don't run anything themselves: they register dataset and flow
# definitions. When the pipeline starts, Databricks collects every
# definition from every file, works out the dependency graph and runs them
# in the right order.
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, IntegerType, StringType, StructField,
                               StructType)

# -----------------------------------------------------------------------------
# STEP 1: pipeline settings
# -----------------------------------------------------------------------------
# `spark` is provided automatically inside a pipeline. spark.conf.get reads
# the pipeline's "configuration" section; the second argument is the
# default used when a key isn't set.
LANDING = spark.conf.get("landing_path", "/Volumes/de_prod/dbx_landing_prod/landing")
BRONZE = spark.conf.get("bronze_schema", "de_prod.dbx_bronze_prod")

# Feed slug (part of the landing folder name) -> region name stored in data.
# Adding a region = adding one line here; a new flow is created for it.
REGION_FEEDS = {
    "england": "England",
    "ireland": "Ireland",
    "wales": "Wales",
    "scotland": "Scotland",
    "northern_ireland": "Northern Ireland",
}


# -----------------------------------------------------------------------------
# STEP 2: expected schema of the feed (same for all five regions)
# -----------------------------------------------------------------------------
# An explicit schema means no inference: every run reads the same columns
# and types. Timestamps stay strings in bronze; silver converts them.

def s(*fields):
    """Shorthand: s(("col", Type), ...) -> StructType."""
    return StructType([StructField(name, dtype) for name, dtype in fields])


TRANSACTION_SCHEMA = s(
    ("transaction_id", StringType()),
    ("customer_id", StringType()),
    ("store_id", StringType()),
    ("billing_time", StringType()),
    ("products", ArrayType(s(              # nested line items
        ("product_id", StringType()),
        ("product_count", IntegerType()),
        ("scan_time", StringType()),
    ))),
    ("operation", StringType()),           # CDC: INSERT / UPDATE / DELETE
    ("operation_time", StringType()),      # CDC: when the change happened (ms)
)


# -----------------------------------------------------------------------------
# STEP 3: one reusable Auto Loader reader
# -----------------------------------------------------------------------------
def autoload(folder: str, schema: StructType):
    """Incrementally read new JSON files from a landing folder."""
    return (
        # "cloudFiles" = Auto Loader: remembers which files it has read (in
        # the flow's checkpoint) and, in a continuous pipeline, keeps
        # picking up new files as they land.
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        # Each file is ONE JSON array: multiLine parses the whole file and
        # turns each array element into a row.
        .option("multiLine", "true")
        # Unexpected or mistyped fields are kept here as JSON text.
        .option("rescuedDataColumn", "_rescued_data")
        .schema(schema)
        # Files starting with "_" or "." are skipped, so the generator's
        # half-written "_tmp_..." files are never read.
        .load(f"{LANDING}/{folder}")
        # Lineage: which file each row came from, and when it was loaded.
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_modified_at", F.col("_metadata.file_modification_time"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


# -----------------------------------------------------------------------------
# STEP 4: one bronze table, five append flows
# -----------------------------------------------------------------------------
# 4a. Declare the target table on its own. With @dp.table the table and the
#     query that fills it are one thing; here the table is created empty
#     and filled by several flows.
dp.create_streaming_table(
    name=f"{BRONZE}.transactions",
    comment="Raw POS transaction CDC events from all five regional feeds.",
    table_properties={"quality": "bronze"},
    cluster_by=["region"],
)


# 4b. An APPEND FLOW writes one source into an existing streaming table.
#     Each flow has its own Auto Loader checkpoint, so the five feeds are
#     read independently: a broken or late feed doesn't hold up the others,
#     and a region can be added later without reprocessing the rest
#     (a new flow starts from that region's files only).
#
#     The flows are created in a loop. The helper function is needed so
#     each flow captures its own `slug` and `region` values (a function
#     defined directly in the loop body would see only the last ones).
def add_region_flow(slug: str, region: str):
    @dp.append_flow(target=f"{BRONZE}.transactions", name=f"bronze_transactions_{slug}")
    def region_flow():
        return (
            autoload(f"json_transaction_feed_{slug}", TRANSACTION_SCHEMA)
            # The JSON has no region field: the feed it arrived on IS the
            # region, so tag every row with it here.
            .withColumn("region", F.lit(region))
            .withColumn("source_feed", F.lit(slug))
        )


for slug, region in REGION_FEEDS.items():
    add_region_flow(slug, region)
