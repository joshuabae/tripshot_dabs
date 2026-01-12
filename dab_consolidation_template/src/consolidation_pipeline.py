"""
Data Consolidation Pipeline

This pipeline reads from configured source tables and consolidates data
from multiple regions into unified streaming tables.

Each record is tagged with:
- region: The source region identifier
- ingested_at: Timestamp when the record was ingested
"""

from pyspark import pipelines as dp
import pyspark.sql.functions as F
import json

# Get config path from spark conf (injected by pipeline.yml)
tables_map_path = spark.conf.get("tables_map_path")

# Load configuration from JSON file
with open(tables_map_path, "r") as f:
    config = json.load(f)

regions = config.get("regions", [])
tables = config.get("tables", [])

# Create streaming tables with append flows for each region
for table_config in tables:
    table_name = table_config["name"]
    source_table = table_config.get("source")

    # Create the target streaming table
    dp.create_streaming_table(name=table_name)

    # Create an append flow for each region
    if source_table:
        for region in regions:
            @dp.append_flow(target=table_name, name=f"{region}_{table_name}")
            def flow(src=source_table, reg=region):
                return (
                    spark.readStream
                    .table(src)
                    .withColumn("region", F.lit(reg))
                    .withColumn("ingested_at", F.current_timestamp())
                )
