from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="uber_lakehouse.silver.vehicle_types",
    comment="Cleaned and standardized vehicle_types dimension with business transformations and validations",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def vehicle_types_silver():
    df_bronze = spark.read.table("uber_lakehouse.bronze.vehicle_types")
    df_silver = df_bronze.select(
        F.col("vehicle_type_id"),
        F.trim(F.col("vehicle_type")).alias("vehicle_type"),
        F.trim(F.col("description")).alias("description"),
        F.col("base_rate"),
        F.col("per_mile"),
        F.col("per_minute"),
        F.col("_source_file"),
        F.col("_ingested_at"),
        F.col("_source_system")
    )
    df_silver = df_silver.withColumn(
        "silver_processed_timestamp", F.current_timestamp()
    )

    return df_silver