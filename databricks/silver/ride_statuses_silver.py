from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="uber_lakehouse.silver.ride_statuses",
    comment="Cleaned and standardized ride_statuses dimension with business transformations and validations",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def ride_statuses_silver():
    df_bronze = spark.read.table("uber_lakehouse.bronze.ride_statuses")
    df_silver = df_bronze.select(
        F.col("ride_status_id"),
        F.trim(F.col("ride_status")).alias("ride_status"),
        F.col("is_completed"),
        F.col("_source_file"),
        F.col("_ingested_at"),
        F.col("_source_system")
    )
    df_silver = df_silver.withColumn(
        "silver_processed_timestamp", F.current_timestamp()
    )

    return df_silver