from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="uber_lakehouse.silver.vehicle_makes",
    comment="Cleaned and standardized vehicle_makes dimension with business transformations and validations",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def vehicle_makes_silver():
    df_bronze = spark.read.table("uber_lakehouse.bronze.vehicle_makes")
    df_silver = df_bronze.select(
        F.col("vehicle_make_id"),
        F.trim(F.col("vehicle_make")).alias("vehicle_make"),
        F.col("_ingested_at"),
        F.col("_source_system")
    )
    df_silver = df_silver.withColumn(
        "silver_processed_timestamp", F.current_timestamp()
    )

    return df_silver