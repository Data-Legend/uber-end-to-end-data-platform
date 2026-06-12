from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="uber_lakehouse.silver.cancellation_reasons",
    comment="Cleaned and standardized cancellation_reasons dimension with business transformations and validations",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def cancellation_reasons_silver():
    df_bronze = spark.read.table("uber_lakehouse.bronze.cancellation_reasons")
    df_silver = df_bronze.select(
        F.col("cancellation_reason_id"),
        F.initcap(F.trim(F.col("cancellation_reason"))).alias("cancellation_reason"),
        F.col("_source_file"),
        F.col("_ingested_at"),
        F.col("_source_system")
    )
    df_silver = df_silver.withColumn(
        "silver_processed_timestamp", F.current_timestamp()
    )

    return df_silver