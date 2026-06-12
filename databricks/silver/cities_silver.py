from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="uber_lakehouse.silver.cities",
    comment="Cleaned and standardized cities dimension with business transformations and validations",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def cities_silver():
    df_bronze = spark.read.table("uber_lakehouse.bronze.cities")
    df_silver = df_bronze.select(
        F.col("city_id"),
        F.when(F.trim(F.col("city")) == "Los Angelas", "Los Angeles")
         .otherwise(F.trim(F.col("city"))).alias("city"),
        F.trim(F.col("state")).alias("state"),
        F.trim(F.col("region")).alias("region"),
        F.col("_source_file"),
        F.col("_ingested_at"),
        F.col("_source_system")
    )
    df_silver = df_silver.withColumn(
        "silver_processed_timestamp", F.current_timestamp()
    )

    return df_silver