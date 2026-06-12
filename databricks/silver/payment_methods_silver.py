from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="uber_lakehouse.silver.payment_methods",
    comment="Cleaned and standardized payment_methods dimension with business transformations and validations",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def payment_methods_silver():
    df_bronze = spark.read.table("uber_lakehouse.bronze.payment_methods")
    df_silver = df_bronze.select(
        F.col("payment_method_id"),
        F.trim(F.col("payment_method")).alias("payment_method"),
        F.col("is_card"),
        F.col("requires_auth"),
        F.col("_source_file"),
        F.col("_ingested_at"),
        F.col("_source_system")
    )
    df_silver = df_silver.withColumn(
        "silver_processed_timestamp", F.current_timestamp()
    )

    return df_silver