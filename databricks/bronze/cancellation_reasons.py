from pyspark import pipelines as dp
import pyspark.sql.functions as F

SOURCE_PATH = "s3a://uber-end-to-end/dimensions/cancellation_reasons.csv"


@dp.materialized_view(
    name="uber_lakehouse.bronze.cancellation_reasons",
    comment="Dimension: cancellation reason lookup table.",
    table_properties={
        "quality": "bronze",
        "layer": "bronze",
        "source_format": "csv",
        "source_owner": "mohammed_s3",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
def cancellation_reasons():
    df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .load(SOURCE_PATH)
    )

    df = (
        df.withColumn("_source_file", F.col("_metadata.file_path"))
          .withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source_system", F.lit("s3_dimensions"))
    )

    return df