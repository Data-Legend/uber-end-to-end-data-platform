from pyspark import pipelines as dp
import pyspark.sql.functions as F

SOURCE_PATH = "s3a://uber-end-to-end/rides_batches/"


@dp.table(
    name="uber_lakehouse.bronze.rides_raw",
    comment="Streaming ingestion of historical ride batches via Auto Loader (CSV).",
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
def rides_raw():
    df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("cloudFiles.maxFilesPerTrigger", 4)
        .option("header", "true")
        .option("multiLine", "true")
        .option("escape", '"')
        .option("rescuedDataColumn", "_rescued_data")
        .load(SOURCE_PATH)
    )

    df = (
        df.withColumn("_source_file", F.col("_metadata.file_path"))
          .withColumn("_source_file_name", F.col("_metadata.file_name"))
          .withColumn("_source_file_modification_time", F.col("_metadata.file_modification_time"))
          .withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source_system", F.lit("s3_rides_batches"))
    )

    return df