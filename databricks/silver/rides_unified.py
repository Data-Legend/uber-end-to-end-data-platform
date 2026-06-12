from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql import types as T

# --- Helper: Fetch dynamic valid IDs for Dimension Lookups ---
def get_valid_lookup_ids(table_name, id_col):
    """
    Dynamically fetches valid dimension IDs at pipeline execution time
    to build the validation rules for the quarantine phase.
    """
    try:
        ids = [str(row[0]) for row in spark.read.table(table_name).select(id_col).distinct().collect() if row[0] is not None]
        return ",".join(ids) if ids else "'-1'"
    except Exception:
        return "'-1'"

# --- 1. Main Unified & Evaluated View ---
@dp.view(
    name="unified_rides_evaluated", 
    comment="Parsed, unified, transformed, and evaluated stream with quarantine flags"
)
def unified_rides_evaluated():
    # Fetch lookups INSIDE the view
    valid_cancellation_reasons = get_valid_lookup_ids("uber_lakehouse.silver.cancellation_reasons", "cancellation_reason_id")
    valid_cities = get_valid_lookup_ids("uber_lakehouse.silver.cities", "city_id")
    valid_payment_methods = get_valid_lookup_ids("uber_lakehouse.silver.payment_methods", "payment_method_id")
    valid_ride_statuses = get_valid_lookup_ids("uber_lakehouse.silver.ride_statuses", "ride_status_id")
    valid_vehicle_makes = get_valid_lookup_ids("uber_lakehouse.silver.vehicle_makes", "vehicle_make_id")
    valid_vehicle_types = get_valid_lookup_ids("uber_lakehouse.silver.vehicle_types", "vehicle_type_id")

    # Null-Safe Validations
    validations = {
        "valid_rating": "rating IS NULL OR (rating BETWEEN 1 AND 5)",
        "valid_fares": "base_fare IS NULL OR (base_fare >= 0 AND distance_fare >= 0 AND time_fare >= 0 AND subtotal >= 0 AND total_fare >= 0)",
        "valid_tip": "tip_amount IS NULL OR tip_amount >= 0",
        "valid_distance_duration": "(distance_miles IS NULL OR distance_miles >= 0) AND (duration_minutes IS NULL OR duration_minutes >= 0)",
        "valid_timestamps": "(pickup_timestamp IS NULL OR pickup_timestamp >= booking_timestamp) AND (dropoff_timestamp IS NULL OR dropoff_timestamp >= pickup_timestamp)",
        
        "valid_cancellation_reason_id": f"cancellation_reason_id IN ({valid_cancellation_reasons})",
        "valid_pickup_city_id": f"pickup_city_id IS NULL OR pickup_city_id IN ({valid_cities})",
        "valid_dropoff_city_id": f"dropoff_city_id IS NULL OR dropoff_city_id IN ({valid_cities})",
        "valid_payment_method_id": f"payment_method_id IS NULL OR payment_method_id IN ({valid_payment_methods})",
        "valid_ride_status_id": f"ride_status_id IN ({valid_ride_statuses})",
        "valid_vehicle_make_id": f"vehicle_make_id IS NULL OR vehicle_make_id IN ({valid_vehicle_makes})",
        "valid_vehicle_type_id": f"vehicle_type_id IN ({valid_vehicle_types})"
    }
    # Read Both Streams
    df_raw = spark.readStream.table("uber_lakehouse.bronze.rides_raw")
    df_stream = spark.readStream.table("uber_lakehouse.bronze.rides_stream")

    # Get schema for raw table (excluding audit columns)
    raw_schema = spark.read.table("uber_lakehouse.bronze.rides_raw").drop(
        "_rescued_data", "_source_file", "_source_file_name", 
        "_source_file_modification_time", "_ingested_at", "_source_system"
    ).schema

    # --- JSON SCHEMA---
    json_parse_schema = T.StructType([
        T.StructField(f.name, T.StringType(), f.nullable) 
        if f.name in ["vehicle_type_id", "vehicle_make_id"] 
        else f
        for f in raw_schema.fields
    ])

    # 1. Parse JSON smoothly using the relaxed schema
    df_parsed_stream = df_stream.withColumn("data", F.from_json(F.col("body_str"), json_parse_schema)).select("data.*")

    # 2. Cast the mismatched string IDs back to integers
    df_parsed_stream = df_parsed_stream.withColumn("vehicle_type_id", F.col("vehicle_type_id").cast("int")) \
                                       .withColumn("vehicle_make_id", F.col("vehicle_make_id").cast("int"))

    # Unify raw batch/stream and kafka parsed stream
    cols = [F.col(c.name) for c in raw_schema.fields]
    df_raw_aligned = df_raw.select(*cols)
    df_stream_aligned = df_parsed_stream.select(*cols)
    
    df_unioned = df_raw_aligned.unionByName(df_stream_aligned, allowMissingColumns=True)

    # Base Transformations: Trim all strings
    string_cols = [c.name for c in raw_schema.fields if isinstance(c.dataType, T.StringType)]
    for c in string_cols:
        df_unioned = df_unioned.withColumn(c, F.trim(F.col(c)))

    # Advanced Transformations
    df_transformed = df_unioned.withColumn(
        "dropoff_city_id", F.col("dropoff_city_id").cast("int") # Fixes double to int conversion
    ).withColumn(
        "passenger_name", F.initcap(F.col("passenger_name"))
    ).withColumn(
        "driver_name", F.initcap(F.col("driver_name"))
    ).withColumn(
        "tip_added", F.when(F.col("tip_amount") > 0, F.lit(True)).otherwise(F.lit(False))
    ).withColumn(
        "booking_date_key", F.date_format(F.col("booking_timestamp"), "yyyyMMdd").cast("int")
    ).withColumn(
        "pickup_date_key", F.date_format(F.col("pickup_timestamp"), "yyyyMMdd").cast("int")
    ).withColumn(
        "dropoff_date_key", F.date_format(F.col("dropoff_timestamp"), "yyyyMMdd").cast("int")
    ).withColumn(
        "silver_processed_timestamp", F.current_timestamp()
    ).withColumn(
        # Handle the 4 statuses constraint: create sequence timestamp for proper CDC versioning
        "cdc_sequence_ts", 
        F.coalesce(F.col("dropoff_timestamp"), F.col("pickup_timestamp"), F.col("booking_timestamp"), F.current_timestamp())
    )

    # Evaluate Rules to direct Valid vs Invalid records to quarantine table
    rule_exprs = [
        # FIX: explicitly cast to boolean NOT to safely return name or NULL
        F.when(F.expr(f"NOT ({cond})"), F.lit(name))
        for name, cond in validations.items()
    ]
    
    df_evaluated = df_transformed.withColumn(
        "raw_validations", F.array(*rule_exprs)
    ).withColumn(
        # FIX: Use SQL filter to safely remove NULLs from the array
        "failed_validations", F.expr("filter(raw_validations, x -> x IS NOT NULL)")
    ).withColumn(
        "is_valid", F.size(F.col("failed_validations")) == 0
    ).drop("raw_validations")

    return df_evaluated

# --- 2. Valid Records Staging View ---
@dp.view(
    name="unified_rides_valid_staging", 
    comment="Valid filtered rides data ready for CDC Merge"
)
def unified_rides_valid_staging():
    df = spark.readStream.table("unified_rides_evaluated")
    return df.filter(F.col("is_valid") == True).drop("failed_validations", "is_valid")


# --- 3. Quarantined / Redirected Table (For bad records) ---
@dp.table(
    name="uber_lakehouse.silver.redirectd_rows",
    comment="Quarantined records containing dynamic validation failures with raw string payload",
    table_properties={
        "quality": "silver",
        "layer": "silver"
    }
)
def redirectd_rows_table():
    df = spark.readStream.table("unified_rides_evaluated")
    df_bad = df.filter(F.col("is_valid") == False)

    # Extract all data columns to group into the 'bad_row' string column
    row_columns = [F.col(c) for c in df_bad.columns if c not in ["is_valid", "failed_validations", "cdc_sequence_ts"]]

    return df_bad.select(
        F.col("ride_id"), # Optional: Kept for convenient tracking alongside the JSON payload
        F.current_timestamp().alias("redirect_timestamp"),
        F.col("failed_validations"),
        F.to_json(F.struct(*row_columns)).alias("bad_row_data")
    )


# --- 4. Final Silver Unified CDC Streaming Table ---
dp.create_streaming_table(
    name="uber_lakehouse.silver.unified_rides",
    comment="Cleaned, unified, and validated streaming rides with dynamic CDC handling",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    }
)

# Merge the stream and resolve statuses natively handling partial payloads
dp.create_auto_cdc_flow(
    target="uber_lakehouse.silver.unified_rides",
    source="unified_rides_valid_staging",
    keys=["ride_id"],
    sequence_by=F.col("cdc_sequence_ts"), # The latest timestamp determines the final row status
    stored_as_scd_type=1,
    except_column_list=["cdc_sequence_ts"],
    ignore_null_updates=True # <-- Solves the partial payload overwrite issue
)