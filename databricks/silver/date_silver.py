from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="uber_lakehouse.silver.date",
    comment="Materialized date dimension table for the silver layer transformations",
    table_properties={
        "quality": "silver",
        "layer": "silver",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def date_silver():
    # Define the date range covering your data samples and future forecasting
    start_date = "2024-01-01"
    end_date = "2027-12-31"

    # Use Spark SQL's sequence function to generate an array of dates, then explode it into individual rows
    base_df = spark.sql(f"""
        SELECT explode(
            sequence(to_date('{start_date}'), to_date('{end_date}'), interval 1 day)
        ) as date
    """)

    # Extract and format useful date attributes
    date_df = base_df.select(
        # Create a numeric date_key (e.g., 20260518) which is standard for joins
        F.date_format(F.col("date"), "yyyyMMdd").cast("int").alias("date_id"),
        
        # Standard date components
        F.col("date").alias("full_date"),
        F.year(F.col("date")).alias("year"),
        F.month(F.col("date")).alias("month"),
        F.dayofmonth(F.col("date")).alias("day"),
        F.quarter(F.col("date")).alias("quarter"),
        
        # Day and Month Names
        F.date_format(F.col("date"), "EEEE").alias("day_name"),   # e.g., "Monday"
        F.date_format(F.col("date"), "MMMM").alias("month_name"), # e.g., "May"
        
        # Day of week and Weekend Flags (1 = Sunday, 7 = Saturday in PySpark by default)
        F.dayofweek(F.col("date")).alias("day_of_week"),
        F.when(F.dayofweek(F.col("date")).isin(1, 7), True).otherwise(False).alias("is_weekend")
    )

    return date_df