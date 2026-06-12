from pyspark import pipelines as dp
from pyspark.sql import functions as F

# 1.city metadata loop array
cities = [    
    {"id": 1, "name": "new_york"},
    {"id": 2, "name": "los_angeles"},
    {"id": 3, "name": "chicago"},
    {"id": 4, "name": "houston"},
    {"id": 5, "name": "phoenix"},
    {"id": 6, "name": "philadelphia"},
    {"id": 7, "name": "san_antonio"},
    {"id": 8, "name": "san_diego"},
    {"id": 9, "name": "dallas"},
    {"id": 10, "name": "san_jose"}
]

# 2. Python loops through each city to build your DLT live tables automatically
for city in cities:
    city_id = city["id"]
    city_name = city["name"]
    
    # We use a factory function pattern to pin the loop values cleanly
    def make_city_table(cid, cname):
        @dp.materialized_view(
            name=f"gold.trips_{cname}",
            comment=f"Materialized gold segment table for {cname.replace('_', ' ').title()}",
            table_properties={"layer": "gold", "quality": "gold"}
        )
        def generate_city_data():
            # inside DLT context, reference it directly via LIVE
            return (
                spark.read.table("LIVE.unified_trips_gold")
                .filter(F.col("pickup_city_id") == cid)
            )
        return generate_city_data

    # Instantiate the table definition inside the engine execution space
    globals()[f"trips_{city_name}"] = make_city_table(city_id, city_name)