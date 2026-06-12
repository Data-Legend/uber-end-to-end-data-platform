# Bronze Transformations

This folder contains the 8 source files Lakeflow uses to build the Bronze layer of `uber_lakehouse.bronze.*`. Lakeflow auto-discovers any `.py` file in this folder when the pipeline runs.

## Files in this folder
- rides_raw.py            -> @dp.table             -> uber_lakehouse.bronze.rides_raw
                                                     Auto Loader streaming from s3a://uber-end-to-end/rides_batches/
- rides_stream.py         -> @dp.table             -> uber_lakehouse.bronze.rides_stream
                                                     Kafka streaming from Azure Event Hub `streamingdata`
- ride_statuses.py        -> @dp.materialized_view -> uber_lakehouse.bronze.ride_statuses
- payment_methods.py      -> @dp.materialized_view -> uber_lakehouse.bronze.payment_methods
- cancellation_reasons.py -> @dp.materialized_view -> uber_lakehouse.bronze.cancellation_reasons
- vehicle_types.py        -> @dp.materialized_view -> uber_lakehouse.bronze.vehicle_types
- vehicle_makes.py        -> @dp.materialized_view -> uber_lakehouse.bronze.vehicle_makes
- cities.py               -> @dp.materialized_view -> uber_lakehouse.bronze.cities

Dimension files all read from s3a://uber-end-to-end/dimensions/<table>.csv with the same template.

## Conventions
- Every table has these metadata columns: _ingested_at, _source_file (or _source_file_name), _source_system, plus _rescued_data (rides_raw) or _corrupt_record (dimensions).
- Every table sets these Delta properties: quality=bronze, layer=bronze, delta.enableChangeDataFeed=true, delta.autoOptimize.optimizeWrite=true, delta.autoOptimize.autoCompact=true.
- Never paste secrets in these files. Read configuration via spark.conf.get("<key>") and supply the value in Pipeline Settings -> Configuration.

## To add a new source
1. Create a new .py file here using one of the existing files as a template.
2. Pick the right decorator: @dp.table for streaming, @dp.materialized_view for batch/overwrite.
3. Always include the standard metadata columns.
4. If the source needs credentials, add them to Pipeline Configuration in the UI.
5. Save and run the pipeline - Lakeflow auto-discovers the new file.

## DO NOT
- Modify existing table names - Silver depends on them.
- Add transformations beyond minimal metadata enrichment. Cleaning, dedup, and casting happen in Silver.
- Commit secrets. Ever.

## Reference
See ../../_ops/README.md for the full project overview and ../../_ops/silver_handoff.md for the Bronze -> Silver contract.