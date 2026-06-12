CREATE OR REFRESH LIVE TABLE gold.unified_trips_last_24h    
TBLPROPERTIES (
  "quality" = "gold",
  "layer" = "gold"
)
COMMENT "Rolling operational window table containing all consolidated trips from the last 24 hours for real-time monitoring"
AS (
  SELECT * FROM LIVE.unified_trips_gold
  WHERE booking_timestamp >= current_timestamp() - INTERVAL 24 HOURS
);