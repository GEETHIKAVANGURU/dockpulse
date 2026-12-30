-- Optional, after an AWS run. Replace BUCKET, DAY and ATTEMPT with the
-- exact values from a verified manifest. Never crawl the attempts/ parent.
CREATE EXTERNAL TABLE IF NOT EXISTS dockpulse_daily (
  facility string, shipments bigint, on_time bigint, late_minutes bigint
) PARTITIONED BY (dispatch_day string)
STORED AS PARQUET
LOCATION 's3://BUCKET/dockpulse/catalog/';

ALTER TABLE dockpulse_daily ADD IF NOT EXISTS
PARTITION (dispatch_day='DAY')
LOCATION 's3://BUCKET/dockpulse/attempts/DAY/ATTEMPT/gold/';

-- Weight each facility by shipment count, including the small sites.
SELECT dispatch_day, sum(shipments) AS shipments,
       round(100.0 * sum(on_time) / nullif(sum(shipments), 0), 2) AS on_time_pct,
       sum(late_minutes) AS late_minutes
FROM dockpulse_daily
WHERE dispatch_day='DAY'
GROUP BY dispatch_day;
