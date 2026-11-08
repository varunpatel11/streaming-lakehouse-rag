WITH base AS (
    SELECT * FROM {{ ref('stg_market_events') }}
)
SELECT
    sku,
    region,
    category,
    COUNT(*) AS total_events,
    SUM(CASE WHEN is_low_stock THEN 1 ELSE 0 END) AS low_stock_events,
    SUM(CASE WHEN is_incident THEN 1 ELSE 0 END) AS incident_events,
    ROUND(MIN(price_usd), 2) AS min_price_usd,
    ROUND(MAX(price_usd), 2) AS max_price_usd,
    ROUND(AVG(price_usd), 2) AS avg_price_usd,
    ROUND(COALESCE(STDDEV_POP(price_usd), 0.0), 2) AS price_stddev_usd,
    MIN(inventory_units) AS min_inventory_units,
    MAX(updated_at) AS latest_updated_at
FROM base
GROUP BY sku, region, category
