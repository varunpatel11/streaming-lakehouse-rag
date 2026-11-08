WITH ranked AS (
    SELECT
        sku,
        product_name,
        category,
        price_usd,
        inventory_units,
        region,
        retailer,
        updated_at,
        ROW_NUMBER() OVER (PARTITION BY sku ORDER BY updated_at DESC, event_id DESC) AS rn
    FROM {{ ref('stg_market_events') }}
),
agg AS (
    SELECT
        sku,
        COUNT(*) AS lifetime_events,
        SUM(CASE WHEN is_incident THEN 1 ELSE 0 END) AS total_incidents,
        SUM(CASE WHEN is_low_stock THEN 1 ELSE 0 END) AS total_low_stock_alerts
    FROM {{ ref('stg_market_events') }}
    GROUP BY sku
)
SELECT
    r.sku,
    r.product_name,
    r.category,
    r.price_usd AS latest_price_usd,
    r.inventory_units AS latest_inventory_units,
    r.region AS latest_region,
    r.retailer AS latest_retailer,
    r.updated_at AS latest_updated_at,
    a.lifetime_events,
    a.total_incidents,
    a.total_low_stock_alerts
FROM ranked r
JOIN agg a ON r.sku = a.sku
WHERE r.rn = 1
