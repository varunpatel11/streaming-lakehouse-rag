SELECT
    event_id,
    sku,
    product_name,
    category,
    region,
    retailer,
    CAST(price_usd AS DOUBLE) AS price_usd,
    CAST(inventory_units AS INTEGER) AS inventory_units,
    event_type,
    bulletin_text,
    CAST(event_ts AS TIMESTAMP) AS event_ts,
    CAST(updated_at AS TIMESTAMP) AS updated_at,
    source_url,
    CASE
        WHEN inventory_units <= 25 THEN TRUE
        ELSE FALSE
    END AS is_low_stock,
    CASE
        WHEN event_type = 'incident_bulletin' THEN TRUE
        ELSE FALSE
    END AS is_incident
FROM {{ source('silver', 'silver_market_events') }}
