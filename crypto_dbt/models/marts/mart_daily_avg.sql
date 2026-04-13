{{ config(materialized='table') }}

SELECT symbol, DATE(fetched_at) as "day", AVG(price_usd) as avg_price_usd, AVG(volume_24h_usd) as avg_volume_24h_usd FROM crypto_prices
GROUP BY symbol, DATE(fetched_at)