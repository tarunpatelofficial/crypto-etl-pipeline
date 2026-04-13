{{ config(materialized='table') }}

SELECT DISTINCT ON (symbol) symbol, price_usd, fetched_at, volume_24h_usd FROM crypto_prices
ORDER BY symbol, fetched_at DESC