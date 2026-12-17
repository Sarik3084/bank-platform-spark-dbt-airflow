{{ config(materialized='table') }}

SELECT
    customer_id,
    category,
    COUNT(*) AS transaction_count,
    ROUND(SUM(amount), 2) AS total_spend,
    ROUND(AVG(amount), 2) AS average_spend
FROM dbt_dev.transactions_gold
WHERE customer_id IS NOT NULL
  AND category IS NOT NULL
GROUP BY
    customer_id,
    category