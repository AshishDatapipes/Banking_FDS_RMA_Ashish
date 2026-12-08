WITH table_metrics AS (

    SELECT
        'silver_account_risk' AS table_name,
        COUNT(*) AS total_rows,
        COUNT(DISTINCT account_id) AS unique_accounts
    FROM rma_polaris.rma_silver.account_risk

    UNION ALL

    SELECT
        'gold_safe_accounts',
        COUNT(*),
        COUNT(DISTINCT account_id)
    FROM rma_polaris.rma_gold.safe_accounts

    UNION ALL

    SELECT
        'gold_medium_risk_accounts',
        COUNT(*),
        COUNT(DISTINCT account_id)
    FROM rma_polaris.rma_gold.medium_risk_accounts

    UNION ALL

    SELECT
        'gold_high_risk_accounts',
        COUNT(*),
        COUNT(DISTINCT account_id)
    FROM rma_polaris.rma_gold.high_risk_accounts
)

SELECT
    table_name,
    total_rows,
    unique_accounts,
    total_rows - unique_accounts AS duplicate_accounts,
    CASE
        WHEN total_rows = unique_accounts THEN 'PASS'
        ELSE 'FAIL'
    END AS uniqueness_status
FROM table_metrics;
