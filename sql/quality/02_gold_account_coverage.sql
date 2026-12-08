WITH gold_accounts AS (

    SELECT account_id, 'LOW' AS gold_segment
    FROM rma_polaris.rma_gold.safe_accounts

    UNION ALL

    SELECT account_id, 'MEDIUM' AS gold_segment
    FROM rma_polaris.rma_gold.medium_risk_accounts

    UNION ALL

    SELECT account_id, 'HIGH' AS gold_segment
    FROM rma_polaris.rma_gold.high_risk_accounts
),

gold_account_counts AS (

    SELECT
        account_id,
        COUNT(*) AS segment_count
    FROM gold_accounts
    GROUP BY account_id
),

coverage_metrics AS (

    SELECT
        'silver_accounts' AS check_name,
        COUNT(*) AS actual_value
    FROM rma_polaris.rma_silver.account_risk

    UNION ALL

    SELECT
        'gold_total_rows',
        COUNT(*)
    FROM gold_accounts

    UNION ALL

    SELECT
        'gold_unique_accounts',
        COUNT(*)
    FROM gold_account_counts

    UNION ALL

    SELECT
        'duplicate_gold_accounts',
        COUNT(*)
    FROM gold_account_counts
    WHERE segment_count > 1

    UNION ALL

    SELECT
        'missing_gold_accounts',
        COUNT(*)
    FROM rma_polaris.rma_silver.account_risk s
    LEFT JOIN gold_account_counts g
        ON s.account_id = g.account_id
    WHERE g.account_id IS NULL

    UNION ALL

    SELECT
        'unexpected_gold_accounts',
        COUNT(*)
    FROM gold_account_counts g
    LEFT JOIN rma_polaris.rma_silver.account_risk s
        ON g.account_id = s.account_id
    WHERE s.account_id IS NULL
)

SELECT
    check_name,
    actual_value,
    CASE
        WHEN check_name = 'silver_accounts'
             AND actual_value = 1000 THEN 'PASS'
        WHEN check_name = 'gold_total_rows'
             AND actual_value = 1000 THEN 'PASS'
        WHEN check_name = 'gold_unique_accounts'
             AND actual_value = 1000 THEN 'PASS'
        WHEN check_name IN (
            'duplicate_gold_accounts',
            'missing_gold_accounts',
            'unexpected_gold_accounts'
        )
             AND actual_value = 0 THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status
FROM coverage_metrics;
