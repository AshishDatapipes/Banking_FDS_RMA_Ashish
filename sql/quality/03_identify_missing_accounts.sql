WITH gold_accounts AS (

    SELECT account_id FROM rma_polaris.rma_gold.safe_accounts

    UNION

    SELECT account_id FROM rma_polaris.rma_gold.medium_risk_accounts

    UNION

    SELECT account_id FROM rma_polaris.rma_gold.high_risk_accounts
)

SELECT
    s.account_id,
    CASE
        WHEN s.account_id IS NULL THEN 'NULL_ACCOUNT_ID'
        ELSE 'NOT_PRESENT_IN_GOLD'
    END AS issue
FROM rma_polaris.rma_silver.account_risk s
LEFT JOIN gold_accounts g
    ON s.account_id = g.account_id
WHERE g.account_id IS NULL;
