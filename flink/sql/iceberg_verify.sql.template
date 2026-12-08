SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'batch';

USE CATALOG rma_polaris;

SELECT transaction_id, amount, event_time
FROM rma_polaris.rma_test_namespace.transactions_smoke
ORDER BY transaction_id;
