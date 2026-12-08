SET 'execution.runtime-mode' = 'batch';

USE CATALOG rma_polaris;

SHOW CATALOGS;

CREATE DATABASE IF NOT EXISTS rma_polaris.rma_test_namespace;

CREATE TABLE rma_polaris.rma_test_namespace.transactions_smoke (
    transaction_id STRING,
    amount DOUBLE,
    event_time TIMESTAMP(3)
);

INSERT INTO rma_polaris.rma_test_namespace.transactions_smoke VALUES
    ('TXN-SMOKE-001', 1250.50, TIMESTAMP '2026-11-26 09:00:00'),
    ('TXN-SMOKE-002', 2500.75, TIMESTAMP '2026-11-26 09:01:00'),
    ('TXN-SMOKE-003', 3750.25, TIMESTAMP '2026-11-26 09:02:00');

SELECT * FROM rma_polaris.rma_test_namespace.transactions_smoke
ORDER BY transaction_id;
