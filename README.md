# RMA – Risk Management Architecture

A banking risk management and fraud detection data engineering platform built around IBM AMLSim transaction data.

The project demonstrates an end-to-end data engineering architecture for ingesting banking events, processing transaction data, deriving account-level risk indicators, and validating analytical data through orchestrated quality checks.

## Project Architecture

The platform follows a layered data architecture:

**Bronze → Silver → Gold → Quarantine**

- **Bronze:** Raw banking accounts and transaction data ingested through Kafka and stored in Apache Iceberg.
- **Silver:** Cleaned transaction data and account-level risk indicators derived using Apache Flink.
- **Gold:** Risk-segmented account datasets and analytical outputs.
- **Quarantine:** Architectural layer reserved for isolating records that fail validation or processing rules.

## Technology Stack

| Technology | Purpose |
|---|---|
| Apache Kafka | Banking event ingestion |
| Apache Flink | Data processing and transformations |
| Apache Iceberg | Lakehouse table format |
| Apache Polaris | Iceberg REST catalog |
| RustFS | S3-compatible object storage |
| PostgreSQL | Metadata and catalog persistence |
| Apache Airflow | Workflow orchestration and data-quality automation |
| Docker Compose | Local infrastructure deployment |
| Python | Automation and integration utilities |
| SQL | Data transformations and quality validation |

## Dataset

The project uses the IBM AMLSim `1Kvertices-100Kedges` dataset.

Current dataset baseline:

- 1,000 banking accounts
- 117,533 transactions
- 175 transaction-level fraud records
- 175 generated alerts

## Implemented Data Layers

### Bronze Layer

Raw banking data is ingested through Kafka and persisted in Iceberg tables.

Validated baseline:
- 117,533 transaction records.
- 117,533 unique transaction identifiers.
- 1,000 account records.

### Silver Layer

Transaction data is cleaned and transformed into account-level risk indicators.

The processing includes:
- Incoming and outgoing transaction activity.
- Transaction amount metrics.
- Counterparty relationship analysis.
- Fan-in and fan-out indicators.
- Network activity indicators.
- Account risk scoring and risk classification.

Current account risk distribution:

| Risk Band | Accounts |
|---|---:|
| LOW | 948 |
| MEDIUM | 47 |
| HIGH | 5 |
| **Total** | **1,000** |

### Gold Layer

The Gold layer contains risk-segmented account datasets:

- `safe_accounts`
- `medium_risk_accounts`
- `high_risk_accounts`
- `risk_band_summary`

The datasets provide a structured analytical layer for downstream risk assessment.

## Airflow Data Quality Pipeline

The Gold quality validation workflow is orchestrated using Apache Airflow.

**DAG:** `rma_gold_quality_pipeline`

Execution sequence:

1. `gold_reconciliation`
   - Validates row counts and account uniqueness across Silver and Gold tables.

2. `gold_account_coverage`
   - Checks account coverage, duplicates, missing accounts and unexpected accounts.

3. `missing_account_validation`
   - Identifies Silver accounts absent from the Gold layer.

4. `final_quality_gate`
   - Confirms successful completion of the preceding validations.

### Verified Execution

**Execution date:** 7 December 2026

**DAG status:** SUCCESS

| Task | Result |
|---|---|
| start | SUCCESS |
| gold_reconciliation | SUCCESS |
| gold_account_coverage | SUCCESS |
| missing_account_validation | SUCCESS |
| final_quality_gate | SUCCESS |
| end | SUCCESS |

All six Airflow tasks completed successfully.

## Deployment

The project uses Docker Compose for local deployment.

Before starting services:

1. Review the Docker Compose configuration.
2. Configure environment variables in `.env`.
3. Ensure credentials and runtime configuration files are excluded from version control.
4. Start the required services using Docker Compose.

Infrastructure configuration and application-level processing are maintained separately.

## Project Status

| Component | Status |
|---|---|
| Docker infrastructure | Implemented |
| Kafka ingestion | Implemented |
| Bronze layer | Implemented |
| Silver layer | Implemented |
| Gold layer | Implemented |
| Gold data-quality checks | Implemented |
| Airflow orchestration | Implemented and tested |
| True continuous streaming | Future extension |
| Downstream analytical integrations | Future extension |

## Documentation

Refer to `docs/architecture.md` for additional architecture details.
