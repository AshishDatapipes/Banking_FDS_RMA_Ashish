# RMA – Risk Management Architecture

## 1. Overview

RMA is an educational banking risk management and fraud detection data engineering platform built using IBM AMLSim synthetic transaction data.

It demonstrates a batch-first lakehouse architecture for ingesting banking data, processing transactions, deriving account-level risk indicators, and validating analytical datasets through orchestrated data-quality checks.

The initial deployment uses a local, single-node Docker Compose environment.

## 2. Architecture

The platform follows a medallion-style data architecture:

**Bronze → Silver → Gold**

A Quarantine layer is reserved for future implementation.

### Data Flow

```text
IBM AMLSim Dataset
        |
        v
   Python Utilities
        |
        v
      Kafka
        |
        v
      Flink
        |
        v
  Bronze (Iceberg)
        |
        v
  Silver (Iceberg)
        |
        v
   Gold (Iceberg)
        |
        v
 Airflow Quality Checks
```

## 3. Technology Stack

| Component | Technology | Responsibility |
|---|---|---|
| Event ingestion | Apache Kafka | Banking transaction event distribution |
| Processing | Apache Flink | Data transformation and feature engineering |
| Lakehouse format | Apache Iceberg | Structured analytical table storage |
| Catalog | Apache Polaris | Iceberg REST catalog management |
| Object storage | RustFS | S3-compatible data storage |
| Metadata persistence | PostgreSQL | Catalog and platform metadata persistence |
| Orchestration | Apache Airflow | Workflow scheduling and quality validation |
| Deployment | Docker Compose | Local infrastructure deployment |
| Automation | Python | Dataset handling and integration utilities |
| Transformations | SQL | Data processing and quality checks |

## 4. Data Layers

### Bronze

The Bronze layer stores ingested source data in Iceberg tables.

Responsibilities:
- Preserve source transaction and account records.
- Support repeatable ingestion and downstream processing.
- Maintain the raw-data foundation for subsequent transformations.

The initial dataset baseline contains:
- 1,000 accounts.
- 117,533 transactions.
- 175 transaction-level fraud records.

### Silver

The Silver layer contains cleaned and transformed transaction data and account-level risk indicators.

Implemented processing includes:
- Incoming and outgoing transaction activity.
- Transaction count and amount metrics.
- Counterparty relationship analysis.
- Fan-in and fan-out indicators.
- Network activity indicators.
- Rule-based account risk scoring and classification.

### Gold

The Gold layer provides risk-segmented analytical datasets.

Implemented outputs include:
- `safe_accounts`
- `medium_risk_accounts`
- `high_risk_accounts`
- `risk_band_summary`

The validated account distribution is:

| Risk Band | Accounts |
|---|---:|
| LOW | 948 |
| MEDIUM | 47 |
| HIGH | 5 |
| **Total** | **1,000** |

Risk classification is based on implemented rules and derived indicators. It is not a trained machine-learning model.

### Quarantine

Quarantine is a planned architectural layer for isolating invalid records and records that fail processing or business-rule validations.

It is not yet implemented as an operational pipeline component.

## 5. Catalog and Storage Architecture

Apache Iceberg provides the table format for the lakehouse.

Apache Polaris provides the REST catalog used to manage Iceberg table metadata.

RustFS provides S3-compatible object storage for the warehouse.

PostgreSQL supports persistent metadata and catalog-related services.

This separation distinguishes analytical table storage, catalog management and metadata persistence.

## 6. Workflow Orchestration and Data Quality

Apache Airflow orchestrates the Gold-layer data-quality workflow.

**DAG:** `rma_gold_quality_pipeline`

The implemented workflow includes:

1. Gold reconciliation.
2. Account coverage validation.
3. Missing account identification.
4. Final quality gate.

The workflow was successfully executed on 7 December 2026, with all six DAG tasks reporting SUCCESS.

## 7. Risk Management Context

The project incorporates concepts inspired by Basel III and banking operational risk management.

Examples include:
- Suspicious transaction activity indicators.
- Counterparty concentration.
- Fan-in and fan-out behaviour.
- Account-level risk segmentation.
- Data-quality controls supporting risk analytics.

This is an educational engineering implementation. It is not a certified regulatory compliance solution or a production banking risk engine.

## 8. Deployment Scope

The initial deployment is a single-node development environment using Docker Compose.

The platform demonstrates integration between ingestion, processing, lakehouse storage, catalog management and workflow orchestration.

The current implementation is batch-first. Continuous streaming, high availability, production security hardening and downstream analytical integrations remain future extensions.

## 9. Current Implementation Status

| Component | Status |
|---|---|
| Docker Compose infrastructure | Implemented |
| Kafka ingestion | Implemented |
| Bronze Iceberg layer | Implemented |
| Silver processing | Implemented |
| Gold analytical datasets | Implemented |
| Polaris catalog integration | Implemented |
| RustFS object storage | Implemented |
| Airflow orchestration | Implemented and tested |
| Gold data-quality validation | Implemented and tested |
| Operational Quarantine pipeline | Planned |
| Continuous streaming | Future extension |
| Downstream analytical integrations | Future extension |