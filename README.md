# RMA — Risk Management Architecture
### Banking Fraud Detection & Risk Data Engineering Platform

RMA (Risk Management Architecture) is a banking-oriented data engineering platform designed to demonstrate how transaction data can be ingested, processed, transformed into account-level risk indicators, and delivered through a structured analytical data architecture.

Built using the IBM AMLSim synthetic banking dataset, the project combines event ingestion, distributed data processing, open table formats, object storage, catalog management, workflow orchestration, and automated data-quality validation.

The objective is to demonstrate an integrated data engineering workflow inspired by banking fraud detection and operational risk management use cases.

---

## 1. Business Context

Financial institutions process large volumes of transactions across accounts, customers, and counterparties.

Identifying potentially suspicious activity requires more than simply examining individual transactions. It involves understanding:

- Transaction frequency and value.
- Incoming and outgoing account activity.
- Relationships between accounts.
- Unusual transaction patterns.
- Concentration of activity across counterparties.
- Changes in account behaviour.
- The reliability and completeness of analytical datasets.

RMA explores these requirements through a layered data engineering architecture.

The platform transforms raw transaction records into structured account-level indicators and risk classifications that can support downstream investigation and analytical workflows.

The risk methodology is rule-based and inspired by banking risk concepts. It is an educational implementation, not a certified regulatory risk engine.

---

## 2. Architecture Overview

The platform follows a Medallion-style data architecture:

**Bronze → Silver → Gold**

A Quarantine layer is reserved in the architectural design for future implementation.

### Data Flow

1. Synthetic banking data is obtained from IBM AMLSim.
2. Python utilities publish banking records to Apache Kafka.
3. Apache Flink processes Kafka data and persists the resulting datasets in Apache Iceberg.
4. Bronze stores the ingested banking records.
5. Silver produces cleaned transaction data and account-level analytical features.
6. Gold organizes account-level results into risk categories.
7. Apache Airflow orchestrates Gold-layer quality validation.

### Technology Architecture

| Component | Responsibility |
|---|---|
| Python | Data ingestion utilities and automation |
| Apache Kafka | Event ingestion and message transport |
| Apache Flink | Distributed data processing |
| Apache Iceberg | Transactional lakehouse tables |
| Apache Polaris | Iceberg REST catalog management |
| RustFS | S3-compatible object storage |
| PostgreSQL | Metadata and catalog persistence |
| Apache Airflow | Workflow orchestration and quality automation |
| Docker Compose | Local service deployment |

### Architectural Design

The platform separates infrastructure services from application-level processing.

Kafka handles ingestion, Flink performs transformations, Iceberg manages analytical tables, Polaris provides catalog services, and RustFS stores the underlying data objects.

PostgreSQL supports the metadata and persistence requirements of the platform, while Airflow coordinates downstream validation workflows.

---

## 3. Dataset

RMA uses the IBM AMLSim `1Kvertices-100Kedges` synthetic banking dataset.

The dataset represents a network of banking accounts and transactions, including simulated suspicious activity.

### Dataset Baseline

| Dataset | Records |
|---|---:|
| Accounts | 1,000 |
| Transactions | 117,533 |
| Transaction-level fraud records | 175 |
| Generated alerts | 175 |

The dataset includes account attributes, transaction details, fraud indicators, and generated alerts.

The source dataset is not committed to this repository. A Python download utility is included to help retrieve the dataset.

---

## 4. Bronze Layer — Raw Data Ingestion

The Bronze layer provides the initial persistence layer for banking data.

### Ingestion Workflow

Python-based ingestion utilities publish account and transaction records to Kafka topics.

The producer supports chunk-based publishing and attaches ingestion metadata to incoming messages.

Apache Flink reads the Kafka records and persists the bounded batch results into Apache Iceberg tables.

### Responsibilities

- Preserve ingested banking records.
- Maintain transaction identifiers.
- Retain source information and ingestion metadata.
- Provide a consistent foundation for downstream transformations.

### Validated Baseline

| Validation | Result |
|---|---:|
| Transaction records | 117,533 |
| Unique transaction identifiers | 117,533 |
| Account records | 1,000 |

The current implementation uses bounded Kafka processing to establish a reproducible batch baseline.

Continuous streaming is a planned extension rather than a currently implemented end-to-end capability.

---

## 5. Silver Layer — Data Transformation & Feature Engineering

The Silver layer transforms ingested banking data into cleaned and analytically useful datasets.

This layer moves beyond raw transaction persistence and derives account-level behavioural and network indicators.

### Transaction Processing

The transaction-cleaning process establishes a consistent dataset for subsequent aggregation and feature engineering.

### Account-Level Features

The feature engineering approach considers several dimensions of account activity.

**Transaction Activity**
- Total outgoing transaction count.
- Total incoming transaction count.
- Outgoing and incoming transaction amounts.
- Average transaction activity.
- High transaction activity indicators.

**Counterparty Analysis**
- Number of unique counterparties.
- Incoming and outgoing account relationships.
- Account connectivity and relationship breadth.

**Network Behaviour**
- Fan-in patterns.
- Fan-out patterns.
- Broad network activity.
- Account relationship characteristics.

**Risk Indicators**

The derived features contribute to a rule-based account risk-scoring approach.

Indicators include:

- High outgoing activity.
- High incoming activity.
- High outgoing amounts.
- High incoming amounts.
- Fan-in behaviour.
- Fan-out behaviour.
- Broad network relationships.

These indicators are combined to produce an account-level risk score and corresponding risk classification.

### Risk Classification

Accounts are assigned to three risk bands:

| Risk Band | Accounts | Share |
|---|---:|---:|
| LOW | 948 | 94.8% |
| MEDIUM | 47 | 4.7% |
| HIGH | 5 | 0.5% |
| **Total** | **1,000** | **100%** |

The classification represents the output of the implemented rule-based scoring methodology on the selected synthetic dataset.

It should not be interpreted as a calibrated probability of fraud.

---

## 6. Gold Layer — Analytical Data Products

The Gold layer provides structured account-level datasets for downstream analytical consumption.

Rather than exposing raw transaction records, it organizes the derived risk information into meaningful outputs.

### Gold Datasets

| Dataset | Purpose |
|---|---|
| `safe_accounts` | LOW-risk account population |
| `medium_risk_accounts` | MEDIUM-risk account population |
| `high_risk_accounts` | HIGH-risk account population |
| `risk_band_summary` | Aggregated risk classification results |

### Analytical Value

The Gold layer enables:

- Risk-segmented account analysis.
- Account-level risk review.
- Risk distribution analysis.
- Downstream reporting and analytical integration.
- Reconciliation between Silver and Gold datasets.

The intention is to establish a reliable analytical data layer rather than build a dashboard-specific implementation.

---

## 7. Data Quality & Reconciliation

Data quality is an important part of the RMA architecture.

The platform includes SQL-based validation logic and an Apache Airflow workflow to verify the integrity and coverage of Gold-layer datasets.

### Airflow DAG

**DAG ID:** `rma_gold_quality_pipeline`

### Execution Workflow

**1. `gold_reconciliation`**

Validates record counts and account uniqueness across Silver and Gold datasets.

**2. `gold_account_coverage`**

Checks account coverage, duplicate records, missing accounts, and unexpected accounts.

**3. `missing_account_validation`**

Identifies accounts present in Silver but absent from the Gold layer.

**4. `final_quality_gate`**

Confirms that the preceding validation tasks completed successfully.

The DAG also includes start and end tasks to establish the execution boundaries.

### Verified Execution

**Execution date:** 7 December 2026

**Overall DAG status:** SUCCESS

| Airflow Task | Execution Result |
|---|---|
| start | SUCCESS |
| gold_reconciliation | SUCCESS |
| gold_account_coverage | SUCCESS |
| missing_account_validation | SUCCESS |
| final_quality_gate | SUCCESS |
| end | SUCCESS |

All six tasks completed successfully during the verified execution.

This demonstrates that the implemented Gold quality workflow can be orchestrated and executed through Airflow.

---

## 8. Deployment Architecture

RMA is deployed as a local Docker Compose environment.

The infrastructure services are maintained separately from the data processing and orchestration logic.

### Deployment Components

- Kafka broker.
- Flink JobManager and TaskManager.
- PostgreSQL.
- RustFS object storage.
- Apache Polaris catalog.
- Airflow webserver and scheduler.

### Configuration

Environment-specific credentials and configuration values are supplied through environment variables.

The repository provides an `.env.example` template.

The actual `.env` file, private keys, generated runtime configuration, and local dataset files are excluded from version control.

### General Startup Workflow

1. Clone the repository.
2. Review the deployment prerequisites.
3. Configure environment variables using `.env.example`.
4. Review the Docker Compose configuration.
5. Start the required services.
6. Verify service availability.
7. Execute the ingestion and processing workflow.
8. Run the Airflow Gold quality pipeline.

The deployment is intended for local development and demonstration, not production banking infrastructure.

---

## 9. Project Structure

```text
RMA/
│
├── airflow/
│   └── dags/
│       ├── rma_gold_quality_pipeline.py
│       └── rma_smoke_test.py
│
├── docs/
│   └── architecture.md
│
├── flink/
│   ├── Dockerfile
│   ├── deps/
│   ├── lib/
│   └── sql/
│
├── polaris/
│   └── config/
│
├── postgres/
│   └── init/
│
├── reports/
│   └── data_quality_validation.txt
│
├── scripts/
│   ├── download_amlsim.py
│   ├── kafka_producer.py
│   ├── check_rustfs.py
│   ├── render_flink_catalog.py
│   └── flink/
│       └── submit_sql.py
│
├── sql/
│   └── quality/
│
├── docker-compose.yml
├── .env.example
├── .gitignore
├── setup_rma.sh
└── README.md
```

---

## 10. Implementation Status

| Component | Status |
|---|---|
| Docker infrastructure | Implemented |
| Kafka ingestion | Implemented |
| Bronze layer | Implemented |
| Silver transformations | Implemented |
| Account-level feature engineering | Implemented |
| Rule-based risk scoring | Implemented |
| Gold analytical datasets | Implemented |
| Gold data-quality SQL | Implemented |
| Airflow orchestration | Implemented and tested |
| Bounded batch processing | Implemented |
| Continuous streaming | Future extension |
| Quarantine processing | Future extension |
| Downstream analytical integrations | Future extension |

---

## 11. Limitations & Future Engineering Scope

RMA is an evolving engineering project.

The current implementation establishes a batch-first end-to-end baseline.

Potential extensions include:

- Continuous Kafka-to-Flink streaming.
- Event-time processing and sliding-window aggregations.
- Watermarking and late-arriving event handling.
- Quarantine processing for invalid or rejected records.
- More advanced account-network analysis.
- Additional risk indicators, including concentration-based measures.
- Integration with downstream analytical and investigation systems.

The existing architecture provides a foundation for exploring these capabilities without representing them as completed functionality.

---

## 12. Engineering Takeaways

Building RMA provided practical experience in integrating multiple data platform technologies into a single workflow.

Key engineering areas explored include:

- Kafka-based ingestion and message handling.
- Distributed processing with Apache Flink.
- Lakehouse table management using Apache Iceberg.
- REST catalog integration through Apache Polaris.
- S3-compatible object storage.
- Containerized infrastructure management.
- SQL-based feature engineering.
- Banking-oriented rule-based risk classification.
- Orchestration and automated data-quality validation.

The project emphasizes not only data processing but also data reliability, architectural separation, reproducibility, and analytical readiness.

---

## 13. Repository

**GitHub:** [Banking FDS — RMA](https://github.com/AshishDatapipes/Banking_FDS_RMA_Ashish)

RMA is an educational data engineering implementation built using synthetic banking data. Its risk indicators are illustrative and are not intended to replace institutional fraud detection systems, validated risk models, or regulatory compliance processes.