#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"

echo "Initializing RMA - Risk Management Architecture"

# ==================================================
# 1. PROJECT DIRECTORY STRUCTURE
# ==================================================

mkdir -p \
    airflow/dags \
    airflow/logs \
    airflow/plugins \
    flink/jobs \
    flink/checkpoints \
    flink/savepoints \
    kafka \
    apicurio \
    minio \
    postgres/init \
    trino/catalog \
    scripts \
    docs \
    monitoring/prometheus \
    monitoring/grafana

# ==================================================
# 2. ENVIRONMENT CONFIGURATION
# ==================================================

if [[ ! -f .env.example ]]; then
cat > .env.example <<'ENV'
POSTGRES_USER=rma_user
POSTGRES_PASSWORD=CHANGE_ME_POSTGRES
POSTGRES_DB=rma_metadata
POSTGRES_PORT=15434

KAFKA_PORT=29094

FLINK_UI_PORT=18087

MINIO_ROOT_USER=rma_admin
MINIO_ROOT_PASSWORD=CHANGE_ME_MINIO_PASSWORD
MINIO_API_PORT=19000
MINIO_CONSOLE_PORT=19001

AIRFLOW_USER=admin
AIRFLOW_PASSWORD=CHANGE_ME_AIRFLOW
AIRFLOW_PORT=18088
ENV
fi

if [[ ! -f .env ]]; then
    cp .env.example .env
fi

# ==================================================
# 3. POSTGRES DATABASE INITIALIZATION
# ==================================================

cat > postgres/init/01-databases.sql <<'SQL'
CREATE DATABASE airflow;
SQL

# ==================================================
# 4. DOCKER COMPOSE CONFIGURATION
# ==================================================

cat > docker-compose.yml <<'COMPOSE'
name: rma

services:

  # ---------------- POSTGRESQL ----------------

  postgres:
    image: postgres:15
    container_name: rma-postgres
    restart: unless-stopped
    env_file: .env
    environment:
      POSTGRES_USER: ${POSTGRES_USER}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
      POSTGRES_DB: ${POSTGRES_DB}
    ports:
      - "${POSTGRES_PORT}:5432"
    volumes:
      - rma_postgres_data:/var/lib/postgresql/data
      - ./postgres/init:/docker-entrypoint-initdb.d:ro
    mem_limit: 1g
    cpus: 1.0
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${POSTGRES_USER}"]
      interval: 10s
      timeout: 5s
      retries: 10

  # ---------------- KAFKA ----------------

  kafka:
    image: apache/kafka:4.3.2
    container_name: rma-kafka
    restart: unless-stopped
    ports:
      - "${KAFKA_PORT}:29094"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: INTERNAL://:9092,CONTROLLER://:9093,EXTERNAL://:29094
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:9092,EXTERNAL://localhost:${KAFKA_PORT}
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk
    volumes:
      - rma_kafka_data:/var/lib/kafka/data
    mem_limit: 1500m
    cpus: 1.5

  # ---------------- FLINK JOBMANAGER ----------------

  jobmanager:
    image: apache/flink:2.3.0
    container_name: rma-flink-jobmanager
    restart: unless-stopped
    command: jobmanager
    ports:
      - "${FLINK_UI_PORT}:8081"
    environment:
      FLINK_PROPERTIES: |
        jobmanager.rpc.address: jobmanager
        parallelism.default: 2
        state.checkpoints.dir: file:///opt/flink/checkpoints
    volumes:
      - ./flink/jobs:/opt/flink/jobs
      - ./flink/checkpoints:/opt/flink/checkpoints
      - ./flink/savepoints:/opt/flink/savepoints
    mem_limit: 1g
    cpus: 1.0

  # ---------------- FLINK TASKMANAGER ----------------

  taskmanager:
    image: apache/flink:2.3.0
    container_name: rma-flink-taskmanager
    restart: unless-stopped
    command: taskmanager
    depends_on:
      - jobmanager
    environment:
      FLINK_PROPERTIES: |
        jobmanager.rpc.address: jobmanager
        taskmanager.numberOfTaskSlots: 2
    volumes:
      - ./flink/jobs:/opt/flink/jobs
      - ./flink/checkpoints:/opt/flink/checkpoints
      - ./flink/savepoints:/opt/flink/savepoints
    mem_limit: 2g
    cpus: 2.0

  # ---------------- MINIO ----------------

  minio:
    image: quay.io/minio/minio:latest
    container_name: rma-minio
    restart: unless-stopped
    command: server /data --console-address ":9001"
    environment:
      MINIO_ROOT_USER: ${MINIO_ROOT_USER}
      MINIO_ROOT_PASSWORD: ${MINIO_ROOT_PASSWORD}
    ports:
      - "${MINIO_API_PORT}:9000"
      - "${MINIO_CONSOLE_PORT}:9001"
    volumes:
      - rma_minio_data:/data
    mem_limit: 1g
    cpus: 1.0

  # ---------------- AIRFLOW INITIALIZATION ----------------

  airflow-init:
    image: apache/airflow:2.10.5
    container_name: rma-airflow-init
    env_file: .env
    depends_on:
      postgres:
        condition: service_healthy
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://${POSTGRES_USER}:${POSTGRES_PASSWORD}@postgres:5432/airflow
      AIRFLOW__CORE__LOAD_EXAMPLES: "False"
      AIRFLOW_ADMIN_USER: ${AIRFLOW_USER}
      AIRFLOW_ADMIN_PASSWORD: ${AIRFLOW_PASSWORD}
    volumes:
      - ./airflow/dags:/opt/airflow/dags
      - ./airflow/logs:/opt/airflow/logs
      - ./airflow/plugins:/opt/airflow/plugins
    command: >
      bash -c "
      airflow db migrate &&
      airflow users create
      --username ${AIRFLOW_USER}
      --password ${AIRFLOW_PASSWORD}
      --firstname RMA
      --lastname Admin
      --role Admin
      --email admin@rma.local || true
      "
    mem_limit: 1g
    cpus: 1.0

  # ---------------- AIRFLOW WEBSERVER ----------------

  airflow-webserver:
    image: apache/airflow:2.10.5
    container_name: rma-airflow-webserver
    restart: unless-stopped
    env_file: .env
    depends_on:
      postgres:
        condition: service_healthy
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://${POSTGRES_USER}:${POSTGRES_PASSWORD}@postgres:5432/airflow
      AIRFLOW__CORE__LOAD_EXAMPLES: "False"
    ports:
      - "${AIRFLOW_PORT}:8080"
    volumes:
      - ./airflow/dags:/opt/airflow/dags
      - ./airflow/logs:/opt/airflow/logs
      - ./airflow/plugins:/opt/airflow/plugins
    command: webserver
    mem_limit: 1g
    cpus: 1.0

  # ---------------- AIRFLOW SCHEDULER ----------------

  airflow-scheduler:
    image: apache/airflow:2.10.5
    container_name: rma-airflow-scheduler
    restart: unless-stopped
    env_file: .env
    depends_on:
      postgres:
        condition: service_healthy
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://${POSTGRES_USER}:${POSTGRES_PASSWORD}@postgres:5432/airflow
      AIRFLOW__CORE__LOAD_EXAMPLES: "False"
    volumes:
      - ./airflow/dags:/opt/airflow/dags
      - ./airflow/logs:/opt/airflow/logs
      - ./airflow/plugins:/opt/airflow/plugins
    command: scheduler
    mem_limit: 1g
    cpus: 1.0

volumes:
  rma_postgres_data:
  rma_kafka_data:
  rma_minio_data:
COMPOSE

# ==================================================
# 5. ARCHITECTURE DOCUMENTATION
# ==================================================

cat > docs/architecture.md <<'DOC'
# RMA - Risk Management Architecture

## Objective
Build a banking risk management and real-time fraud
detection platform using event-driven architecture.

## Core Technology

- Apache Kafka: Event ingestion and distribution.
- Apache Flink: Real-time processing and feature engineering.
- PostgreSQL: Operational metadata and investigation records.
- MinIO: Object storage.
- Apache Airflow: Workflow orchestration.

## Planned Integrations

- Apicurio: Schema governance.
- Apache Iceberg: Lakehouse table format.
- Trino: Analytical query engine.

Persistent Iceberg catalog selection is a design gate.
No in-memory catalog will be presented as persistent storage.

## Medallion Architecture

Bronze:
Immutable raw banking events.

Silver:
Validated, standardized and enriched transactions.

Gold:
Risk indicators, fraud features and analytical aggregates.

Quarantine:
Invalid records and failed business-rule validations.

## Event Processing

Kafka -> Flink -> Bronze -> Silver -> Gold

Invalid records -> Quarantine

## Risk Management

Reference concepts:
Basel III and banking operational risk management.

This is an educational engineering implementation,
not a certified regulatory compliance solution.

## Deployment Scope

Initial environment:
Docker Compose, single-node development platform.

High availability and production security are
outside the initial deployment scope.
DOC

# ==================================================
# 6. README
# ==================================================

cat > README.md <<'README'
# RMA - Risk Management Architecture

Real-Time Banking Risk Management and Fraud Detection.

## Technology Stack

- Apache Kafka
- Apache Flink
- PostgreSQL
- MinIO
- Apache Airflow
- Apache Iceberg (planned)
- Apicurio (planned)
- Trino (planned)

## Architecture

Event-driven banking data platform using
Bronze, Silver, Gold and Quarantine layers.

See docs/architecture.md for details.

## Deployment

Infrastructure generation is separate from deployment.

Review .env and docker-compose.yml before starting services.
README

# ==================================================
# 7. GITIGNORE
# ==================================================

cat > .gitignore <<'IGNORE'
.env
airflow/logs/
__pycache__/
*.pyc
flink/checkpoints/*
flink/savepoints/*
IGNORE

echo
echo "======================================"
echo "RMA PROJECT SCAFFOLD GENERATED"
echo "======================================"
echo "Location: $PROJECT_DIR"
echo "Containers have NOT been started."
echo "Existing Docker volumes have NOT been touched."
