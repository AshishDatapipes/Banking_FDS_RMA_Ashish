
import json
import logging
import os

import pandas as pd

from datetime import datetime, timezone
from kafka import KafkaProducer


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

BASE_PATH = "FDS/1Kvertices-100Kedges/"

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:29094"
)

CHUNK_SIZE = 1000

DATASETS = {
    "accounts": {
        "file": "accounts.csv",
        "topic": "rma-accounts",
        "key": "ACCOUNT_ID"
    },
    "transactions": {
        "file": "transactions.csv",
        "topic": "rma-transactions",
        "key": "TX_ID"
    },
    "alerts": {
        "file": "alerts.csv",
        "topic": "rma-alerts",
        "key": "TX_ID"
    }
}


# --------------------------------------------------
# LOGGING
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# KAFKA PRODUCER
# --------------------------------------------------

def create_producer():

    return KafkaProducer(

        bootstrap_servers=BOOTSTRAP_SERVERS,

        key_serializer=lambda key: str(key).encode("utf-8"),

        value_serializer=lambda value: json.dumps(
            value
        ).encode("utf-8"),

        acks="all",

        retries=10,

        max_in_flight_requests_per_connection=1,

        compression_type="gzip",

        batch_size=32768,

        linger_ms=10,

        request_timeout_ms=30000

    )


# --------------------------------------------------
# EVENT SERIALIZATION
# --------------------------------------------------

def serialize_record(row, source_file):

    event = row.to_dict()

    # Convert NumPy/Pandas values into JSON-compatible values.
    event = json.loads(
        json.dumps(event, default=str)
    )

    event["_metadata"] = {
        "source": "IBM_AMLSim",
        "source_file": source_file,
        "ingestion_timestamp_utc": datetime.now(
            timezone.utc
        ).isoformat()
    }

    return event


# --------------------------------------------------
# DATASET INGESTION
# --------------------------------------------------

def ingest_dataset(producer, dataset_name, config):

    file_path = os.path.join(
        BASE_PATH,
        config["file"]
    )

    topic = config["topic"]
    key_column = config["key"]

    logger.info("Starting ingestion: %s", dataset_name)

    total_records = 0

    for chunk_number, chunk in enumerate(
        pd.read_csv(file_path, chunksize=CHUNK_SIZE),
        start=1
    ):

        futures = []

        for _, row in chunk.iterrows():

            message_key = row[key_column]

            event = serialize_record(
                row,
                config["file"]
            )

            future = producer.send(
                topic,
                key=message_key,
                value=event
            )

            futures.append(future)

        # Wait for broker acknowledgements.
        for future in futures:
            future.get(timeout=60)

        producer.flush()

        total_records += len(chunk)

        logger.info(
            "%s | Chunk: %d | Records: %d",
            dataset_name,
            chunk_number,
            total_records
        )

    logger.info(
        "Completed %s | Total records: %d",
        dataset_name,
        total_records
    )

    return total_records


# --------------------------------------------------
# MAIN
# --------------------------------------------------

def main():

    producer = create_producer()

    ingestion_summary = {}

    try:

        for dataset_name, config in DATASETS.items():

            count = ingest_dataset(
                producer,
                dataset_name,
                config
            )

            ingestion_summary[dataset_name] = count

    finally:

        producer.flush()
        producer.close()

    logger.info("========== INGESTION SUMMARY ==========")

    for dataset, count in ingestion_summary.items():

        logger.info("%s: %d records", dataset, count)

    logger.info("Kafka ingestion completed successfully.")


if __name__ == "__main__":
    main()
