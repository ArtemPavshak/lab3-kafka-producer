import csv
import json
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError



DEFAULT_TOPICS = ("Topic1", "Topic2")
REQUIRED_COLUMNS = {
    "trip_id",
    "start_time",
    "end_time",
    "bikeid",
    "tripduration",
    "from_station_id",
    "from_station_name",
    "to_station_id",
    "to_station_name",
    "usertype",
    "gender",
    "birthyear",
}


def get_env(name: str, default: str) -> str:
    value = os.getenv(name)
    return value if value not in (None, "") else default


def parse_topics(raw_topics: str) -> list[str]:
    topics = [topic.strip() for topic in raw_topics.split(",") if topic.strip()]
    if not topics:
        raise ValueError("KAFKA_TOPICS must contain at least one topic name.")
    return topics


def parse_optional_int(name: str) -> int | None:
    raw_value = os.getenv(name)
    if raw_value in (None, ""):
        return None

    try:
        value = int(raw_value)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer.") from exc

    if value <= 0:
        raise ValueError(f"{name} must be greater than zero.")
    return value


def normalize_row(row: dict[str, str | None]) -> dict[str, str | None]:
    return {key: value.strip() if isinstance(value, str) else value for key, value in row.items()}


def build_message(row: dict[str, str | None], record_number: int, csv_path: Path) -> dict:
    return {
        "source": csv_path.name,
        "event_type": "divvy_trip",
        "published_at": datetime.now(timezone.utc).isoformat(),
        "record_number": record_number,
        "trip": normalize_row(row),
    }


def iter_csv_messages(csv_path: Path, max_records: int | None) -> Iterable[tuple[str, dict]]:
    with csv_path.open("r", encoding="utf-8-sig", newline="") as csv_file:
        reader = csv.DictReader(csv_file)
        if reader.fieldnames is None:
            raise ValueError(f"CSV file {csv_path} does not contain a header row.")

        missing_columns = REQUIRED_COLUMNS.difference(reader.fieldnames)
        if missing_columns:
            missing = ", ".join(sorted(missing_columns))
            raise ValueError(f"CSV file is missing required columns: {missing}")

        for record_number, row in enumerate(reader, start=1):
            trip_id = row.get("trip_id")
            if not trip_id:
                logging.warning("Skipping row %s because trip_id is empty.", record_number)
                continue

            yield trip_id, build_message(row, record_number, csv_path)

            if max_records is not None and record_number >= max_records:
                break


def wait_for_kafka(bootstrap_servers: str, attempts: int = 30, delay_seconds: float = 2.0) -> None:
    last_error: Exception | None = None

    for attempt in range(1, attempts + 1):
        try:
            admin = KafkaAdminClient(
                bootstrap_servers=bootstrap_servers,
                client_id="divvy-trips-admin-check",
                request_timeout_ms=5000,
                api_version_auto_timeout_ms=5000,
            )
            admin.close()
            logging.info("Kafka is available.")
            return
        except Exception as exc:
            last_error = exc
            logging.info("Waiting for Kafka (%s/%s): %s", attempt, attempts, exc)
            time.sleep(delay_seconds)

    raise RuntimeError("Kafka did not become available in time.") from last_error


def ensure_topics(bootstrap_servers: str, topics: list[str]) -> None:
    admin = KafkaAdminClient(
        bootstrap_servers=bootstrap_servers,
        client_id="divvy-trips-topic-admin",
    )

    try:
        existing_topics = set(admin.list_topics())
        topics_to_create = [
            NewTopic(name=topic, num_partitions=2, replication_factor=2)
            for topic in topics
            if topic not in existing_topics
        ]

        if not topics_to_create:
            logging.info("Topics already exist: %s", ", ".join(topics))
            return

        try:
            admin.create_topics(new_topics=topics_to_create, validate_only=False)
            logging.info("Created topics: %s", ", ".join(topic.name for topic in topics_to_create))
        except TopicAlreadyExistsError:
            logging.info("Topics were created by another process.")
    finally:
        admin.close()


def create_producer(bootstrap_servers: str, client_id: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        client_id=client_id,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=5,
        linger_ms=10,
    )


def publish_csv() -> int:
    bootstrap_servers = get_env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9093")
    topics = parse_topics(get_env("KAFKA_TOPICS", ",".join(DEFAULT_TOPICS)))
    csv_path = Path(get_env("CSV_PATH", "data/Divvy_Trips_2019_Q4.csv"))
    client_id = get_env("PRODUCER_CLIENT_ID", "divvy-trips-producer")
    send_delay_seconds = float(get_env("SEND_DELAY_SECONDS", "0"))
    flush_every = int(get_env("PRODUCER_FLUSH_EVERY", "1000"))
    max_records = parse_optional_int("MAX_RECORDS")

    if not csv_path.exists():
        raise FileNotFoundError(f"CSV file was not found: {csv_path}")
    if flush_every <= 0:
        raise ValueError("PRODUCER_FLUSH_EVERY must be greater than zero.")
    if send_delay_seconds < 0:
        raise ValueError("SEND_DELAY_SECONDS cannot be negative.")

    wait_for_kafka(bootstrap_servers)
    ensure_topics(bootstrap_servers, topics)

    producer = create_producer(bootstrap_servers, client_id)
    published_records = 0
    published_messages = 0

    try:
        for key, message in iter_csv_messages(csv_path, max_records):
            for topic in topics:
                producer.send(topic, key=key, value=message)
                published_messages += 1

            published_records += 1

            if published_records % flush_every == 0:
                producer.flush()
                logging.info(
                    "Published %s CSV records and %s Kafka messages.",
                    published_records,
                    published_messages,
                )

            if send_delay_seconds:
                time.sleep(send_delay_seconds)

        producer.flush()
    finally:
        producer.close()

    logging.info(
        "Finished publishing %s CSV records to %s topic(s), %s Kafka messages total.",
        published_records,
        len(topics),
        published_messages,
    )
    return published_records


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    publish_csv()


if __name__ == "__main__":
    main()
