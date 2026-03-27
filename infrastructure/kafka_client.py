import json
import time
from typing import Any, Optional

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError, TopicAlreadyExistsError

from settings import Settings, logger


TRANSIENT_KAFKA_ERRORS = (KafkaError,)


def get_bootstrap_servers() -> list[str]:
    return [server.strip() for server in Settings.KAFKA_BOOTSTRAP_SERVERS.split(",") if server.strip()]


def ensure_topics_exist(topics: list[str]) -> None:
    if not topics:
        return

    admin_client: KafkaAdminClient | None = None
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=get_bootstrap_servers(),
            request_timeout_ms=Settings.KAFKA_ADMIN_TIMEOUT_MS,
        )
        existing_topics = set(admin_client.list_topics())
        missing_topics = [topic for topic in topics if topic not in existing_topics]
        if not missing_topics:
            return

        new_topics = [
            NewTopic(
                name=topic,
                num_partitions=Settings.KAFKA_TOPIC_PARTITIONS,
                replication_factor=Settings.KAFKA_REPLICATION_FACTOR,
            )
            for topic in missing_topics
        ]
        admin_client.create_topics(new_topics=new_topics, validate_only=False)
        logger.info("Created Kafka topics: %s", ", ".join(missing_topics))
    except TopicAlreadyExistsError:
        logger.info("Kafka topics already exist")
    except KafkaError:
        logger.warning("Failed to ensure Kafka topics exist", exc_info=True)
    finally:
        if admin_client is not None:
            admin_client.close()


class KafkaPublisher:
    def __init__(self) -> None:
        self._producer: Optional[KafkaProducer] = None

    @property
    def producer(self) -> KafkaProducer:
        if self._producer is None:
            self._producer = KafkaProducer(
                bootstrap_servers=get_bootstrap_servers(),
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                key_serializer=lambda value: value.encode("utf-8") if value else None,
                retries=max(Settings.KAFKA_PUBLISH_MAX_RETRIES - 1, 0),
                retry_backoff_ms=Settings.KAFKA_PUBLISH_RETRY_BACKOFF_MS,
                acks="all",
                request_timeout_ms=Settings.KAFKA_PUBLISH_TIMEOUT_SECONDS * 1000,
            )
        return self._producer

    def publish(self, topic: str, message: dict[str, Any], key: Optional[str] = None) -> None:
        ensure_topics_exist([topic])
        last_error: Exception | None = None

        for attempt in range(1, Settings.KAFKA_PUBLISH_MAX_RETRIES + 1):
            try:
                logger.info(
                    "Publishing message to Kafka topic %s (attempt %s/%s)",
                    topic,
                    attempt,
                    Settings.KAFKA_PUBLISH_MAX_RETRIES,
                )
                future = self.producer.send(topic, value=message, key=key)
                metadata = future.get(timeout=Settings.KAFKA_PUBLISH_TIMEOUT_SECONDS)
                self.producer.flush()
                logger.info(
                    "Published Kafka message topic=%s partition=%s offset=%s",
                    metadata.topic,
                    metadata.partition,
                    metadata.offset,
                )
                return
            except TRANSIENT_KAFKA_ERRORS as exc:
                last_error = exc
                logger.warning(
                    "Kafka publish failed for topic %s on attempt %s/%s",
                    topic,
                    attempt,
                    Settings.KAFKA_PUBLISH_MAX_RETRIES,
                    exc_info=True,
                )
                self.close()
                if attempt < Settings.KAFKA_PUBLISH_MAX_RETRIES:
                    time.sleep((Settings.KAFKA_PUBLISH_RETRY_BACKOFF_MS / 1000.0) * attempt)

        if last_error is not None:
            raise last_error
        raise RuntimeError(f"Kafka publish failed for topic {topic}")

    def close(self) -> None:
        if self._producer is not None:
            self._producer.flush()
            self._producer.close()
            self._producer = None


class KafkaBatchConsumer:
    def __init__(self, topics: list[str]) -> None:
        ensure_topics_exist(topics)
        self.consumer = KafkaConsumer(
            *topics,
            bootstrap_servers=get_bootstrap_servers(),
            group_id=Settings.KAFKA_CONSUMER_GROUP,
            auto_offset_reset=Settings.KAFKA_AUTO_OFFSET_RESET,
            enable_auto_commit=True,
            value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        )

    def messages(self):
        return self.consumer

    def close(self) -> None:
        self.consumer.close()
