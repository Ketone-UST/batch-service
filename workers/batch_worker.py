from database.session import init_db
from factory import ServiceFactory
from infrastructure.kafka_client import KafkaBatchConsumer
from models.event_models import IndexBatchEvent, SplitPipelineEvent
from settings import Settings, logger


def main() -> None:
    init_db()
    pipeline = ServiceFactory.get_document_batch_service()
    consumer = KafkaBatchConsumer(
        topics=[Settings.KAFKA_SPLIT_TOPIC, Settings.KAFKA_INDEX_TOPIC]
    )
    logger.info(
        "Kafka worker started. split_topic=%s index_topic=%s",
        Settings.KAFKA_SPLIT_TOPIC,
        Settings.KAFKA_INDEX_TOPIC,
    )

    try:
        for message in consumer.messages():
            payload = message.value
            logger.info("Received Kafka message from topic %s", message.topic)

            try:
                if message.topic == Settings.KAFKA_SPLIT_TOPIC:
                    pipeline.handle_split_event(SplitPipelineEvent.model_validate(payload))
                elif message.topic == Settings.KAFKA_INDEX_TOPIC:
                    pipeline.handle_index_event(IndexBatchEvent.model_validate(payload))
                else:
                    logger.warning("Skipping message from unknown topic %s", message.topic)
            except Exception:
                logger.exception("Kafka worker failed while processing topic %s", message.topic)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
