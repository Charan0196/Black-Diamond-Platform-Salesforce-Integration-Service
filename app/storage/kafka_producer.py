import json
import logging
from confluent_kafka import Producer
from app.config import settings

logger = logging.getLogger(__name__)

class KafkaProducerClient:
    def __init__(self):
        conf = {
            'bootstrap.servers': settings.KAFKA_BOOTSTRAP_SERVERS,
            'error_cb': self._error_cb
        }
        self.producer = Producer(conf)

    def _error_cb(self, err):
        logger.error(f"Kafka Producer error: {err}")

    def _delivery_report(self, err, msg):
        if err is not None:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.debug(f"Message delivered to {msg.topic()} [{msg.partition()}]")

    def publish(self, topic: str, message: dict):
        try:
            self.producer.produce(
                topic,
                value=json.dumps(message).encode('utf-8'),
                callback=self._delivery_report
            )
            # Poll to handle delivery callbacks
            self.producer.poll(0)
            logger.debug(f"Queued message for Kafka topic {topic}")
        except Exception as e:
            logger.error(f"Kafka publish failed: {e}")

    def flush(self):
        """Wait for all outstanding messages in the queue to be delivered."""
        try:
            self.producer.flush()
        except Exception as e:
            logger.error(f"Kafka flush failed: {e}")