import os
import json
import base64
import logging
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s – %(message)s"
)
logger = logging.getLogger("ImageKafkaProducer")

class ImageMessageProducer:
    def __init__(
        self,
        broker: str,
        topic: str,
        *,
        retries: int = 3,
        acks: str = 'all',
        value_serializer = None,
        batch_size: int = None,
        linger_ms: int = None,
        compression_type: str = None
    ):
        """
        Initialize the Kafka producer for sending image messages.

        :param broker: Kafka bootstrap server string (e.g. 'localhost:9092')
        :param topic: Kafka topic name to produce to
        :param retries: number of retry attempts
        :param acks: acknowledgement setting (‘all’, ‘1’, ‘0’)
        :param value_serializer: function to serialize message values
        :param batch_size: optional batch.size config
        :param linger_ms: optional linger.ms config
        :param compression_type: optional compression.type config (e.g., 'gzip', 'snappy')
        """
        self.topic = topic
        producer_config = {
            'bootstrap_servers': broker,
            'acks': acks,
            'retries': retries,
        }
        # add optional config if provided
        if value_serializer:
            producer_config['value_serializer'] = value_serializer
        if batch_size is not None:
            producer_config['batch_size'] = batch_size
        if linger_ms is not None:
            producer_config['linger_ms'] = linger_ms
        if compression_type:
            producer_config['compression_type'] = compression_type

        logger.info(f"Initializing KafkaProducer to broker {broker}, topic {topic}")
        self.producer = KafkaProducer(**producer_config)

    def send(self, message: dict, key: bytes = None, timeout: int = 60) -> dict:
        """
        Sends a message dict to Kafka.

        :param message: Python dict to send as message value
        :param key: optional message key (bytes)
        :param timeout: time to wait for acknowledgement
        :return: dict containing status_code, error (None on success)
        """
        try:
            logger.debug(f"Sending message to topic={self.topic}: {message}")
            future = self.producer.send(self.topic, key=key, value=message)
            self.producer.flush()
            record_metadata = future.get(timeout=timeout)
            logger.info(
                f"Message sent: topic={record_metadata.topic}, partition={record_metadata.partition}, "
                f"offset={record_metadata.offset}"
            )
            return {'status_code': 200, 'error': None}
        except KafkaError as ke:
            logger.error(f"Kafka error during send: {ke}", exc_info=True)
            return {'status_code': 500, 'error': str(ke)}
        except Exception as ex:
            logger.error(f"Unexpected error during send: {ex}", exc_info=True)
            return {'status_code': 500, 'error': str(ex)}

    def close(self):
        logger.info("Closing KafkaProducer connection")
        try:
            self.producer.close()
        except Exception as ex:
            logger.warning(f"Error closing producer: {ex}", exc_info=True)
