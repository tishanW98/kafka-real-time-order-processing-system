"""
Order Message Producer for Kafka
Handles Avro serialization and implements retry mechanism with DLQ support.
"""

import json
import time
from typing import Dict, Any, Optional
from confluent_kafka import Producer
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
import config


class AvroOrderPublisher:
    """
    Publishes order messages to Kafka with Avro serialization.
    Implements automatic retry logic and dead letter queue for failures.
    """

    def __init__(self, broker_url: Optional[str] = None, registry_url: Optional[str] = None):
        """
        Initialize the order publisher with Kafka and Schema Registry connections.

        Parameters:
            broker_url: Kafka broker address (defaults to config value)
            registry_url: Schema Registry URL (defaults to config value)
        """
        self.broker_address = broker_url or config.KafkaSettings.BROKER_ENDPOINTS
        self.registry_address = registry_url or config.KafkaSettings.REGISTRY_ENDPOINT

        # Setup Avro serialization
        self._initialize_serializer()

        # Setup Kafka producers
        self._initialize_producers()

    def _initialize_serializer(self):
        """Load Avro schema and initialize serializer."""
        # Read schema definition from file
        schema_content = self._load_schema_file('order.avsc')

        # Create Schema Registry client
        registry_config = {'url': self.registry_address}
        self.schema_client = SchemaRegistryClient(registry_config)

        # Create Avro serializer
        self.serializer = AvroSerializer(
            self.schema_client,
            schema_content,
            lambda data, ctx: data
        )

    def _load_schema_file(self, filename: str) -> str:
        """Read Avro schema from file."""
        with open(filename, 'r') as schema_file:
            return schema_file.read()

    def _initialize_producers(self):
        """Initialize Kafka producers for main topic and DLQ."""
        # Main producer configuration
        main_config = {
            'bootstrap.servers': self.broker_address,
            'acks': config.ProducerSettings.ACKNOWLEDGMENT_MODE,
            'retries': config.ProducerSettings.RETRY_ATTEMPTS,
        }
        self.main_producer = Producer(main_config)

        # DLQ producer (simpler configuration)
        dlq_config = {'bootstrap.servers': self.broker_address}
        self.failure_producer = Producer(dlq_config)

    def _on_delivery(self, error, message):
        """
        Handle delivery confirmation callback.

        Parameters:
            error: Error object if delivery failed
            message: Message metadata
        """
        if error:
            print(f'Delivery failure: {error}')
        else:
            topic = message.topic()
            partition = message.partition()
            offset = message.offset()
            print(
                f'Delivered to {topic} [partition {partition}] @ offset {offset}')

    def _publish_to_dlq(self, order_data: Dict[str, Any], failure_reason: str):
        """
        Route failed message to Dead Letter Queue.

        Parameters:
            order_data: Original order that failed to publish
            failure_reason: Description of the error
        """
        # Construct DLQ payload
        dlq_payload = {
            'original_message': order_data,
            'error': str(failure_reason),
            'timestamp': time.time()
        }

        try:
            # Encode and send to DLQ
            encoded_payload = json.dumps(dlq_payload).encode('utf-8')
            self.failure_producer.produce(
                topic=config.TopicSettings.FAILURE_TOPIC,
                value=encoded_payload,
                callback=lambda e, m: print(
                    f'DLQ Status: {"Error: " + str(e) if e else "Success"}')
            )
            self.failure_producer.flush()
            print(
                f'Routed to DLQ: Order {order_data.get("orderId", "unknown")}')
        except Exception as dlq_error:
            print(f'DLQ routing failed: {dlq_error}')

    def publish_with_retry(self, order_data: Dict[str, Any], max_attempts: int = None) -> bool:
        """
        Publish order message with exponential backoff retry.

        Parameters:
            order_data: Order dictionary containing orderId, product, and price
            max_attempts: Maximum retry attempts (defaults to config value)

        Returns:
            True if published successfully, False otherwise
        """
        if max_attempts is None:
            max_attempts = config.RetrySettings.ATTEMPTS_LIMIT

        attempt_number = 0

        while attempt_number <= max_attempts:
            try:
                # Serialize using Avro
                serialization_ctx = SerializationContext(
                    config.TopicSettings.PRIMARY_TOPIC,
                    MessageField.VALUE
                )
                serialized_data = self.serializer(
                    order_data, serialization_ctx)

                # Publish to Kafka
                order_key = order_data['orderId'].encode('utf-8')
                self.main_producer.produce(
                    topic=config.TopicSettings.PRIMARY_TOPIC,
                    value=serialized_data,
                    key=order_key,
                    callback=self._on_delivery
                )

                # Wait for acknowledgment
                self.main_producer.flush()
                return True

            except Exception as publish_error:
                attempt_number += 1
                print(
                    f'Publish attempt {attempt_number}/{max_attempts + 1} failed: {publish_error}')

                if attempt_number <= max_attempts:
                    # Calculate exponential backoff
                    wait_time = (
                        config.RetrySettings.INITIAL_BACKOFF_MS / 1000) * (2 ** (attempt_number - 1))
                    print(f'Waiting {wait_time}s before retry...')
                    time.sleep(wait_time)
                else:
                    # All attempts exhausted
                    print('Maximum retries reached. Routing to DLQ.')
                    self._publish_to_dlq(order_data, publish_error)
                    return False

        return False

    def shutdown(self):
        """Flush pending messages and close producers."""
        self.main_producer.flush()
        self.failure_producer.flush()


def main():
    """Demonstration of the AvroOrderPublisher."""
    publisher = AvroOrderPublisher()

    # Example order data
    sample_orders = [
        {'orderId': '1001', 'product': 'Gaming Chair', 'price': 349.99},
        {'orderId': '1002', 'product': 'USB Hub', 'price': 42.75},
        {'orderId': '1003', 'product': 'Webcam HD', 'price': 89.50},
        {'orderId': '1004', 'product': 'Desk Pad', 'price': 28.99},
        {'orderId': '1005', 'product': 'Microphone', 'price': 125.00},
    ]

    print('--- Starting Order Publication ---')
    for order in sample_orders:
        result = publisher.publish_with_retry(order)
        status = 'SUCCESS' if result else 'FAILED'
        print(f'Order {order["orderId"]}: {status}')

    publisher.shutdown()
    print('--- Publisher Closed ---')


if __name__ == '__main__':
    main()
