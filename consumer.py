"""
Order Message Consumer for Kafka
Implements Avro deserialization with real-time price aggregation and error handling.
"""

import json
import time
from typing import Any, Optional
from collections import deque
from confluent_kafka import Consumer, Producer, KafkaError
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
import config


class AvroOrderSubscriber:
    """
    Subscribes to order messages from Kafka with Avro deserialization.
    Calculates running average of prices and handles failures with DLQ.
    """

    def __init__(self, broker_url: Optional[str] = None, registry_url: Optional[str] = None):
        """
        Initialize the order subscriber with Kafka and Schema Registry connections.

        Parameters:
            broker_url: Kafka broker address (defaults to config value)
            registry_url: Schema Registry URL (defaults to config value)
        """
        self.broker_address = broker_url or config.KafkaSettings.BROKER_ENDPOINTS
        self.registry_address = registry_url or config.KafkaSettings.REGISTRY_ENDPOINT

        # Initialize components
        self._initialize_deserializer()
        self._initialize_consumer()
        self._initialize_dlq_producer()
        self._initialize_aggregation_state()

    def _initialize_deserializer(self):
        """Setup Avro deserialization components."""
        # Load schema from file
        schema_content = self._read_schema_file('order.avsc')

        # Create Schema Registry client
        registry_config = {'url': self.registry_address}
        self.schema_client = SchemaRegistryClient(registry_config)

        # Create Avro deserializer
        self.deserializer = AvroDeserializer(
            self.schema_client,
            schema_content,
            lambda data, ctx: data
        )

    def _read_schema_file(self, filename: str) -> str:
        """Load Avro schema definition from file."""
        with open(filename, 'r') as schema_file:
            return schema_file.read()

    def _initialize_consumer(self):
        """Setup Kafka consumer for order topic."""
        consumer_config = {
            'bootstrap.servers': self.broker_address,
            'group.id': config.ConsumerSettings.GROUP_IDENTIFIER,
            'auto.offset.reset': config.ConsumerSettings.OFFSET_START_POSITION,
            'enable.auto.commit': False,  # Manual offset management
        }
        self.kafka_consumer = Consumer(consumer_config)
        self.kafka_consumer.subscribe([config.TopicSettings.PRIMARY_TOPIC])

    def _initialize_dlq_producer(self):
        """Setup producer for dead letter queue."""
        dlq_config = {'bootstrap.servers': self.broker_address}
        self.failure_producer = Producer(dlq_config)

    def _initialize_aggregation_state(self):
        """Initialize state for running average calculation."""
        self.price_history = deque()
        self.total_price = 0.0
        self.message_count = 0

    def _route_to_dlq(self, kafka_message: Any, failure_reason: str):
        """
        Send failed message to Dead Letter Queue.

        Parameters:
            kafka_message: Original Kafka message that failed processing
            failure_reason: Description of the error
        """
        # Build DLQ payload with metadata
        dlq_payload = {
            'original_message': str(kafka_message.value()),
            'topic': kafka_message.topic(),
            'partition': kafka_message.partition(),
            'offset': kafka_message.offset(),
            'error': str(failure_reason),
            'timestamp': time.time()
        }

        try:
            # Encode and publish to DLQ
            encoded_payload = json.dumps(dlq_payload).encode('utf-8')
            self.failure_producer.produce(
                topic=config.TopicSettings.FAILURE_TOPIC,
                value=encoded_payload,
                callback=lambda e, m: print(
                    f'DLQ: {str(e) if e else "Routed successfully"}')
            )
            self.failure_producer.flush()
            print(f'Message routed to DLQ: {failure_reason}')
        except Exception as dlq_error:
            print(f'DLQ routing error: {dlq_error}')

    def _calculate_running_average(self, new_price: float) -> float:
        """
        Update and return the running average of prices.

        Parameters:
            new_price: Latest price value to include

        Returns:
            Current running average
        """
        self.price_history.append(new_price)
        self.total_price += new_price
        self.message_count += 1

        current_average = self.total_price / self.message_count
        print(
            f'Price: ${new_price:.2f} | Average: ${current_average:.2f} | Total: {self.message_count}')

        return current_average

    def _handle_message(self, kafka_message, max_attempts: int = None) -> bool:
        """
        Process a single Kafka message with retry logic.

        Parameters:
            kafka_message: Message from Kafka
            max_attempts: Maximum retry attempts (defaults to config value)

        Returns:
            True if processed successfully, False otherwise
        """
        if max_attempts is None:
            max_attempts = config.RetrySettings.ATTEMPTS_LIMIT

        attempt = 0

        while attempt <= max_attempts:
            try:
                # Deserialize message using Avro
                deserialization_ctx = SerializationContext(
                    config.TopicSettings.PRIMARY_TOPIC,
                    MessageField.VALUE
                )
                order_data = self.deserializer(
                    kafka_message.value(), deserialization_ctx)

                if order_data is None:
                    raise ValueError('Deserialization returned None')

                # Display order details
                print(f'\n{"=" * 40}')
                print(f'Order ID: {order_data["orderId"]}')
                print(f'Product: {order_data["product"]}')
                print(f'Price: ${order_data["price"]:.2f}')
                print(f'{"=" * 40}')

                # Update running statistics
                self._calculate_running_average(order_data['price'])

                return True

            except Exception as processing_error:
                attempt += 1
                print(
                    f'Processing attempt {attempt}/{max_attempts + 1} failed: {processing_error}')

                if attempt <= max_attempts:
                    # Exponential backoff before retry
                    wait_duration = (
                        config.RetrySettings.INITIAL_BACKOFF_MS / 1000) * (2 ** (attempt - 1))
                    print(f'Retrying in {wait_duration}s...')
                    time.sleep(wait_duration)
                else:
                    # All retries exhausted
                    print('Maximum retries exhausted. Routing to DLQ.')
                    self._route_to_dlq(kafka_message, processing_error)
                    return False

        return False

    def start_consuming(self, poll_timeout: float = 1.0):
        """
        Begin consuming and processing order messages.

        Parameters:
            poll_timeout: Message polling timeout in seconds
        """
        print(
            f'Consumer started for topic: {config.TopicSettings.PRIMARY_TOPIC}')
        print(f'Consumer group: {config.ConsumerSettings.GROUP_IDENTIFIER}')
        print(f'{"=" * 50}\n')

        try:
            while True:
                # Poll for new messages
                message = self.kafka_consumer.poll(timeout=poll_timeout)

                if message is None:
                    # No messages available
                    continue

                if message.error():
                    # Handle errors
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        print(
                            f'End of partition {message.partition()} reached')
                    else:
                        print(f'Kafka error: {message.error()}')
                    continue

                # Process the message
                processing_success = self._handle_message(message)

                # Commit offset regardless of processing result
                # (failed messages are already in DLQ)
                self.kafka_consumer.commit(message)

        except KeyboardInterrupt:
            print('\n>>> Consumer stopped by user <<<')
        except Exception as consumer_error:
            print(f'Consumer error: {consumer_error}')
        finally:
            self.shutdown()

    def shutdown(self):
        """Cleanup resources and close connections."""
        print('\n>>> Shutting down consumer <<<')
        self.kafka_consumer.close()
        self.failure_producer.flush()
        print('>>> Consumer closed <<<')


def main():
    """Demonstration of the AvroOrderSubscriber."""
    subscriber = AvroOrderSubscriber()

    # Begin consuming messages
    print('>>> Starting order consumption <<<')
    print('>>> Press Ctrl+C to stop <<<\n')
    subscriber.start_consuming()


if __name__ == '__main__':
    main()
