"""
Application configuration module for Kafka-based order processing system.
Contains all necessary settings and parameters.
"""


class KafkaSettings:
    """Kafka broker and connection settings."""
    BROKER_ENDPOINTS = 'localhost:9092'
    REGISTRY_ENDPOINT = 'http://localhost:8081'


class TopicSettings:
    """Topic naming configuration."""
    PRIMARY_TOPIC = 'orders'
    FAILURE_TOPIC = 'orders-dlq'


class ConsumerSettings:
    """Consumer-specific configuration."""
    GROUP_IDENTIFIER = 'order-consumer-group'
    OFFSET_START_POSITION = 'earliest'


class RetrySettings:
    """Retry and backoff configuration."""
    ATTEMPTS_LIMIT = 3
    INITIAL_BACKOFF_MS = 1000


class ProducerSettings:
    """Producer-specific configuration."""
    ACKNOWLEDGMENT_MODE = 'all'
    RETRY_ATTEMPTS = 3
