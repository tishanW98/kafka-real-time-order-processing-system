# Kafka Order Processing System

A real-time order processing system built with **Apache Kafka** and **Avro serialization**. This project demonstrates distributed message streaming with advanced features including retry logic, dead letter queues, and real-time price aggregation.

[![Python](https://img.shields.io/badge/Python-3.8+-blue.svg)](https://www.python.org/)
[![Kafka](https://img.shields.io/badge/Kafka-7.5.0-orange.svg)](https://kafka.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-Required-blue.svg)](https://www.docker.com/)

---

## Features

- **Avro Serialization** - Efficient binary serialization for order messages
- **Real-time Aggregation** - Running average calculation of order prices
- **Retry Logic** - Exponential backoff for temporary failures
- **Dead Letter Queue** - Automatic handling of permanently failed messages
- **Schema Registry** - Centralized schema management
- **Docker Compose** - Easy infrastructure setup

---

## Architecture

```
┌─────────────┐         ┌──────────────┐         ┌─────────────┐
│  Producer   │────────▶│    Kafka     │────────▶│  Consumer   │
│             │  Avro   │   orders     │  Avro   │             │
└─────────────┘         └──────────────┘         └─────────────┘
      │                        │                        │
      │                        │                        │
      │                        ▼                        ▼
      │              ┌──────────────────┐    ┌─────────────────┐
      └─────────────▶│  Schema Registry │    │ Running Average │
         Failed      └──────────────────┘    │   Aggregation   │
         Messages              │              └─────────────────┘
                               │
                               ▼
                      ┌──────────────┐
                      │ orders-dlq   │
                      │    (DLQ)     │
                      └──────────────┘
```

---

## Technology Stack

| Component                | Technology                |
| ------------------------ | ------------------------- |
| **Message Broker**       | Apache Kafka 7.5.0        |
| **Serialization**        | Apache Avro               |
| **Schema Registry**      | Confluent Schema Registry |
| **Programming Language** | Python 3.8+               |
| **Containerization**     | Docker & Docker Compose   |
| **Client Library**       | confluent-kafka-python    |

---

## Prerequisites

- **Docker** & **Docker Compose** installed
- **Python 3.8+** installed
- **pip** package manager

---

## Quick Start

### Clone the Repository

```bash
git clone https://github.com/tishanW98/kafka-real-time-order-processing-system
cd kafka-real-time-order-processing-system
```

### Start Kafka Infrastructure

```bash
docker-compose up -d
```

Wait for all services to initialize.

### Create Kafka Topics

```bash
# On Linux/Mac
bash create-topics.sh

# On Windows (PowerShell)
docker exec -it kafka kafka-topics --create --topic orders --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec -it kafka kafka-topics --create --topic orders-dlq --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### Install Python Dependencies

```bash
pip install -r requirements.txt
```

### Run Consumer (Terminal 1)

```bash
python consumer.py
```

### Run Producer (Terminal 2)

```bash
python producer.py
```

---

## Sample Output

### Producer Output:

```
--- Starting Order Publication ---
Delivered to orders [partition 0] @ offset 0
Order 1001: SUCCESS
Delivered to orders [partition 0] @ offset 1
Order 1002: SUCCESS
...
--- Publisher Closed ---
```

### Consumer Output:

```
----------------------------------------
Order ID: 1001
Product: Gaming Chair
Price: $349.99
----------------------------------------
Price: $349.99 | Average: $349.99 | Total: 1

----------------------------------------
Order ID: 1002
Product: USB Hub
Price: $42.75
----------------------------------------
Price: $42.75 | Average: $196.37 | Total: 2
```

---

---

## Project Structure

```
.
├── config.py              # Configuration settings (class-based)
├── producer.py            # Kafka producer with Avro serialization
├── consumer.py            # Kafka consumer with aggregation logic
├── order.avsc             # Avro schema definition
├── docker-compose.yml     # Kafka infrastructure setup
├── requirements.txt       # Python dependencies
├── create-topics.sh       # Topic creation script
└── README.md             # This file
```

---

## Configuration

Edit `config.py` to customize settings:

```python
class KafkaSettings:
    BROKER_ENDPOINTS = 'localhost:9092'
    REGISTRY_ENDPOINT = 'http://localhost:8081'

class TopicSettings:
    PRIMARY_TOPIC = 'orders'
    FAILURE_TOPIC = 'orders-dlq'

class RetrySettings:
    ATTEMPTS_LIMIT = 3
    INITIAL_BACKOFF_MS = 1000
```

---

## Order Schema

```json
{
  "type": "record",
  "name": "Order",
  "namespace": "org.ecommerce.transactions",
  "fields": [
    { "name": "orderId", "type": "string" },
    { "name": "product", "type": "string" },
    { "name": "price", "type": "float" }
  ]
}
```

---

## Retry Logic & DLQ

### Retry Mechanism

- **Automatic retries** with exponential backoff (1s, 2s, 4s)
- **Maximum 3 attempts** before routing to DLQ
- Configurable via `RetrySettings.ATTEMPTS_LIMIT`

### Dead Letter Queue

- Failed messages automatically routed to `orders-dlq`
- Preserves original message, error details, and metadata
- Allows for manual inspection and reprocessing

---

## Testing

Verify Kafka topics:

```bash
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```

Monitor consumer group:

```bash
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group order-consumer-group
```

View DLQ messages:

```bash
docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic orders-dlq --from-beginning
```

---

## Stopping the System

```bash
# Stop consumer with Ctrl+C

# Stop Kafka infrastructure
docker-compose down

# Remove volumes (optional - clears all data)
docker-compose down -v
```

---

## Key Concepts

### **Avro Serialization**

Binary serialization format that provides:

- Compact data representation
- Schema evolution support
- Language-independent data exchange

### **Running Average Calculation**

Real-time aggregation of order prices:

```python
running_avg = total_price / message_count
```

### **Exponential Backoff**

Progressive delay between retry attempts:

```python
wait_time = INITIAL_BACKOFF_MS * (2 ^ attempt_number)
```

---

## Resources

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Confluent Python Client](https://docs.confluent.io/kafka-clients/python/current/overview.html)
- [Apache Avro](https://avro.apache.org/docs/current/)
- [Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html)

---

**⭐ If you found this project helpful, please give it a star!**
