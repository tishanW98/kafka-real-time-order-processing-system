#!/bin/bash

# Script to create Kafka topics for the order processing system

echo "-------------------------"
echo "Creating Kafka Topics"
echo "-------------------------"
echo ""

# Wait for Kafka to be ready
echo "Waiting for Kafka to be ready..."
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 > /dev/null 2>&1
while [ $? -ne 0 ]; do
    echo "Kafka not ready yet, waiting 5 seconds..."
    sleep 5
    docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 > /dev/null 2>&1
done

echo "Kafka is ready!"
echo ""

# Create orders topic
echo "Creating 'orders' topic..."
docker exec kafka kafka-topics --create \
  --if-not-exists \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1 \
  --topic orders

# Create DLQ topic
echo "Creating 'orders-dlq' topic..."
docker exec kafka kafka-topics --create \
  --if-not-exists \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1 \
  --topic orders-dlq

echo ""
echo "Topics created successfully!"
echo ""

# List all topics
echo "Available topics:"
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

echo ""
echo "-------------------------"
echo "Topic creation complete!"
echo "-------------------------"