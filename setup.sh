#!/bin/bash

# Setup script for Kafka Order Processing System

echo "=================================="
echo "Kafka Order Processing System Setup"
echo "=================================="
echo ""

# Check if Docker is installed
if ! command -v docker &> /dev/null; then
    echo "Error: Docker is not installed. Please install Docker first."
    exit 1
fi

# Check if Docker Compose is installed
if ! command -v docker-compose &> /dev/null; then
    echo "Error: Docker Compose is not installed. Please install Docker Compose first."
    exit 1
fi

# Start Kafka and Schema Registry
echo "Starting Kafka and Schema Registry with Docker Compose..."
docker-compose up -d

# Wait for services to be ready
echo ""
echo "Waiting for services to start (this may take 30-60 seconds)..."
sleep 30

# Check if services are running
echo ""
echo "Checking service status..."
docker-compose ps

# Create Kafka topics
echo ""
./create-topics.sh

# Install Python dependencies
echo ""
echo "Installing Python dependencies..."
pip install -r requirements.txt

echo ""
echo "=================================="
echo "Setup Complete!"
echo "=================================="
echo ""
echo "Next steps:"
echo "  1. Run the example: python example.py"
echo "  2. Or run producer and consumer separately:"
echo "     - Terminal 1: python producer.py"
echo "     - Terminal 2: python consumer.py"
echo ""
echo "To stop Kafka services: docker-compose down"
echo "=================================="
