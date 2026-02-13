#!/bin/bash

# Kafka Component Setup Script
# This script sets up the Kafka component of the e-commerce pipeline

echo "======================================================================"
echo "E-Commerce Pipeline - Kafka Setup"
echo "======================================================================"
echo ""

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "❌ Docker is not running!"
    echo "Please start Docker and try again."
    exit 1
fi

echo "✓ Docker is running"
echo ""

# Step 1: Start Kafka and Zookeeper
echo "Step 1: Starting Kafka and Zookeeper with Docker Compose"
echo "----------------------------------------------------------------------"
docker-compose up -d

# Wait for Kafka to be ready
echo ""
echo "Waiting for Kafka to be ready..."
sleep 10

# Check if containers are running
if [ "$(docker ps -q -f name=kafka)" ] && [ "$(docker ps -q -f name=zookeeper)" ]; then
    echo "✓ Kafka and Zookeeper are running"
else
    echo "❌ Failed to start Kafka/Zookeeper"
    echo "Check logs with: docker-compose logs"
    exit 1
fi

echo ""

# Step 2: Install Python dependencies
echo "Step 2: Installing Python dependencies"
echo "----------------------------------------------------------------------"
pip install kafka-python --break-system-packages

echo ""

# Step 3: Create topics
echo "Step 3: Creating Kafka topics"
echo "----------------------------------------------------------------------"
cd kafka
python topic_manager.py create

echo ""

# Step 4: Verify setup
echo "Step 4: Verifying setup"
echo "----------------------------------------------------------------------"
python topic_manager.py list

echo ""
echo "======================================================================"
echo "✓ Kafka Setup Complete!"
echo "======================================================================"
echo ""
echo "Next steps:"
echo "  1. Start producer:  cd kafka && python producer.py"
echo "  2. Start consumer:  cd kafka && python consumer.py"
echo ""
echo "Kafka UI available at: http://localhost:8080"
echo ""
echo "To stop Kafka:"
echo "  docker-compose down"
echo ""
