#!/bin/bash

# Navigate to docker directory and start Kafka
echo "Starting Kafka cluster in KRaft mode..."
cd docker
docker-compose up -d

echo "Waiting for Kafka to be ready (10 seconds)..."
sleep 10

# Create topics
echo "Creating Kafka topics..."
TOPICS=("drone-location" "drone-status" "task-requests" "collision-alerts" "optimized-paths" "drone-commands")

for TOPIC in "${TOPICS[@]}"
do
  docker exec drone-kafka /opt/bitnami/kafka/bin/kafka-topics.sh --create --topic "$TOPIC" --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 --if-not-exists
done

echo "Kafka setup complete! Topics created:"
docker exec drone-kafka /opt/bitnami/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
