#!/bin/bash
# start_backend.sh
# This script downloads Apache Kafka, starts it, and runs the PySpark backend.

if [ ! -d "kafka_2.13-3.7.0" ]; then
    echo "Downloading Apache Kafka..."
    wget -q https://archive.apache.org/dist/kafka/3.7.0/kafka_2.13-3.7.0.tgz
    tar -xzf kafka_2.13-3.7.0.tgz
    rm kafka_2.13-3.7.0.tgz
fi

KAFKA_DIR="kafka_2.13-3.7.0"

echo "Formatting KRaft Storage..."
UUID=$($KAFKA_DIR/bin/kafka-storage.sh random-uuid)
$KAFKA_DIR/bin/kafka-storage.sh format -t $UUID -c $KAFKA_DIR/config/kraft/server.properties

echo "Starting Kafka..."
$KAFKA_DIR/bin/kafka-server-start.sh -daemon $KAFKA_DIR/config/kraft/server.properties

sleep 5

$KAFKA_DIR/bin/kafka-topics.sh --create --topic vitals_topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 || true

python3 backend/generator.py &

python3 backend/streaming_app.py
