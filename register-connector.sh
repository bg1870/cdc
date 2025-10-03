#!/bin/bash

# Wait for Kafka Connect to be ready
echo "Waiting for Kafka Connect to be ready..."
until curl -s http://localhost:8083/ > /dev/null; do
  echo "Kafka Connect is unavailable - sleeping"
  sleep 5
done

echo "Kafka Connect is ready!"

# Register the Debezium PostgreSQL connector
echo "Registering Debezium PostgreSQL connector..."
curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" \
  http://localhost:8083/connectors/ \
  -d @debezium-connector.json

echo ""
echo "Connector registration complete!"

# Check connector status
echo ""
echo "Checking connector status..."
sleep 2
curl -s http://localhost:8083/connectors/postgres-cdc-connector/status | jq .
