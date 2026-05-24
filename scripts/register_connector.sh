#!/bin/bash
# Register the Debezium Postgres connector with Kafka Connect.
# Wait for Kafka Connect to be ready first.

CONNECT_URL="${KAFKA_CONNECT_URL:-http://localhost:8083}"

echo "Waiting for Kafka Connect to be ready..."
until curl -sf "${CONNECT_URL}/connectors" > /dev/null; do
    sleep 3
done
echo "Kafka Connect is up."

echo "Registering Postgres CDC connector..."
curl -sf -X POST "${CONNECT_URL}/connectors" \
    -H "Content-Type: application/json" \
    -d @debezium/postgres-connector.json

echo ""
echo "Connector registered. Status:"
curl -sf "${CONNECT_URL}/connectors/postgres-cdc-connector/status" | python3 -m json.tool
