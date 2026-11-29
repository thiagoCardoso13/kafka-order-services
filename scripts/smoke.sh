#!/usr/bin/env bash
# Places an order on a running Compose stack and checks that its event reaches Kafka.
set -euo pipefail

response=$(curl -fsS -X POST http://localhost:8081/orders -H 'Content-Type: application/json' \
  -d '{"customerEmail":"ana@example.com","items":[{"product":"Keyboard","quantity":2,"unitPrice":24.95}]}')
echo "Created: $response"
id=$(echo "$response" | sed -E 's/.*"id":"([^"]+)".*/\1/')

# The consumer exits with an error when the timeout ends it, so its status is ignored and the output checked.
events=$(docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders.placed --from-beginning --timeout-ms 10000 2>/dev/null || true)
event=$(echo "$events" | grep "$id") || { echo "No OrderPlaced event for order $id"; exit 1; }
echo "Event:   $event"
