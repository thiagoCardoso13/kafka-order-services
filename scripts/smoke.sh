#!/usr/bin/env bash
# On a running Compose stack: places an order that is accepted and one that is declined, waits for the
# payment service to settle them, then shows the notifications and the events that went through Kafka.
# Finally stops Kafka, places another order and checks that it is settled once Kafka is back.
set -euo pipefail

place() { # unit price -> order id
  curl -fsS -X POST http://localhost:8081/orders -H 'Content-Type: application/json' \
    -d "{\"customerEmail\":\"ana@example.com\",\"items\":[{\"product\":\"Keyboard\",\"quantity\":2,\"unitPrice\":$1}]}" \
    | sed -E 's/.*"id":"([^"]+)".*/\1/'
}

await_status() { # order id, expected status
  local order=""
  for _ in $(seq 1 90); do
    order=$(curl -fsS "http://localhost:8081/orders/$1")
    if [[ $order == *"\"status\":\"$2\""* ]]; then
      echo "Order $1 is $2"
      return
    fi
    sleep 1
  done
  echo "Order $1 did not become $2: $order"
  exit 1
}

show_notification() { # order id, expected subject
  local found=""
  for _ in $(seq 1 30); do
    found=$(curl -fsS "http://localhost:8083/notifications?orderId=$1")
    if [[ $found == *"$2"* ]]; then
      echo "Notification: $found"
      return
    fi
    sleep 1
  done
  echo "No notification \"$2\" for order $1: $found"
  exit 1
}

show_events() { # topic, order id
  # The consumer exits with an error when the timeout ends it, so its status is ignored and the output checked.
  local events
  events=$(docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 --topic "$1" --from-beginning --timeout-ms 10000 2>/dev/null || true)
  echo "$events" | grep "$2" | sed "s/^/$1: /" || { echo "No event in $1 for order $2"; exit 1; }
}

accepted=$(place 24.95)
declined=$(place 600)
await_status "$accepted" CONFIRMED
await_status "$declined" CANCELLED
show_notification "$accepted" "Your order is confirmed"
show_notification "$declined" "Your order was cancelled"
show_events orders.placed "$accepted"
show_events payments.results "$accepted"
show_events payments.results "$declined"

echo "--- Kafka down"
docker compose stop kafka >/dev/null 2>&1
outage=$(place 5)
echo "Order $outage was accepted while Kafka was stopped"
sleep 15
docker compose start kafka >/dev/null 2>&1
echo "Kafka is starting again"
await_status "$outage" CONFIRMED
show_notification "$outage" "Your order is confirmed"
