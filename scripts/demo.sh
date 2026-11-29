#!/usr/bin/env bash
# Short tour of a running Compose stack, used for the GIF in the README.
set -euo pipefail

order() { # unit price -> order id
  curl -fsS -X POST http://localhost:8081/orders -H 'Content-Type: application/json' \
    -d "{\"customerEmail\":\"ana@example.com\",\"items\":[{\"product\":\"Keyboard\",\"quantity\":1,\"unitPrice\":$1}]}" \
    | sed -E 's/.*"id":"([^"]+)".*/\1/'
}
field() { sed -E "s/.*\"$1\":\"([^\"]*)\".*/\1/"; }
status() { curl -fsS "http://localhost:8081/orders/$1" | field status; }
message() { curl -fsS "http://localhost:8083/notifications?orderId=$1" | field subject; }
settle() { # order id: wait for the outcome and the notification
  until [[ $(status "$1") != PENDING && $(message "$1") != "[]" ]]; do sleep 1; done
  echo "  order $(status "$1")  ->  notification: \"$(message "$1")\""
}

echo "# 1. An order of 49.90 EUR"
id=$(order 49.90)
echo "  order ${id:0:8} is $(status "$id")"
settle "$id"

echo "# 2. An order over the 1000 EUR limit"
settle "$(order 1200.00)"

echo "# 3. Kafka goes down"
docker compose stop kafka >/dev/null 2>&1
echo "  docker compose stop kafka"
id=$(order 10.00)
echo "  order ${id:0:8} accepted anyway: $(status "$id") (its event waits in the outbox)"
sleep 8

echo "# 4. Kafka comes back"
docker compose start kafka >/dev/null 2>&1
echo "  docker compose start kafka"
settle "$id"
