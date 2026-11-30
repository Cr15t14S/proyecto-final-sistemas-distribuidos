#!/bin/sh
set -e

USER="${RABBITMQ_DEFAULT_USER:?Falta RABBITMQ_DEFAULT_USER}"
PASS="${RABBITMQ_DEFAULT_PASS:?Falta RABBITMQ_DEFAULT_PASS}"

(
  echo ">>> Esperando a que RabbitMQ Management API esté disponible..."
  until curl -sf -u "$USER:$PASS" http://localhost:15672/api/overview > /dev/null; do
    sleep 2
  done

  for QUEUE in metrics allocations failover; do
    curl -sf -u "$USER:$PASS" -X PUT \
      -H "content-type:application/json" \
      -d '{"auto_delete":false,"durable":true,"arguments":{}}' \
      "http://localhost:15672/api/queues/%2F/$QUEUE" > /dev/null
    echo ">>> Cola durable '$QUEUE' declarada correctamente."
  done
) &

exec docker-entrypoint.sh rabbitmq-server