#!/usr/bin/env bash
# Muestra los ultimos mensajes del topico con particion y offset (evidencia de Kafka).
# Uso: ./proyecto_vuelos/scripts/ver_mensajes.sh [cantidad]   (defecto 5)
source "$(dirname "$0")/config.sh"
N="${1:-5}"
CC="kafka-console-consumer"
$DOCKER exec "$KAFKA_CONTAINER" bash -lc 'command -v kafka-console-consumer' >/dev/null 2>&1 \
  || CC="kafka-console-consumer.sh"

$DOCKER exec "$KAFKA_CONTAINER" bash -lc \
  "$CC --bootstrap-server localhost:9092 --topic $KAFKA_TOPIC --from-beginning \
   --max-messages $N --property print.key=true --property print.partition=true \
   --property print.offset=true"
