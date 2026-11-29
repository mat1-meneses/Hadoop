#!/usr/bin/env bash
# Crea el topico vuelos_scl (3 particiones, replicacion 1) y muestra su descripcion.
source "$(dirname "$0")/config.sh"
KT=$(comando_kafka_topics)

$DOCKER exec "$KAFKA_CONTAINER" bash -lc \
  "$KT --bootstrap-server localhost:9092 --create --if-not-exists \
   --topic $KAFKA_TOPIC --partitions $KAFKA_PARTICIONES --replication-factor 1"
$DOCKER exec "$KAFKA_CONTAINER" bash -lc \
  "$KT --bootstrap-server localhost:9092 --describe --topic $KAFKA_TOPIC"
