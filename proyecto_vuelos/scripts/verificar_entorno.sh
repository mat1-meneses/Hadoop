#!/usr/bin/env bash
# Verifica contenedores, Kafka, Spark, red interna y acceso a la API desde EC2.
source "$(dirname "$0")/config.sh"

echo "== 1. Contenedores en ejecucion =="
$DOCKER ps --format 'table {{.Names}}\t{{.Status}}'

echo; echo "== 2. Topicos Kafka =="
KT=$(comando_kafka_topics)
$DOCKER exec "$KAFKA_CONTAINER" bash -lc "$KT --bootstrap-server localhost:9092 --list"

echo; echo "== 3. Version de Spark =="
$DOCKER exec "$SPARK_CONTAINER" bash -lc "$SPARK_SUBMIT --version 2>&1 | grep -i -m1 version"

echo; echo "== 4. Spark resuelve el nombre 'kafka' =="
$DOCKER exec "$SPARK_CONTAINER" bash -lc 'getent hosts kafka || echo "NO RESUELVE kafka"'

echo; echo "== 5. Volumenes del proyecto en spark-master =="
$DOCKER exec "$SPARK_CONTAINER" bash -lc 'ls -d /app /datos 2>/dev/null || echo "Sin volumenes (se usara la opcion B)"'

echo; echo "== 6. API airplanes.live desde esta instancia =="
curl -s -m 20 -A "UDLA-BigData-ExamenFinal/1.0" \
  "https://api.airplanes.live/v2/point/-33.393/-70.786/150" \
  | python3 -c 'import sys,json; d=json.load(sys.stdin); print("Aeronaves en 150 NM de SCL:", len(d.get("ac") or []))' \
  || echo "La API no respondio. Probar: API_BASE=https://api.adsb.lol/v2"
