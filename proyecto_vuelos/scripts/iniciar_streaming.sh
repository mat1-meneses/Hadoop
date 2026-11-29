#!/usr/bin/env bash
# Inicia el consumo Kafka -> Spark Structured Streaming -> JSON (queda en primer plano).
# Detener con Ctrl+C. Los JSON quedan en proyecto_vuelos/datos/vuelos/eventos/.
source "$(dirname "$0")/config.sh"
resolver_rutas_spark

echo "Iniciando streaming: topico=$KAFKA_TOPIC datos=$DATOS_BASE"
$DOCKER exec -it \
  -e KAFKA_TOPIC="$KAFKA_TOPIC" -e DATOS_BASE="$DATOS_BASE" \
  "$SPARK_CONTAINER" bash -lc \
  "$SPARK_SUBMIT --master '$SPARK_MASTER_URL' $IVY_OPT \
     --packages $KAFKA_PKG \
     $APP_DIR/vuelos_streaming.py"
