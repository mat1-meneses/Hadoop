#!/usr/bin/env bash
# Configuracion comun de los scripts. Se puede sobrescribir con variables de entorno.
#   Ej.: DOCKER="sudo docker" ./proyecto_vuelos/scripts/iniciar_streaming.sh

DOCKER="${DOCKER:-docker}"
KAFKA_CONTAINER="${KAFKA_CONTAINER:-kafka}"
SPARK_CONTAINER="${SPARK_CONTAINER:-spark-master}"
KAFKA_TOPIC="${KAFKA_TOPIC:-vuelos_scl}"
KAFKA_PARTICIONES="${KAFKA_PARTICIONES:-3}"
SPARK_SUBMIT="${SPARK_SUBMIT:-/spark/bin/spark-submit}"
SPARK_MASTER_URL="${SPARK_MASTER_URL:-local[2]}"
KAFKA_PKG="${KAFKA_PKG:-org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0}"

SCRIPTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROYECTO_DIR="$(dirname "$SCRIPTS_DIR")"
DATOS_HOST="$PROYECTO_DIR/datos"

# Rutas dentro del contenedor Spark.
# Opcion A (recomendada): volumenes montados en docker-compose (/app y /datos).
# Opcion B (respaldo): sin volumenes -> se copian los scripts a /tmp/app y los
# datos quedan en /tmp/datos (hay que extraerlos con exportar_resultados.sh).
resolver_rutas_spark() {
  if $DOCKER exec "$SPARK_CONTAINER" test -f /app/vuelos_streaming.py 2>/dev/null; then
    APP_DIR="/app"
  else
    APP_DIR="/tmp/app"
    $DOCKER exec "$SPARK_CONTAINER" mkdir -p "$APP_DIR"
    $DOCKER cp "$PROYECTO_DIR/spark/vuelos_streaming.py" "$SPARK_CONTAINER:$APP_DIR/"
    $DOCKER cp "$PROYECTO_DIR/spark/vuelos_indicadores.py" "$SPARK_CONTAINER:$APP_DIR/"
    echo "[aviso] /app no esta montado: scripts copiados a $SPARK_CONTAINER:$APP_DIR"
  fi
  if $DOCKER exec "$SPARK_CONTAINER" test -d /datos 2>/dev/null; then
    DATOS_BASE="/datos/vuelos"
    IVY_OPT="--conf spark.jars.ivy=/datos/.ivy2"
  else
    DATOS_BASE="/tmp/datos/vuelos"
    IVY_OPT=""
    echo "[aviso] /datos no esta montado: resultados en $SPARK_CONTAINER:$DATOS_BASE (usar exportar_resultados.sh)"
  fi
  $DOCKER exec "$SPARK_CONTAINER" mkdir -p "$DATOS_BASE"
}

# kafka-topics puede llamarse kafka-topics o kafka-topics.sh segun la imagen
comando_kafka_topics() {
  if $DOCKER exec "$KAFKA_CONTAINER" bash -lc 'command -v kafka-topics' >/dev/null 2>&1; then
    echo "kafka-topics"
  else
    echo "kafka-topics.sh"
  fi
}
