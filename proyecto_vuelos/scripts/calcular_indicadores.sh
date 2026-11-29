#!/usr/bin/env bash
# Ejecuta el job batch de indicadores sobre los JSON acumulados por el streaming.
source "$(dirname "$0")/config.sh"
resolver_rutas_spark

$DOCKER exec \
  -e DATOS_BASE="$DATOS_BASE" \
  "$SPARK_CONTAINER" bash -lc \
  "$SPARK_SUBMIT --master '$SPARK_MASTER_URL' $IVY_OPT $APP_DIR/vuelos_indicadores.py"
