#!/usr/bin/env bash
# Extrae los resultados desde Docker al anfitrion y prepara ejemplos para el repositorio.
#  - Con volumen /datos: los archivos ya estan en proyecto_vuelos/datos (solo se listan).
#  - Sin volumen (opcion B): se copian con docker cp desde /tmp/datos del contenedor.
# Ademas copia un extracto a proyecto_vuelos/ejemplos_json/ para subirlo a GitHub.
source "$(dirname "$0")/config.sh"

if ! $DOCKER exec "$SPARK_CONTAINER" test -d /datos 2>/dev/null; then
  echo "Copiando desde $SPARK_CONTAINER:/tmp/datos/vuelos ..."
  mkdir -p "$DATOS_HOST/vuelos"
  $DOCKER cp "$SPARK_CONTAINER:/tmp/datos/vuelos/." "$DATOS_HOST/vuelos/"
fi

echo "== Archivos de eventos (streaming) =="
find "$DATOS_HOST/vuelos/eventos" -name 'part-*.json' -size +0 | sort | tail -n 5
echo "Total archivos con datos: $(find "$DATOS_HOST/vuelos/eventos" -name 'part-*.json' -size +0 | wc -l)"
echo "Total lineas (observaciones con posibles duplicados): $(cat "$DATOS_HOST"/vuelos/eventos/part-*.json 2>/dev/null | wc -l)"

EJ="$PROYECTO_DIR/ejemplos_json"
mkdir -p "$EJ"
ULTIMO=$(find "$DATOS_HOST/vuelos/eventos" -name 'part-*.json' -size +0 | sort | tail -n 1)
[ -n "$ULTIMO" ] && head -n 20 "$ULTIMO" > "$EJ/eventos_muestra.json"
for t in resumen fases aerolineas serie ultimas_posiciones; do
  f=$(ls "$DATOS_HOST/vuelos/indicadores/${t}_json/"part-*.json 2>/dev/null | head -n 1)
  [ -n "$f" ] && cp "$f" "$EJ/indicador_${t}.json"
done
echo; echo "== Ejemplos para el repositorio en $EJ =="
ls -l "$EJ"
