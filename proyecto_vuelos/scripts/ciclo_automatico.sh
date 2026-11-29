#!/usr/bin/env bash
# Automatizacion (criterio 5, nivel 4): cada N segundos
#   1) recalcula los indicadores con Spark sobre los JSON acumulados
#   2) transfiere los JSON resultantes a Google Sheets (sin importar archivos a mano)
# Looker Studio refleja el cambio segun la frescura de datos del conector.
#
# Uso:  ./proyecto_vuelos/scripts/ciclo_automatico.sh [segundos]   (defecto 120)
# Requiere: SHEET_ID y GOOGLE_CREDENCIALES exportadas, y el venv con gspread activo.
source "$(dirname "$0")/config.sh"
INTERVALO="${1:-120}"

if [ -z "$SHEET_ID" ]; then echo "Falta exportar SHEET_ID"; exit 1; fi

ciclo=0
while true; do
  ciclo=$((ciclo + 1))
  echo "################ Ciclo $ciclo - $(date '+%Y-%m-%d %H:%M:%S') ################"
  if "$SCRIPTS_DIR/calcular_indicadores.sh"; then
    if ! $DOCKER exec "$SPARK_CONTAINER" test -d /datos 2>/dev/null; then
      "$SCRIPTS_DIR/exportar_resultados.sh" >/dev/null   # opcion B: traer datos al anfitrion
    fi
    python3 "$PROYECTO_DIR/publicacion/publicar_sheets.py" \
      --origen "$DATOS_HOST/vuelos/indicadores"
  else
    echo "Spark no genero indicadores en este ciclo (aun no hay eventos?)."
  fi
  echo "Proximo ciclo en $INTERVALO s (Ctrl+C para terminar)"
  sleep "$INTERVALO"
done
