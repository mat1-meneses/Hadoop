#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Transferencia automatica: JSON de indicadores (Spark) -> Google Sheets

Lee los archivos part-*.json que escribe vuelos_indicadores.py en la carpeta
montada del anfitrion y reemplaza el contenido de una pestana por tabla en una
hoja de Google Sheets. Looker Studio usa esas pestanas como fuentes de datos.

No calcula indicadores: solo transporta los valores que produjo Spark.

Requisitos (una vez):
  1. Cuenta de servicio de Google Cloud con la API de Google Sheets habilitada.
  2. Clave JSON de la cuenta de servicio guardada FUERA del repositorio
     (por ejemplo ~/credenciales/sheets-sa.json).
  3. La hoja de calculo compartida con el correo de la cuenta de servicio
     (permiso Editor).

Uso:
  export SHEET_ID="<id de la hoja: lo que va entre /d/ y /edit en la URL>"
  export GOOGLE_CREDENCIALES="$HOME/credenciales/sheets-sa.json"
  python publicar_sheets.py                 # publica una vez
  python publicar_sheets.py --cada 60       # publica cada 60 s hasta Ctrl+C
  python publicar_sheets.py --origen /ruta/a/indicadores
"""
import argparse
import glob
import json
import os
import sys
import time
from datetime import datetime

import gspread
from google.oauth2.service_account import Credentials

ALCANCES = ["https://www.googleapis.com/auth/spreadsheets"]
RAIZ_PROYECTO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ORIGEN_DEFECTO = os.path.join(RAIZ_PROYECTO, "datos", "vuelos", "indicadores")

# Columnas fijas por pestana: Looker Studio necesita un esquema estable
TABLAS = {
    "resumen": ["aeronaves_unicas", "observaciones", "capturas", "pct_obs_en_tierra",
                "altitud_media_vuelo_ft", "velocidad_media_vuelo_kmh", "distancia_media_scl_km",
                "inicio_corte_chile", "fin_corte_chile", "registros_leidos",
                "duplicados_eliminados", "corte_utc"],
    "fases": ["fase_vuelo", "observaciones", "aeronaves_distintas",
              "porcentaje_observaciones", "corte_utc"],
    "aerolineas": ["codigo_aerolinea", "aerolinea", "aeronaves_distintas", "vuelos_distintos",
                   "observaciones", "altitud_promedio_vuelo_ft",
                   "velocidad_promedio_vuelo_kmh", "corte_utc"],
    "serie": ["fecha_hora_chile", "ts_captura", "aeronaves", "en_vuelo", "en_tierra",
              "ascenso", "descenso", "corte_utc"],
}


def leer_tabla(origen, nombre):
    """Lee las filas de <origen>/<nombre>_json/part-*.json (JSON por linea)."""
    archivos = sorted(glob.glob(os.path.join(origen, nombre + "_json", "part-*.json")))
    filas = []
    for ruta in archivos:
        with open(ruta, encoding="utf-8") as f:
            for linea in f:
                linea = linea.strip()
                if linea:
                    filas.append(json.loads(linea))
    return archivos, filas


def a_valores(filas, columnas):
    """Convierte las filas a una matriz; los numeros se envian como numeros (RAW)."""
    matriz = [columnas]
    for fila in filas:
        matriz.append([fila.get(c, "") if fila.get(c) is not None else "" for c in columnas])
    return matriz


def obtener_pestana(hoja, nombre, filas, columnas):
    try:
        return hoja.worksheet(nombre)
    except gspread.exceptions.WorksheetNotFound:
        return hoja.add_worksheet(title=nombre, rows=max(len(filas) + 10, 50),
                                  cols=len(columnas) + 2)


def publicar(hoja, origen):
    ahora = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print("[{}] Publicando desde {}".format(ahora, origen))
    publicadas = 0
    for nombre, columnas in TABLAS.items():
        archivos, filas = leer_tabla(origen, nombre)
        if not archivos:
            print("  - {}: sin archivos part-*.json (se omite)".format(nombre))
            continue
        pestana = obtener_pestana(hoja, nombre, filas, columnas)
        pestana.clear()
        # RAW: los valores numericos llegan como numeros, sin depender de la
        # configuracion regional de la hoja (coma vs punto decimal)
        pestana.update(range_name="A1", values=a_valores(filas, columnas),
                       value_input_option="RAW")
        publicadas += 1
        print("  - {}: {} filas desde {}".format(nombre, len(filas),
                                               os.path.relpath(archivos[0], origen)))
    return publicadas


def main():
    parser = argparse.ArgumentParser(description="Publica los indicadores Spark en Google Sheets")
    parser.add_argument("--origen", default=os.getenv("INDICADORES_DIR", ORIGEN_DEFECTO),
                        help="carpeta con <tabla>_json/ (defecto: datos/vuelos/indicadores)")
    parser.add_argument("--cada", type=int, default=0,
                        help="repetir cada N segundos (0 = una sola vez)")
    args = parser.parse_args()

    sheet_id = os.getenv("SHEET_ID")
    credenciales = os.path.expanduser(
        os.getenv("GOOGLE_CREDENCIALES", "~/credenciales/sheets-sa.json"))
    if not sheet_id:
        sys.exit("Falta la variable SHEET_ID")
    if not os.path.isfile(credenciales):
        sys.exit("No existe el archivo de credenciales: {}".format(credenciales))

    cliente = gspread.authorize(Credentials.from_service_account_file(credenciales, scopes=ALCANCES))
    hoja = cliente.open_by_key(sheet_id)
    print("Hoja: {}".format(hoja.title))

    try:
        while True:
            try:
                publicar(hoja, args.origen)
            except (gspread.exceptions.APIError, OSError, ValueError) as error:
                print("  Error al publicar: {}".format(error))
            if args.cada <= 0:
                break
            time.sleep(args.cada)
    except KeyboardInterrupt:
        print("\nDetenido por el usuario.")


if __name__ == "__main__":
    main()
