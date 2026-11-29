#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Productor Kafka - Trafico aereo en torno al Aeropuerto de Santiago (SCL)

Flujo: API airplanes.live (ADS-B en vivo) -> normalizacion -> topico Kafka.

Cada "captura" es una consulta REST que devuelve una instantanea de todas las
aeronaves dentro de un radio alrededor de SCL. El productor repite la captura
cada N segundos para convertir esas instantaneas en un flujo de eventos.
Cada aeronave de cada captura se publica como un mensaje JSON independiente,
con clave = icao24 (identificador unico del transpondedor).

Se ejecuta en el ANFITRION (EC2), no dentro de un contenedor.

Uso:
    python productor_vuelos.py                    # captura cada 15 s hasta Ctrl+C
    python productor_vuelos.py --capturas 20      # 20 capturas y termina
    python productor_vuelos.py --intervalo 30     # una captura cada 30 s

Variables de entorno (opcionales):
    KAFKA_BOOTSTRAP_HOST  broker visto desde el anfitrion (defecto localhost:9092)
    KAFKA_TOPIC           topico de destino (defecto vuelos_scl)
    CENTRO_LAT/CENTRO_LON centro de la consulta (defecto SCL)
    RADIO_NM              radio en millas nauticas, maximo 250 (defecto 150)
    API_BASE              URL base de la API (defecto airplanes.live; alternativa
                          compatible: https://api.adsb.lol/v2)
"""
import argparse
import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

CENTRO_LAT = float(os.getenv("CENTRO_LAT", "-33.393"))   # Aeropuerto Arturo Merino Benitez
CENTRO_LON = float(os.getenv("CENTRO_LON", "-70.786"))
RADIO_NM = min(int(os.getenv("RADIO_NM", "150")), 250)
API_BASE = os.getenv("API_BASE", "https://api.airplanes.live/v2").rstrip("/")
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "vuelos_scl")
CABECERAS = {"User-Agent": "UDLA-BigData-ExamenFinal/1.0 (proyecto academico, no comercial)"}
INTERVALO_MINIMO = 5  # la API limita a 1 consulta/segundo; 5 s deja margen amplio


def a_float(valor):
    """Convierte a float o devuelve None si el valor no es numerico."""
    if valor is None:
        return None
    try:
        return float(valor)
    except (TypeError, ValueError):
        return None


def normalizar(ac, ts_captura_ms, id_captura, fuente):
    """
    Transforma un registro crudo de la API en un mensaje plano y tipado.
    Devuelve None si faltan datos esenciales (identificador o posicion).
    """
    icao24 = str(ac.get("hex") or "").strip().lower()
    # Los hex que comienzan con "~" no son direcciones ICAO reales (TIS-B): se descartan
    if not icao24 or icao24.startswith("~"):
        return None

    latitud = a_float(ac.get("lat"))
    longitud = a_float(ac.get("lon"))
    if latitud is None or longitud is None:
        return None

    alt_baro = ac.get("alt_baro")
    en_tierra = (alt_baro == "ground")
    altitud_ft = 0.0 if en_tierra else a_float(alt_baro)
    if altitud_ft is None:
        altitud_ft = a_float(ac.get("alt_geom"))

    tasa_vertical = a_float(ac.get("baro_rate"))
    if tasa_vertical is None:
        tasa_vertical = a_float(ac.get("geom_rate"))

    callsign = str(ac.get("flight") or "").strip().upper() or None

    return {
        "id_captura": id_captura,
        "ts_captura": int(ts_captura_ms),
        "icao24": icao24,
        "callsign": callsign,
        "matricula": (ac.get("r") or None),
        "tipo_aeronave": (ac.get("t") or None),
        "en_tierra": en_tierra,
        "altitud_ft": altitud_ft,
        "velocidad_kt": a_float(ac.get("gs")),
        "rumbo": a_float(ac.get("track")),
        "tasa_vertical_fpm": tasa_vertical,
        "squawk": (ac.get("squawk") or None),
        "latitud": latitud,
        "longitud": longitud,
        "fuente": fuente,
    }


def consultar_api():
    """Realiza una captura. Devuelve (lista_aeronaves, ts_ms)."""
    url = "{}/point/{}/{}/{}".format(API_BASE, CENTRO_LAT, CENTRO_LON, RADIO_NM)
    respuesta = requests.get(url, headers=CABECERAS, timeout=20)
    respuesta.raise_for_status()
    datos = respuesta.json()
    aeronaves = datos.get("ac") or datos.get("aircraft") or []
    ts_ms = datos.get("now") or int(time.time() * 1000)
    # Algunas implementaciones devuelven "now" en segundos; se normaliza a ms
    if ts_ms < 10 ** 11:
        ts_ms = int(ts_ms * 1000)
    return aeronaves, int(ts_ms)


def crear_productor():
    return KafkaProducer(
        bootstrap_servers=BROKER,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        linger_ms=50,
    )


def main():
    parser = argparse.ArgumentParser(description="Productor Kafka de trafico aereo SCL")
    parser.add_argument("--intervalo", type=int, default=15,
                        help="segundos entre capturas (minimo 5, defecto 15)")
    parser.add_argument("--capturas", type=int, default=0,
                        help="cantidad de capturas; 0 = hasta Ctrl+C (defecto)")
    args = parser.parse_args()
    intervalo = max(args.intervalo, INTERVALO_MINIMO)
    fuente = API_BASE.split("//")[-1].split("/")[0]

    print("Broker: {} | Topico: {} | API: {}".format(BROKER, TOPICO, API_BASE))
    print("Centro: ({}, {}) | Radio: {} NM | Intervalo: {} s".format(
        CENTRO_LAT, CENTRO_LON, RADIO_NM, intervalo))

    productor = crear_productor()
    total_publicados = 0
    numero = 0
    try:
        while args.capturas == 0 or numero < args.capturas:
            numero += 1
            inicio = time.time()
            id_captura = uuid.uuid4().hex[:12]
            try:
                aeronaves, ts_ms = consultar_api()
            except (requests.RequestException, ValueError) as error:
                print("[captura {}] Error consultando la API: {}. Se reintenta en el siguiente ciclo."
                      .format(numero, error))
                time.sleep(intervalo)
                continue

            futuros = []
            descartados = 0
            for ac in aeronaves:
                registro = normalizar(ac, ts_ms, id_captura, fuente)
                if registro is None:
                    descartados += 1
                    continue
                futuros.append(productor.send(TOPICO, key=registro["icao24"], value=registro))
            productor.flush()

            confirmados = 0
            ejemplo = None
            for futuro in futuros:
                try:
                    meta = futuro.get(timeout=20)
                    confirmados += 1
                    if ejemplo is None:
                        ejemplo = meta
                except Exception as error:  # noqa: BLE001 - se informa y se continua
                    print("  Error de publicacion: {}".format(error))
            total_publicados += confirmados

            hora = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%H:%M:%S UTC")
            linea = "[captura {} | {} | id={}] aeronaves API={} publicadas={} descartadas={}".format(
                numero, hora, id_captura, len(aeronaves), confirmados, descartados)
            if ejemplo is not None:
                linea += " | ej: particion={} offset={}".format(ejemplo.partition, ejemplo.offset)
            print(linea)

            if args.capturas and numero >= args.capturas:
                break
            espera = intervalo - (time.time() - inicio)
            if espera > 0:
                time.sleep(espera)
    except KeyboardInterrupt:
        print("\nDetenido por el usuario.")
    finally:
        productor.flush()
        productor.close()
        print("Total de mensajes publicados en '{}': {}".format(TOPICO, total_publicados))


if __name__ == "__main__":
    sys.exit(main())
