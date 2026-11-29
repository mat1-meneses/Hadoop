# -*- coding: utf-8 -*-
"""
Spark (batch) - Calculo de indicadores de trafico aereo en torno a SCL

Lee los JSON generados por vuelos_streaming.py, controla duplicados y calcula:

  Indicador 1 - Distribucion de fases de vuelo
      % de observaciones y aeronaves distintas en: En tierra, Ascenso,
      Descenso, Crucero, Nivelado bajo.
  Indicador 2 - Actividad por aerolinea
      aeronaves distintas, vuelos distintos, observaciones, altitud y
      velocidad promedio en vuelo, por codigo OACI de aerolinea.

  Complementos para el dashboard:
      resumen  -> KPI generales del corte (una fila)
      serie    -> aeronaves por captura (evolucion temporal)

Se ejecuta DENTRO de spark-master. Compatible con Python 2.7 y 3.x.

Salidas (JSON y CSV, un archivo part-* por tabla):
    /datos/vuelos/indicadores/<tabla>_json/
    /datos/vuelos/indicadores/<tabla>_csv/
"""
from __future__ import print_function

import os
import sys
from datetime import datetime

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

BASE = os.getenv("DATOS_BASE", "/datos/vuelos")
ORIGEN = BASE + "/eventos"
DESTINO = BASE + "/indicadores"

spark = (SparkSession.builder
         .appName("Vuelos_SCL_Indicadores")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# Nombres de aerolineas frecuentes en SCL (codigo OACI -> nombre comercial)
AEROLINEAS = [
    ("LAN", "LATAM Airlines Chile"), ("LXP", "LATAM Express (LAN Express)"),
    ("LPE", "LATAM Airlines Peru"), ("TAM", "LATAM Airlines Brasil"),
    ("SKU", "Sky Airline"), ("JAT", "JetSMART"), ("ARG", "Aerolineas Argentinas"),
    ("AAL", "American Airlines"), ("DAL", "Delta Air Lines"), ("UAL", "United Airlines"),
    ("IBE", "Iberia"), ("AFR", "Air France"), ("KLM", "KLM"), ("BAW", "British Airways"),
    ("DLH", "Lufthansa"), ("ACA", "Air Canada"), ("AVA", "Avianca"), ("CMP", "Copa Airlines"),
    ("AMX", "Aeromexico"), ("GLO", "Gol"), ("AZU", "Azul"), ("BOV", "Boliviana de Aviacion"),
    ("QFA", "Qantas"), ("GEN", "Aviacion general / sin vuelo comercial"),
]

try:
    eventos = spark.read.json(ORIGEN)
except Exception as error:  # carpeta inexistente o vacia
    print("No se pudieron leer eventos en %s: %s" % (ORIGEN, error))
    spark.stop()
    sys.exit(1)

if "icao24" not in eventos.columns:
    print("La carpeta %s no contiene eventos validos todavia." % ORIGEN)
    spark.stop()
    sys.exit(1)

# ---------------------------------------------------------------------------
# Control de calidad y duplicados
# ---------------------------------------------------------------------------
registros = eventos.count()
validos = eventos.filter(F.col("icao24").isNotNull() & F.col("ts_captura").isNotNull())
# Una aeronave aparece una sola vez por captura. Si un mismo mensaje se publico
# o proceso dos veces (reintentos, reprocesos), se conserva una sola observacion.
obs = validos.dropDuplicates(["icao24", "ts_captura"]).cache()
total_obs = obs.count()
duplicados = validos.count() - total_obs

if total_obs == 0:
    print("No hay observaciones validas para calcular indicadores.")
    spark.stop()
    sys.exit(1)

en_vuelo = ~F.col("en_tierra")
corte = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

# ---------------------------------------------------------------------------
# Indicador 1: distribucion de fases de vuelo
# ---------------------------------------------------------------------------
fases = (obs.groupBy("fase_vuelo")
         .agg(F.count(F.lit(1)).alias("observaciones"),
              F.countDistinct("icao24").alias("aeronaves_distintas"))
         .withColumn("porcentaje_observaciones",
                     F.round(F.col("observaciones") * 100.0 / F.lit(total_obs), 2))
         .withColumn("corte_utc", F.lit(corte))
         .orderBy(F.col("observaciones").desc()))

# ---------------------------------------------------------------------------
# Indicador 2: actividad por aerolinea
# ---------------------------------------------------------------------------
nombres = spark.createDataFrame(AEROLINEAS, ["codigo_aerolinea", "aerolinea"])
aerolineas = (obs.groupBy("codigo_aerolinea")
              .agg(F.countDistinct("icao24").alias("aeronaves_distintas"),
                   F.countDistinct("callsign").alias("vuelos_distintos"),
                   F.count(F.lit(1)).alias("observaciones"),
                   F.round(F.avg(F.when(en_vuelo, F.col("altitud_ft"))), 0)
                    .alias("altitud_promedio_vuelo_ft"),
                   F.round(F.avg(F.when(en_vuelo, F.col("velocidad_kmh"))), 1)
                    .alias("velocidad_promedio_vuelo_kmh"))
              .join(nombres, "codigo_aerolinea", "left")
              .withColumn("aerolinea", F.coalesce(F.col("aerolinea"),
                                                  F.concat(F.lit("Otra ("), F.col("codigo_aerolinea"), F.lit(")"))))
              .withColumn("corte_utc", F.lit(corte))
              .select("codigo_aerolinea", "aerolinea", "aeronaves_distintas", "vuelos_distintos",
                      "observaciones", "altitud_promedio_vuelo_ft", "velocidad_promedio_vuelo_kmh",
                      "corte_utc")
              .orderBy(F.col("aeronaves_distintas").desc(), F.col("observaciones").desc()))

# ---------------------------------------------------------------------------
# Complemento: resumen general (KPI)
# ---------------------------------------------------------------------------
resumen = (obs.agg(
    F.countDistinct("icao24").alias("aeronaves_unicas"),
    F.count(F.lit(1)).alias("observaciones"),
    F.countDistinct("ts_captura").alias("capturas"),
    F.round(F.avg(F.when(F.col("en_tierra"), 1.0).otherwise(0.0)) * 100, 2).alias("pct_obs_en_tierra"),
    F.round(F.avg(F.when(en_vuelo, F.col("altitud_ft"))), 0).alias("altitud_media_vuelo_ft"),
    F.round(F.avg(F.when(en_vuelo, F.col("velocidad_kmh"))), 1).alias("velocidad_media_vuelo_kmh"),
    F.round(F.avg("distancia_scl_km"), 1).alias("distancia_media_scl_km"),
    F.min("fecha_hora_chile").alias("inicio_corte_chile"),
    F.max("fecha_hora_chile").alias("fin_corte_chile"))
    .withColumn("registros_leidos", F.lit(registros))
    .withColumn("duplicados_eliminados", F.lit(duplicados))
    .withColumn("corte_utc", F.lit(corte)))

# ---------------------------------------------------------------------------
# Complemento: serie temporal por captura
# ---------------------------------------------------------------------------
serie = (obs.groupBy("ts_captura", "fecha_hora_chile")
         .agg(F.countDistinct("icao24").alias("aeronaves"),
              F.sum(F.when(en_vuelo, 1).otherwise(0)).alias("en_vuelo"),
              F.sum(F.when(F.col("en_tierra"), 1).otherwise(0)).alias("en_tierra"),
              F.sum(F.when(F.col("fase_vuelo") == "Ascenso", 1).otherwise(0)).alias("ascenso"),
              F.sum(F.when(F.col("fase_vuelo") == "Descenso", 1).otherwise(0)).alias("descenso"))
         .withColumn("corte_utc", F.lit(corte))
         .orderBy("ts_captura"))

# Ultima posicion conocida de cada aeronave (para validacion y posibles mapas)
w = Window.partitionBy("icao24").orderBy(F.col("ts_captura").desc())
ultimas = (obs.withColumn("rn", F.row_number().over(w)).filter(F.col("rn") == 1)
           .select("icao24", "callsign", "codigo_aerolinea", "tipo_aeronave", "fase_vuelo",
                   "altitud_ft", "velocidad_kmh", "latitud", "longitud", "distancia_scl_km",
                   "fecha_hora_chile")
           .withColumn("corte_utc", F.lit(corte)))

# ---------------------------------------------------------------------------
# Evidencia en consola y validaciones de consistencia
# ---------------------------------------------------------------------------
print("=" * 70)
print("CORTE %s UTC | origen %s" % (corte, ORIGEN))
print("Registros leidos: %d | observaciones unicas: %d | duplicados eliminados: %d"
      % (registros, total_obs, duplicados))
print("=== RESUMEN ===")
resumen.show(truncate=False)
print("=== INDICADOR 1: FASES DE VUELO ===")
fases.show(truncate=False)
print("=== INDICADOR 2: ACTIVIDAD POR AEROLINEA (top 15) ===")
aerolineas.show(15, truncate=False)
print("=== SERIE POR CAPTURA (ultimas 10) ===")
serie.orderBy(F.col("ts_captura").desc()).show(10, truncate=False)

suma_fases = fases.agg(F.sum("observaciones")).collect()[0][0]
suma_aerolineas = aerolineas.agg(F.sum("observaciones")).collect()[0][0]
suma_porcentajes = fases.agg(F.sum("porcentaje_observaciones")).collect()[0][0]
print("VALIDACION suma observaciones por fase = %s (esperado %d) -> %s"
      % (suma_fases, total_obs, "OK" if suma_fases == total_obs else "REVISAR"))
print("VALIDACION suma observaciones por aerolinea = %s (esperado %d) -> %s"
      % (suma_aerolineas, total_obs, "OK" if suma_aerolineas == total_obs else "REVISAR"))
print("VALIDACION suma de porcentajes = %.2f (esperado ~100)" % suma_porcentajes)

# ---------------------------------------------------------------------------
# Escritura de resultados (JSON para trazabilidad, CSV para importacion manual)
# ---------------------------------------------------------------------------
tablas = [("resumen", resumen), ("fases", fases), ("aerolineas", aerolineas),
          ("serie", serie), ("ultimas_posiciones", ultimas)]
for nombre, df in tablas:
    df.coalesce(1).write.mode("overwrite").json("%s/%s_json" % (DESTINO, nombre))
    (df.coalesce(1).write.mode("overwrite")
     .option("header", "true").csv("%s/%s_csv" % (DESTINO, nombre)))
    print("Escrito: %s/%s_json y _csv" % (DESTINO, nombre))

obs.unpersist()
spark.stop()
