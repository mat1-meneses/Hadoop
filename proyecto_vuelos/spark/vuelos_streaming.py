# -*- coding: utf-8 -*-
"""
Spark Structured Streaming - Consumo de Kafka y enriquecimiento de eventos de vuelo

Flujo: topico Kafka vuelos_scl -> from_json con esquema explicito -> limpieza ->
       columnas derivadas (aerolinea, fase de vuelo, banda de altitud,
       distancia a SCL, hora Chile) -> archivos JSON persistentes.

Se ejecuta DENTRO del contenedor spark-master (Spark 2.4.0 / Scala 2.11).
Compatible con Python 2.7 y 3.x (el contenedor de referencia puede usar 2.7):
por eso no se usan f-strings y los textos de las columnas van sin tildes.

Salidas (carpeta /datos montada como volumen -> persiste en el anfitrion):
    /datos/vuelos/eventos/             JSON por linea, uno por observacion
    /datos/vuelos/checkpoint_eventos/  progreso (offsets) de la consulta JSON
    /datos/vuelos/checkpoint_consola/  progreso de la consulta de consola
"""
from __future__ import print_function

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, LongType,
                               DoubleType, BooleanType)

BROKER = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "vuelos_scl")
BASE = os.getenv("DATOS_BASE", "/datos/vuelos")
SALIDA = BASE + "/eventos"
CHECKPOINT_JSON = BASE + "/checkpoint_eventos"
CHECKPOINT_CONSOLA = BASE + "/checkpoint_consola"
INTERVALO = os.getenv("TRIGGER_INTERVALO", "15 seconds")

LAT_SCL = -33.393
LON_SCL = -70.786
RADIO_TIERRA_KM = 6371.0

spark = (SparkSession.builder
         .appName("Vuelos_SCL_Streaming")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# Esquema explicito: debe coincidir con el JSON que publica productor_vuelos.py
esquema = StructType([
    StructField("id_captura", StringType()),
    StructField("ts_captura", LongType()),
    StructField("icao24", StringType()),
    StructField("callsign", StringType()),
    StructField("matricula", StringType()),
    StructField("tipo_aeronave", StringType()),
    StructField("en_tierra", BooleanType()),
    StructField("altitud_ft", DoubleType()),
    StructField("velocidad_kt", DoubleType()),
    StructField("rumbo", DoubleType()),
    StructField("tasa_vertical_fpm", DoubleType()),
    StructField("squawk", StringType()),
    StructField("latitud", DoubleType()),
    StructField("longitud", DoubleType()),
    StructField("fuente", StringType()),
])

# 1) Lectura continua desde Kafka
entrada = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", BROKER)
           .option("subscribe", TOPICO)
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false")
           .load())

# 2) Deserializacion. Se conservan particion/offset para trazabilidad Kafka -> JSON
crudos = entrada.select(
    F.from_json(F.col("value").cast("string"), esquema).alias("v"),
    F.col("partition").alias("kafka_particion"),
    F.col("offset").alias("kafka_offset"))
vuelos = crudos.select("v.*", "kafka_particion", "kafka_offset")

# 3) Tratamiento de inconsistencias: mensajes no parseables o con coordenadas invalidas
validos = vuelos.filter(
    F.col("icao24").isNotNull()
    & F.col("ts_captura").isNotNull()
    & F.col("latitud").between(-90, 90)
    & F.col("longitud").between(-180, 180)
    & (F.col("en_tierra") | F.col("altitud_ft").isNotNull()))

# 4) Transformaciones
tasa = F.coalesce(F.col("tasa_vertical_fpm"), F.lit(0.0))
altitud = F.coalesce(F.col("altitud_ft"), F.lit(0.0))
velocidad = F.coalesce(F.col("velocidad_kt"), F.lit(0.0))

# Aerolinea: los vuelos comerciales usan un callsign "AAA123" (codigo OACI + numero).
# Si no calza (matriculas como CCABC, vuelos privados), se agrupa como GEN.
codigo_aerolinea = (F.when(F.col("callsign").rlike("^[A-Z]{3}[0-9]"),
                           F.substring(F.col("callsign"), 1, 3))
                    .otherwise(F.lit("GEN")))

# Fase de vuelo segun altitud, velocidad sobre tierra y tasa vertical (pies/min)
fase_vuelo = (F.when(F.col("en_tierra") | ((altitud < 200) & (velocidad < 60)), F.lit("En tierra"))
              .when(tasa >= 500, F.lit("Ascenso"))
              .when(tasa <= -500, F.lit("Descenso"))
              .when(altitud >= 20000, F.lit("Crucero"))
              .otherwise(F.lit("Nivelado bajo")))

banda_altitud = (F.when(F.col("en_tierra"), F.lit("0. En tierra"))
                 .when(altitud < 10000, F.lit("1. Menos de 10.000 ft"))
                 .when(altitud < 20000, F.lit("2. 10.000-19.999 ft"))
                 .when(altitud < 30000, F.lit("3. 20.000-29.999 ft"))
                 .otherwise(F.lit("4. 30.000 ft o mas")))

# Distancia ortodromica (haversine) entre la aeronave y SCL
dlat = F.radians(F.col("latitud") - F.lit(LAT_SCL))
dlon = F.radians(F.col("longitud") - F.lit(LON_SCL))
a = (F.pow(F.sin(dlat / 2), 2)
     + F.cos(F.radians(F.lit(LAT_SCL))) * F.cos(F.radians(F.col("latitud")))
     * F.pow(F.sin(dlon / 2), 2))
distancia_km = F.lit(2 * RADIO_TIERRA_KM) * F.asin(F.sqrt(a))

ts_utc = F.from_unixtime((F.col("ts_captura") / 1000).cast("long")).cast("timestamp")

enriquecidos = (validos
                .withColumn("codigo_aerolinea", codigo_aerolinea)
                .withColumn("fase_vuelo", fase_vuelo)
                .withColumn("banda_altitud", banda_altitud)
                .withColumn("velocidad_kmh", F.round(F.col("velocidad_kt") * 1.852, 1))
                .withColumn("distancia_scl_km", F.round(distancia_km, 2))
                .withColumn("fecha_hora_utc", F.date_format(ts_utc, "yyyy-MM-dd HH:mm:ss"))
                .withColumn("fecha_hora_chile", F.date_format(
                    F.from_utc_timestamp(ts_utc, "America/Santiago"), "yyyy-MM-dd HH:mm:ss"))
                .withColumn("procesado_utc", F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss")))

# 5a) Salida principal: JSON persistente (append) con checkpoint propio
consulta_json = (enriquecidos.writeStream
                 .format("json")
                 .outputMode("append")
                 .option("path", SALIDA)
                 .option("checkpointLocation", CHECKPOINT_JSON)
                 .trigger(processingTime=INTERVALO)
                 .queryName("vuelos_json")
                 .start())

# 5b) Salida de apoyo para la demostracion: muestra cada micro-lote en consola
consulta_consola = (enriquecidos
                    .select("fecha_hora_chile", "icao24", "callsign", "codigo_aerolinea",
                            "fase_vuelo", "altitud_ft", "velocidad_kmh", "distancia_scl_km",
                            "kafka_particion", "kafka_offset")
                    .writeStream
                    .format("console")
                    .outputMode("append")
                    .option("truncate", "false")
                    .option("numRows", "15")
                    .option("checkpointLocation", CHECKPOINT_CONSOLA)
                    .trigger(processingTime=INTERVALO)
                    .queryName("vuelos_consola")
                    .start())

print("=" * 70)
print("Streaming iniciado. Topico: %s | Broker: %s" % (TOPICO, BROKER))
print("JSON en: %s" % SALIDA)
print("Detener con Ctrl+C")
print("=" * 70)

try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("Deteniendo consultas...")
finally:
    for q in spark.streams.active:
        q.stop()
    spark.stop()
