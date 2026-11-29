# Informe técnico — Monitoreo del tráfico aéreo en torno a SCL con Kafka y Spark en AWS

**Examen final Big Data · UDLA** · Integrantes: Brandon Cabrera (sección 401) [COMPLETAR si hay más integrantes] · Fecha: 2 de diciembre de 2026
Repositorio: [COMPLETAR URL del fork] · Dashboard: [COMPLETAR enlace Looker Studio]

> *Borrador: reemplazar cada [COMPLETAR] por los valores reales de la ejecución e insertar 2–3 capturas. Extensión objetivo: 6–7 páginas (máximo 8).*

## 1. Problema y API seleccionada

**Problema.** El Aeropuerto Internacional Arturo Merino Benítez (SCL) concentra la mayor parte del tráfico aéreo de Chile. Para un operador, una autoridad o un analista resulta útil conocer, casi en tiempo real, cuántas aeronaves operan en su entorno, en qué fase de vuelo se encuentran (en tierra, ascenso, descenso, crucero) y qué aerolíneas concentran la actividad.

**Objetivo del prototipo.** Capturar de forma continua el tráfico aéreo en un radio de 150 NM (≈ 278 km) alrededor de SCL, procesarlo con Apache Spark y publicar dos indicadores en un dashboard: (1) distribución de fases de vuelo y (2) actividad por aerolínea.

**Justificación de la API.** Se eligió la API REST de airplanes.live (`/v2/point/{lat}/{lon}/{radio}`), que agrega mensajes ADS-B emitidos por los transpondedores de las aeronaves y recibidos por una red comunitaria:
- Es pertinente al problema: entrega estado operacional real (altitud, velocidad, tasa vertical, posición, callsign).
- Genera datos de alta frecuencia (cada consulta es una instantánea nueva), adecuados para un flujo Kafka/Spark, a diferencia de APIs de datos estáticos.
- No requiere clave de acceso, lo que evita gestionar secretos en el repositorio; límite de 1 consulta/s y uso no comercial, compatibles con el prototipo.
- Se descartó OpenSky Network porque su documentación advierte que puede bloquear rangos de IP de AWS (el prototipo debe correr en EC2), y AviationStack porque su plan gratuito ofrece solo 100 consultas mensuales.

**Estructura de los datos.** La respuesta contiene `now` (marca de tiempo en ms) y una lista `ac` con un objeto por aeronave. Campos usados: `hex` (identificador ICAO de 24 bits), `flight` (callsign), `r` (matrícula), `t` (tipo), `alt_baro` (pies o `"ground"`), `gs` (nudos), `track`, `baro_rate`/`geom_rate` (pies/min), `lat`, `lon`, `squawk`. En una captura típica se observaron [COMPLETAR: N] aeronaves.

## 2. Arquitectura y decisiones de infraestructura

[INSERTAR diagrama: puede usarse el de la sección 2 del README como figura.]

| Componente | Decisión | Justificación y consecuencias |
|---|---|---|
| AWS EC2 | Ubuntu [COMPLETAR versión], tipo [COMPLETAR, ej. t3.large: 2 vCPU, 8 GB], disco 30 GB | El stack Hadoop/Docker requiere ≥ 8 GB de RAM; se levantaron solo ZooKeeper, Kafka y Spark para reducir consumo. Puerto 22 restringido a la IP del equipo: no se exponen servicios a Internet. |
| Docker / fork | Infraestructura del repositorio oficial sin cambiar imágenes ni red | Reproducibilidad: el único cambio son dos volúmenes en `spark-master` (`/app` código, `/datos` resultados). |
| Kafka 3.9.0 | Tópico `vuelos_scl`, 3 particiones, factor de replicación 1, clave = `icao24` | 3 particiones permiten paralelismo de lectura; la clave garantiza el orden por aeronave. Replicación 1 por ser un broker único (sin tolerancia a fallos: limitación aceptada para el prototipo). |
| Productor | Python 3 en el anfitrión (venv), `acks=all`, captura cada 15 s | Fuera de los contenedores para no alterar el Python 2.7 de Spark. 15 s equilibra resolución temporal y respeto del límite de la API. |
| Spark 2.4.0 | `spark-submit` en `spark-master`, modo `local[2]`, conector `spark-sql-kafka-0-10_2.11:2.4.0` | Versión del entorno de referencia. `local[2]` ejecuta dos consultas de streaming simultáneas (JSON y consola) con recursos acotados. |
| Persistencia | Bind mount `./proyecto_vuelos/datos ⇄ /datos` | Los JSON y checkpoints sobreviven a la detención del proceso y a la recreación del contenedor (`/tmp` no lo garantiza). La caché del conector (`/datos/.ivy2`) evita re-descargas. |
| Comunicación | Productor → `localhost:9092`/dirección anunciada; Spark → `kafka:9092` por la red Docker | Se respetó la configuración de listeners del compose (`KAFKA_ADVERTISED_HOST_NAME`). [COMPLETAR si fue necesario ajustar algo] |

**Restricciones técnicas:** Spark 2.4 con Python 2.7 en el contenedor (se escribió código compatible, sin f-strings); broker único; la API no garantiza disponibilidad (se dejó configurable una API alternativa compatible, adsb.lol).

## 3. Diseño de la ingesta y el procesamiento

**Productor.** Cada ciclo: (1) consulta la API, (2) normaliza cada aeronave a un JSON plano y tipado (`icao24`, `callsign`, `en_tierra`, `altitud_ft`, `velocidad_kt`, `tasa_vertical_fpm`, `latitud`, `longitud`, `ts_captura`, `id_captura`), (3) descarta registros sin identificador o sin posición y los identificadores no ICAO (`~`), (4) publica un mensaje por aeronave con clave `icao24` y confirma partición/offset. Ante un error HTTP registra el fallo y reintenta en el siguiente ciclo sin detenerse.

**Consumo y transformación en Spark (Structured Streaming, `vuelos_streaming.py`).** Lee el tópico con `startingOffsets=earliest` y checkpoint propio; deserializa con `from_json` y un esquema explícito; conserva `partition`/`offset` de Kafka para trazabilidad; filtra mensajes no parseables, coordenadas fuera de rango y registros sin altitud. Deriva:
- `codigo_aerolinea`: prefijo OACI de 3 letras del callsign si sigue el patrón `AAA123`; si no, `GEN` (aviación general).
- `fase_vuelo`: *En tierra* (`alt_baro="ground"` o < 200 ft y < 60 kt), *Ascenso* (tasa ≥ +500 ft/min), *Descenso* (≤ −500 ft/min), *Crucero* (≥ 20.000 ft), *Nivelado bajo* (resto).
- `banda_altitud`, `velocidad_kmh`, `distancia_scl_km` (fórmula de haversine) y `fecha_hora_chile`.

Escribe en modo *append*, con micro-lotes cada 15 s, a `/datos/vuelos/eventos` (JSON por línea).

**Tratamiento de inconsistencias.** Valores ausentes de tasa o velocidad se tratan como 0 solo para clasificar, sin modificar el dato original; en el cálculo batch se eliminan duplicados por `(icao24, ts_captura)` (una aeronave no puede aparecer dos veces en la misma captura; pueden surgir duplicados por reprocesos o reintentos). En la ejecución: [COMPLETAR registros leídos, observaciones únicas, duplicados eliminados].

## 4. Definición de los indicadores

### Indicador 1 — Distribución de fases de vuelo
- **Finalidad:** caracterizar el estado operacional del entorno de SCL: proporción de aeronaves en tierra, despegando, aproximando o en crucero.
- **Variables:** `en_tierra`, `altitud_ft`, `velocidad_kt`, `tasa_vertical_fpm` → `fase_vuelo`.
- **Cálculo en Spark:** `groupBy("fase_vuelo")` → `count` (observaciones), `countDistinct("icao24")` y `observaciones × 100 / total`.
- **Resultado:** [COMPLETAR tabla: fase | observaciones | aeronaves | %].
- **Interpretación y relevancia:** [COMPLETAR, ej.: "el X % de las observaciones corresponde a crucero, coherente con los sobrevuelos de la ruta norte-sur; ascensos y descensos reflejan la actividad propia de SCL…"]. Un aumento de *Descenso* frente a *Ascenso* indica una ventana de llegadas, información útil para la planificación en tierra.

### Indicador 2 — Actividad por aerolínea
- **Finalidad:** identificar qué operadores concentran el tráfico y su perfil de vuelo.
- **Variables:** `callsign` → `codigo_aerolinea`, `icao24`, `altitud_ft`, `velocidad_kmh`, `en_tierra`.
- **Cálculo en Spark:** `groupBy("codigo_aerolinea")` → `countDistinct("icao24")` (aeronaves), `countDistinct("callsign")` (vuelos), `count` (observaciones), `avg` de altitud y velocidad solo en vuelo; unión con una tabla de nombres comerciales.
- **Resultado:** [COMPLETAR top 5].
- **Interpretación y relevancia:** [COMPLETAR, ej.: "LATAM concentra el X % de las aeronaves…; las aerolíneas internacionales muestran mayor altitud media porque sobrevuelan o llegan desde larga distancia"].

**Complementos:** resumen (aeronaves únicas, capturas, % en tierra, altitud y velocidad medias) y serie de aeronaves por captura, para mostrar la evolución temporal.

## 5. Persistencia y publicación

- **JSON:** eventos en `/datos/vuelos/eventos/part-*.json` (≈ [COMPLETAR] archivos, [COMPLETAR] líneas) e indicadores en `/datos/vuelos/indicadores/<tabla>_json/` (además de `_csv`), ambos visibles en EC2 en `proyecto_vuelos/datos/`. Persistencia comprobada deteniendo Spark y reiniciando el contenedor: los archivos permanecen. Muestras en `proyecto_vuelos/ejemplos_json/`.
- **Transferencia a Google Sheets:** `publicar_sheets.py` lee los JSON de indicadores y, mediante la API de Google Sheets con una cuenta de servicio (clave fuera del repositorio), reemplaza una pestaña por tabla. Envía los números como valores numéricos (`RAW`), evitando problemas de configuración regional (coma o punto decimal).
- **Automatización:** `ciclo_automatico.sh` repite cada N segundos: (1) `spark-submit` del job de indicadores y (2) publicación en Sheets. No requiere importar archivos a mano; Looker Studio refleja el cambio según la frescura del conector.
- **Dashboard:** Looker Studio con cuatro fuentes (pestañas) y visualizaciones: tarjetas KPI, gráfico circular de fases (I1), barras por aerolínea (I2) y serie temporal. [INSERTAR captura]

## 6. Validación, limitaciones y conclusiones

**Verificaciones realizadas**

| Comprobación | Spark (consola) | JSON | Google Sheets | Looker |
|---|---|---|---|---|
| Aeronaves únicas | [ ] | [ ] | [ ] | [ ] |
| % observaciones en Crucero | [ ] | [ ] | [ ] | [ ] |
| Aeronaves de la aerolínea con más actividad | [ ] | [ ] | [ ] | [ ] |
| Suma de observaciones por fase = total | OK / [ ] | | | |
| Suma de observaciones por aerolínea = total | OK / [ ] | | | |
| Reinicio con el mismo checkpoint continúa sin reprocesar | [ ] | | | |

**Dificultades:** [COMPLETAR: ej. listeners de Kafka, descarga del conector, compatibilidad Python 2.7, permisos de la cuenta de servicio].

**Limitaciones:** cobertura dependiente de receptores ADS-B voluntarios (zonas sin cobertura o aeronaves sin ADS-B no aparecen); la fase de vuelo es una clasificación por umbrales, no un dato oficial; la aerolínea se infiere del callsign (vuelos chárter o códigos poco frecuentes se agrupan como "Otra"); broker único sin replicación; los indicadores son cortes batch y el dashboard depende de la latencia del conector; la API no ofrece garantías de servicio.

**Mejoras futuras:** agregaciones con ventanas de tiempo y *watermarks* directamente en el streaming; detección de despegues y aterrizajes por transición de fase; enriquecimiento con bases de aeropuertos y rutas; almacenamiento en HDFS o Hive para un histórico; Kafka con más brokers y replicación; orquestación programada (cron o Airflow) y almacenamiento de credenciales en AWS Secrets Manager.

**Conclusión:** el prototipo demuestra un flujo de extremo a extremo API → Kafka → Spark → JSON → Sheets → Looker desplegado en AWS EC2, con indicadores calculados íntegramente en Spark, trazabilidad hasta el offset de Kafka y persistencia verificada. [COMPLETAR una o dos frases con el hallazgo principal de los datos.]

**Referencias:** airplanes.live REST API Guide (https://airplanes.live/api-guide) · Apache Spark 2.4 Structured Streaming + Kafka Integration Guide · Repositorio del curso juliopez/Hadoop · Guías prácticas de Kafka y Spark del curso.
