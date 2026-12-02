# ✈️ Tráfico aéreo en torno a SCL — Prototipo Big Data con Kafka y Spark en AWS

**Examen final Big Data · Universidad de Las Américas (UDLA) · Modalidad presencial**

| | |
|---|---|
| **Integrantes** | Brandon Cabrera — Yerko Moscoso — Matías Meneses  |
| **Dashboard Looker Studio** | 🔗 https://datastudio.google.com/reporting/c9b8d53a-9fc4-42ab-a379-f0e84d57b2bc |
| **Informe técnico (PDF)** | [Ver informe técnico (PDF)](informe_tecnico.pdf) |
| **Repositorio base** | Fork de [juliopez/Hadoop](https://github.com/juliopez/Hadoop) — documentación original en [`README_infraestructura.md`](README_infraestructura.md) |

---

## 1. Problema y API

**Problema:** monitorear la actividad del espacio aéreo cercano al Aeropuerto Internacional Arturo Merino Benítez (SCL): cuántas aeronaves operan, en qué fase de vuelo están y qué aerolíneas concentran la actividad.

**API:** [airplanes.live REST API](https://airplanes.live/api-guide) (`/v2/point/{lat}/{lon}/{radio}`), alimentada por receptores ADS-B comunitarios. Entrega en JSON, por cada aeronave: identificador ICAO (`hex`), número de vuelo (`flight`), matrícula, tipo, altitud barométrica o `"ground"`, velocidad sobre tierra, rumbo, tasa vertical y posición. No requiere clave (sin credenciales en el repositorio), está limitada a 1 consulta/segundo y es de uso no comercial. Se consulta un radio de 150 NM alrededor de SCL (-33.393, -70.786).

Alternativa compatible ante una caída: `API_BASE=https://api.adsb.lol/v2` .

**Hubo un bloqueo al usar la 1era API por lo que para este proyecto se uso la segunda alternativa**

## 2. Arquitectura

```
                 AWS EC2 (Ubuntu)
┌──────────────────────────────────────────────────────────────────────────┐
│  Anfitrión (Python 3 + venv)                 Docker (fork juliopez/Hadoop)│
│  ┌────────────────────┐   JSON    ┌──────────────┐                         │
│  │ productor_vuelos.py │─────────▶│ kafka        │ tópico vuelos_scl (3 p.)│
│  │ cada 15 s consulta  │  clave=   └──────┬───────┘                         │
│  │ airplanes.live      │  icao24          │ kafka:9092                      │
│  └─────────▲──────────┘           ┌──────▼──────────────────────────────┐  │
│            │ HTTPS                │ spark-master (Spark 2.4.0)           │  │
│   API airplanes.live              │ 1) vuelos_streaming.py (Structured   │  │
│                                   │    Streaming) → /datos/vuelos/eventos│  │
│  ┌────────────────────┐           │ 2) vuelos_indicadores.py (batch)     │  │
│  │ publicar_sheets.py  │◀── lee ──│    → /datos/vuelos/indicadores       │  │
│  └─────────┬──────────┘  volumen  └──────────────────────────────────────┘  │
│            │             ./proyecto_vuelos/datos ⇄ /datos (persistente)     │
└────────────┼─────────────────────────────────────────────────────────────┘
             ▼ Google Sheets API (cuenta de servicio)
      Google Sheets (pestañas resumen, fases, aerolineas, serie) ──▶ Looker Studio
```

## 3. Indicadores (calculados en Spark)

| # | Indicador | Cálculo en Spark (`vuelos_indicadores.py`) | Visualización |
|---|---|---|---|
| 1 | **Distribución de fases de vuelo** | `fase_vuelo` se deriva en el streaming (en tierra / ascenso ≥ +500 ft/min / descenso ≤ −500 ft/min / crucero ≥ 20.000 ft / nivelado bajo). En batch: `groupBy(fase_vuelo)` → observaciones, aeronaves distintas y % del total | Gráfico circular o de barras |
| 2 | **Actividad por aerolínea** | `codigo_aerolinea` = prefijo OACI del callsign (`LAN`, `SKU`, `JAT`…; `GEN` si no es vuelo comercial). En batch: `countDistinct(icao24)`, `countDistinct(callsign)`, altitud y velocidad promedio en vuelo | Barras por aerolínea |
| + | Resumen y serie temporal | KPI del corte (aeronaves únicas, capturas, % en tierra…) y aeronaves por captura | Tarjetas y serie temporal |

Control de calidad: se descartan mensajes sin identificador o con coordenadas inválidas; se eliminan duplicados por `(icao24, ts_captura)`; el job imprime validaciones (la suma por fase y por aerolínea debe igualar el total de observaciones).

## 4. Estructura del repositorio

```
proyecto_vuelos/
├── productor/            productor_vuelos.py (API → Kafka), requirements.txt
├── spark/                vuelos_streaming.py (Kafka → JSON), vuelos_indicadores.py (JSON → indicadores)
├── publicacion/          publicar_sheets.py (JSON → Google Sheets), requirements.txt
├── scripts/              verificar_entorno, crear_topico, iniciar_streaming, ver_mensajes,
│                         calcular_indicadores, exportar_resultados, ciclo_automatico (.sh)
├── infraestructura/      volumenes_spark_master.md (cambio aplicado en docker-compose.yml)
├── ejemplos_json/        JSON reales producidos por Spark (muestra)
└── datos/                (no versionado) salida persistente montada en /datos
docs/                     informe_tecnico.pdf, img/ (evidencias)
docker-compose.yml        infraestructura del curso + volúmenes /app y /datos en spark-master
```

## 5. Ubicación de los JSON

| Contenido | Dentro de `spark-master` | En la instancia EC2 |
|---|---|---|
| Eventos enriquecidos (streaming) | `/datos/vuelos/eventos/part-*.json` | `proyecto_vuelos/datos/vuelos/eventos/` |
| Checkpoints | `/datos/vuelos/checkpoint_eventos`, `checkpoint_consola` | `proyecto_vuelos/datos/vuelos/` |
| Indicadores | `/datos/vuelos/indicadores/<tabla>_json/part-*.json` (y `_csv`) | `proyecto_vuelos/datos/vuelos/indicadores/` |

`/datos` es un volumen *bind mount*: los archivos permanecen al detener Spark, al detener el contenedor y aun si se recrea. Muestras en [`proyecto_vuelos/ejemplos_json/`](proyecto_vuelos/ejemplos_json/).

## 6. Reproducción

Requisitos: instancia EC2 Ubuntu con Docker y Docker Compose, Python 3 con `venv`, y el fork clonado. Si Docker exige `sudo`, anteponer `DOCKER="sudo docker"` a los scripts.

```bash


# 1. Ir al directorio del proyecto
cd ~/Hadoop

#1.0. crear los topicos (este comando crea el topico "vuelos_scl" con 3 particiones dentro de kafka)
cd ~/Hadoop
./proyecto_vuelos/scripts/crear_topico.sh

#1.0.1 ver la descripción del topico
source proyecto_vuelos/scripts/config.sh && $DOCKER exec "$KAFKA_CONTAINER" bash -lc "$(comando_kafka_topics) --bootstrap-server localhost:9092 --describe --topic $KAFKA_TOPIC"

# 1.1. Crear el entorno virtual en tu carpeta personal
python3 -m venv ~/vuelos-venv

# 1.2. Activar el entorno virtual
source ~/vuelos-venv/bin/activate

# 1.3. Instalar las librerías necesarias (kafka-python, requests, etc.)
pip install -r proyecto_vuelos/productor/requirements.txt -r proyecto_vuelos/publicacion/requirements.txt

# 2. Levantar los contenedores de Zookeeper, Kafka y Spark
docker compose up -d

# 3. Verificar que los contenedores estén corriendo
docker ps --format 'table {{.Names}}\t{{.Status}}'

# 4. Configurar la API alternativa (adsb.lol) como variable de entorno
export API_BASE=https://api.adsb.lol/v2

# 5. Probar conectividad directa a la API en un radio de 150 NM de SCL
curl -s https://api.adsb.lol/v2/point/-33.393/-70.786/150 | head -c 300

# 6. Verificar estado del entorno (Kafka, volúmenes /app y /datos en Spark)
./proyecto_vuelos/scripts/verificar_entorno.sh

# 7. Crear el tópico 'vuelos_scl' en Kafka (si la instancia se reinició limpia)
./proyecto_vuelos/scripts/crear_topico.sh


**Ingesta en tiempo real**

#Terminal A

cd ~/Hadoop

# Inicia el procesamiento en micro-lotes desde Kafka hacia archivos JSON
./proyecto_vuelos/scripts/iniciar_streaming.sh

#Terminal B

cd ~/Hadoop

# Activar el entorno virtual de Python con las librerías de Kafka y requests
source ~/vuelos-venv/bin/activate

# Definir la API alternativa en esta segunda sesión SSH
export API_BASE=https://api.adsb.lol/v2

# Ejecutar 4 capturas cada 15 segundos para demostrar la ingesta en vivo
python proyecto_vuelos/productor/productor_vuelos.py --capturas 4 --intervalo 15

# Inspeccionar 3 mensajes crudos directamente desde el tópico de Kafka (partición, offset, clave y JSON)
./proyecto_vuelos/scripts/ver_mensajes.sh 3

**Persistencia y Cálculo de Indicadores Batch**

# 1. Listar los archivos JSON persistidos en el volumen montado
ls -lh proyecto_vuelos/datos/vuelos/eventos/ | head

# 2. Mostrar 1 registro JSON completo para evidenciar trazabilidad (kafka_particion, kafka_offset)
head -n 1 proyecto_vuelos/datos/vuelos/eventos/part-*.json

# 3. Ejecutar el trabajo Batch en Spark para deduplicar y calcular los indicadores
./proyecto_vuelos/scripts/calcular_indicadores.sh

# 4. Generar el resumen de archivos y muestras JSON en ejemplos_json/
./proyecto_vuelos/scripts/exportar_resultados.sh


**Exportación de CSV para Google Sheets y Looker Studio**

# 1. Crear carpeta de exportación (si no existe) y copiar los 4 CSV generados por Spark
mkdir -p ~/exportacion_vuelos
cp proyecto_vuelos/datos/vuelos/indicadores/resumen_csv/part-*.csv ~/exportacion_vuelos/resumen.csv
cp proyecto_vuelos/datos/vuelos/indicadores/fases_csv/part-*.csv ~/exportacion_vuelos/fases.csv
cp proyecto_vuelos/datos/vuelos/indicadores/aerolineas_csv/part-*.csv ~/exportacion_vuelos/aerolineas.csv
cp proyecto_vuelos/datos/vuelos/indicadores/serie_csv/part-*.csv ~/exportacion_vuelos/serie.csv

# 2. Guardar la marca de tiempo actual del corte
date -u "+%Y-%m-%d %H:%M:%S UTC" > ~/exportacion_vuelos/corte.txt

# 3. Verificar en consola que los CSV tienen los datos nuevos
head -n 5 ~/exportacion_vuelos/*.csv

# 4. Copiar la carpeta al usuario 'ubuntu' para poder descargarla por SCP
cp -r ~/exportacion_vuelos /home/ubuntu/ && chown -R ubuntu:ubuntu /home/ubuntu/exportacion_vuelos

**Descargar los archivos en tu computador**

#Descargar la carpeta actualizada con los 4 CSV desde EC2 a tu PC
scp -i TU_KEY.pem -r ubuntu@IP_publica:/home/ubuntu/exportacion_vuelos .

```

**Publicación manual (alternativa):** importar en Google Sheets (Archivo → Importar) los `part-*.csv` de `proyecto_vuelos/datos/vuelos/indicadores/<tabla>_csv/`, una pestaña por tabla con los mismos nombres.

## 7. Dashboard

Fuente: Google Sheets con las pestañas `resumen`, `fases`, `aerolineas`, `serie`, actualizadas por `publicar_sheets.py`. Visualizaciones: tarjetas KPI (resumen), distribución de fases (indicador 1), actividad por aerolínea (indicador 2) y aeronaves por captura (serie). Looker Studio solo visualiza: todos los valores provienen de Spark.

## 8. Limitaciones

- La cobertura depende de los receptores ADS-B voluntarios; aeronaves sin transpondedor ADS-B o fuera de cobertura no aparecen.
- La fase de vuelo es una clasificación por umbrales, no un dato oficial; el código de aerolínea se infiere del callsign.
- Cada captura es una instantánea REST; el intervalo de 15 s fija la resolución temporal.
- Los indicadores son un corte batch sobre lo acumulado; el dashboard depende de la frescura del conector de Looker Studio.

## 9. Seguridad

No se publican contraseñas, tokens, claves `.pem` ni credenciales de AWS o Google. La clave de la cuenta de servicio se guarda fuera del repositorio y `.gitignore` excluye `datos/` y archivos de credenciales.
