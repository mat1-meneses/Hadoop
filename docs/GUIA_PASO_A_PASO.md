# Guía paso a paso — Examen final Big Data (modalidad presencial)

Proyecto: **tráfico aéreo en torno a SCL** · API airplanes.live → Kafka → Spark → JSON → Google Sheets → Looker Studio

> **Plazo:** el repositorio debe estar listo antes del **miércoles 2 de diciembre, 11:00**, y ese mismo día presentas en vivo.
> Plan sugerido: **lunes** infraestructura y pipeline (Fases 1 a 5) · **martes** Google, dashboard e informe (Fases 6 a 9) · **miércoles temprano** ensayo y entrega (Fase 10).

Convenciones: los bloques `bash` se ejecutan en la terminal de la instancia EC2 (conectado por SSH), salvo que diga otra cosa. Si `docker ps` te responde *permission denied*, usa `sudo docker ...` y antepón `DOCKER="sudo docker"` a los scripts (ej.: `DOCKER="sudo docker" ./proyecto_vuelos/scripts/crear_topico.sh`).

---

## Fase 1 — Preparar el fork en GitHub (15 min, desde tu PC)

1. Entra a https://github.com/juliopez/Hadoop y presiona **Fork** → crea el fork en tu cuenta. Debe quedar **público**.
2. En tu fork, abre `README.md` → ícono de lápiz → cambia el nombre del archivo a `README_infraestructura.md` → *Commit changes*. (Conservas la documentación original.)
3. Descomprime el ZIP que te entregué. En tu fork: **Add file → Upload files** y arrastra **el contenido** del ZIP: la carpeta `proyecto_vuelos/`, la carpeta `docs/` y el archivo `README.md`. *Commit changes*.
   - Si GitHub no acepta carpetas vacías, no importa: se crean solas después.
4. Edita `docker-compose.yml` en GitHub (lápiz). Busca el servicio `spark-master:` y agrega dentro de él (a la misma sangría que `image:`):
   ```yaml
       volumes:
         - ./proyecto_vuelos/spark:/app:ro
         - ./proyecto_vuelos/datos:/datos
   ```
   Si `spark-master` ya tenía `volumes:`, solo agrega las dos líneas con guion. **No cambies nada más.** Detalle en `proyecto_vuelos/infraestructura/volumenes_spark_master.md`.
5. Edita `README.md` y completa la fila **Integrantes** (y agrega compañeros si son equipo).

✅ Evidencia para el criterio 1: fork público con los cambios de configuración versionados.

---

## Fase 2 — Instancia AWS EC2 y Docker (40–60 min)

### 2.1 Instancia
- **Si ya tienes la instancia de clases con la infraestructura funcionando**, úsala: haz `git clone` de tu fork en ella (paso 2.3) y salta la instalación.
- Si creas una nueva: **Ubuntu Server 22.04 o 24.04**, tipo **t3.large** como mínimo (8 GB RAM; mejor **t3.xlarge**), disco **30 GB**, *security group* con el puerto **22** abierto solo para tu IP. Descarga la llave `.pem`.
- Conéctate: `ssh -i tu-llave.pem ubuntu@IP_PUBLICA`
- Si usas AWS Academy (Learner Lab), la sesión se apaga sola tras unas horas: anota que el día de la presentación debes iniciar el lab con tiempo.

### 2.2 Software base (instancia nueva)
```bash
sudo apt-get update
sudo apt-get install -y docker.io docker-compose-v2 git python3-venv curl
sudo usermod -aG docker $USER      # luego: exit y vuelve a entrar por SSH
docker --version && docker compose version
```

### 2.3 Clonar tu fork y levantar la infraestructura
```bash
cd ~
git clone https://github.com/TU_USUARIO/Hadoop.git
cd ~/Hadoop
mkdir -p proyecto_vuelos/datos
chmod +x proyecto_vuelos/scripts/*.sh
docker compose config --services     # lista los servicios disponibles
```
El stack completo es pesado (Hue, NiFi, StreamSets, Zeppelin…). Para el examen basta con Kafka y Spark. Levanta solo esos servicios **usando los nombres que mostró el comando anterior**, por ejemplo:
```bash
docker compose up -d zookeeper kafka spark-master spark-worker
docker ps --format 'table {{.Names}}\t{{.Status}}'
```
> Si el compose no permite iniciarlos por separado o hay dependencias, usa `docker compose up -d` (todo).

### 2.4 Verificar
```bash
./proyecto_vuelos/scripts/verificar_entorno.sh
```
Debes ver: contenedores `kafka` y `spark-master` arriba, versión Spark 2.4.0, `kafka` resuelve desde Spark, `/app` y `/datos` montados, y **"Aeronaves en 150 NM de SCL: N"** (prueba de que la API responde desde AWS).
- Si la API no responde: `export API_BASE=https://api.adsb.lol/v2` y prueba de nuevo con `curl -s https://api.adsb.lol/v2/point/-33.393/-70.786/150 | head -c 300`.
- Si `/app` o `/datos` no aparecen: revisa la sangría del paso 1.4 y ejecuta `docker compose up -d spark-master`.

📸 Captura: `docker ps` y la salida de `verificar_entorno.sh`.

---

## Fase 3 — Kafka y productor (20 min)

```bash
cd ~/Hadoop
./proyecto_vuelos/scripts/crear_topico.sh          # tópico vuelos_scl, 3 particiones

python3 -m venv ~/vuelos-venv
source ~/vuelos-venv/bin/activate
pip install -r proyecto_vuelos/productor/requirements.txt -r proyecto_vuelos/publicacion/requirements.txt

python proyecto_vuelos/productor/productor_vuelos.py --capturas 2 --intervalo 15
./proyecto_vuelos/scripts/ver_mensajes.sh 5
```
Resultado esperado del productor: líneas como
`[captura 1 | 23:10:05 UTC | id=…] aeronaves API=48 publicadas=46 descartadas=2 | ej: particion=1 offset=0`.
`ver_mensajes.sh` muestra partición, offset, clave (`icao24`) y el JSON.

- **Error `KafkaTimeoutError` o `NoBrokersAvailable`:** el broker anuncia una dirección que el anfitrión no alcanza (el compose fija `KAFKA_ADVERTISED_HOST_NAME: 172.27.1.16`). Prueba `export KAFKA_BOOTSTRAP_HOST=172.27.1.16:9092`. Revisa con `docker port kafka` y la sección 3 de la Guía 0 de Kafka.
- **Error `No module named kafka.vendor.six`:** `pip install -U "kafka-python>=2.1"`.

📸 Captura: salida del productor y de `ver_mensajes.sh`.

---

## Fase 4 — Spark Structured Streaming → JSON (30 min)

Abre **dos terminales SSH**.

**Terminal A** (Spark queda corriendo):
```bash
cd ~/Hadoop
./proyecto_vuelos/scripts/iniciar_streaming.sh
```
La primera vez descarga el conector Kafka (1–2 min; queda en caché en `datos/.ivy2`). Verás `Streaming iniciado…` y luego tablas `Batch: 0`, `Batch: 1`… con vuelo, aerolínea, fase, altitud, distancia a SCL, partición y offset.

**Terminal B** (productor durante unos 20–30 minutos para acumular datos):
```bash
cd ~/Hadoop && source ~/vuelos-venv/bin/activate
python proyecto_vuelos/productor/productor_vuelos.py --intervalo 15
```
Déjalo correr y luego detenlo con **Ctrl+C**. Detén también Spark (Terminal A) con **Ctrl+C**.

**Comprobar persistencia** (criterio 4):
```bash
./proyecto_vuelos/scripts/exportar_resultados.sh   # lista archivos y crea ejemplos_json/
head -n 2 proyecto_vuelos/datos/vuelos/eventos/part-*.json | head -n 4
docker restart spark-master && sleep 10
ls proyecto_vuelos/datos/vuelos/eventos | head      # siguen ahí tras reiniciar
```
📸 Capturas: micro-lotes en consola, archivos `part-*.json`, y los archivos que siguen ahí después del reinicio.

> Con el mismo checkpoint, si vuelves a iniciar el streaming, Spark continúa desde el último offset procesado (no relee todo). Es un buen punto para explicar en la presentación.

---

## Fase 5 — Indicadores en Spark (10 min)

```bash
./proyecto_vuelos/scripts/calcular_indicadores.sh
./proyecto_vuelos/scripts/exportar_resultados.sh
```
Revisa en la salida: RESUMEN, **INDICADOR 1: FASES DE VUELO**, **INDICADOR 2: ACTIVIDAD POR AEROLÍNEA**, serie, y las líneas `VALIDACION … -> OK`. Anota los valores: los usarás para la verificación final y el informe.

📸 Captura de toda la salida (sobre todo los dos indicadores y las validaciones OK).

---

## Fase 6 — Google Sheets y automatización (40 min)

Usa una **cuenta Gmail personal** (las cuentas institucionales a veces bloquean la creación de claves).

### 6.1 Cuenta de servicio (una vez)
1. https://console.cloud.google.com → selector de proyectos → **Proyecto nuevo** → `bigdata-vuelos`.
2. **APIs y servicios → Biblioteca** → busca **Google Sheets API** → **Habilitar**.
3. **IAM y administración → Cuentas de servicio → Crear cuenta de servicio** → nombre `publicador-sheets` → *Listo* (no necesita roles).
4. Entra a la cuenta creada → pestaña **Claves → Agregar clave → Crear clave nueva → JSON**. Se descarga un archivo `.json`. **Nunca lo subas a GitHub.**
5. Copia el correo de la cuenta de servicio (termina en `@bigdata-vuelos.iam.gserviceaccount.com`).

### 6.2 Hoja de cálculo
1. Crea una hoja en https://sheets.google.com llamada `Vuelos_SCL_Kafka_Spark`.
2. **Compartir** → pega el correo de la cuenta de servicio → rol **Editor** → Enviar.
3. Copia el **ID** de la URL: `https://docs.google.com/spreadsheets/d/`**`ESTE_ES_EL_ID`**`/edit`.

### 6.3 Llevar la clave a EC2 (desde tu PC)
```bash
ssh -i tu-llave.pem ubuntu@IP_PUBLICA "mkdir -p ~/credenciales"
scp -i tu-llave.pem ruta/al/archivo-descargado.json ubuntu@IP_PUBLICA:~/credenciales/sheets-sa.json
```

### 6.4 Publicar (en EC2)
```bash
cd ~/Hadoop && source ~/vuelos-venv/bin/activate
export SHEET_ID="ESTE_ES_EL_ID"
export GOOGLE_CREDENCIALES="$HOME/credenciales/sheets-sa.json"
python proyecto_vuelos/publicacion/publicar_sheets.py
```
Se crean y llenan las pestañas `resumen`, `fases`, `aerolineas` y `serie`. Puedes borrar la pestaña vacía `Hoja 1`.

**Automatización (los 4 puntos extra del criterio 5):**
```bash
./proyecto_vuelos/scripts/ciclo_automatico.sh 120
```
Cada 120 s recalcula los indicadores con Spark y los transfiere a Sheets sin intervención. Para demostrarlo, deja corriendo el productor y el streaming en otras terminales: verás cambiar los valores en Sheets y luego en Looker.

> **Plan B manual (16 pts asegurados):** en Sheets, *Archivo → Importar → Subir* cada `part-*.csv` de `proyecto_vuelos/datos/vuelos/indicadores/<tabla>_csv/` (descárgalos con `scp`), en una pestaña con el nombre de la tabla.

📸 Captura de las pestañas de Sheets y de la terminal publicando.

---

## Fase 7 — Dashboard en Looker Studio (40 min)

1. https://lookerstudio.google.com → **Crear → Informe** → conector **Google Sheets** → `Vuelos_SCL_Kafka_Spark` → pestaña `resumen` → *Usar la primera fila como encabezados* → **Agregar**.
2. **Recurso → Gestionar fuentes de datos añadidas → Añadir fuente**: repite para `fases`, `aerolineas` y `serie`.
3. En cada fuente revisa los tipos (*Editar*): los números deben ser **Número**; en `serie`, cambia `fecha_hora_chile` a **Fecha y hora**. Frescura de datos: elige el valor mínimo disponible.
4. Visualizaciones (2–3 exigidas; estas cuatro cubren los dos indicadores):
   - **Tarjetas de resultados** (fuente `resumen`): `aeronaves_unicas`, `capturas`, `pct_obs_en_tierra`, `altitud_media_vuelo_ft`.
   - **Indicador 1 · Gráfico circular** (fuente `fases`): dimensión `fase_vuelo`, métrica `observaciones` (o `porcentaje_observaciones`).
   - **Indicador 2 · Gráfico de barras** (fuente `aerolineas`): dimensión `aerolinea`, métrica `aeronaves_distintas`, orden descendente, 10 barras.
   - **Serie temporal** (fuente `serie`): dimensión `fecha_hora_chile`, métrica `aeronaves` (opcional: `en_vuelo`, `en_tierra`).
5. Agrega un título y un cuadro de texto: *«Fuente: airplanes.live (ADS-B). Procesamiento: Apache Kafka + Apache Spark en AWS EC2. Indicadores calculados en Spark; Looker Studio solo visualiza.»*, y una tarjeta con `fin_corte_chile`.
6. **Compartir → Gestionar acceso → "Cualquier persona con el enlace puede ver"**. Copia el enlace y pégalo en `README.md` (fila *Dashboard*). Ábrelo en una ventana de incógnito para confirmar que se ve sin iniciar sesión.

> Para ver un cambio de inmediato durante la demo: en modo edición, menú **⋮ → Actualizar datos**.

📸 Captura del dashboard completo.

---

## Fase 8 — Completar el repositorio (20 min)

1. Guarda tus capturas en `docs/img/` (súbelas por la web de GitHub: *Add file → Upload files*).
2. Sube los JSON de muestra que creó `exportar_resultados.sh` (están en `~/Hadoop/proyecto_vuelos/ejemplos_json/`). Opciones:
   - Desde EC2 con git: crea un *token* en GitHub (*Settings → Developer settings → Personal access tokens → Fine-grained*, solo tu repo `Hadoop`, permiso *Contents: Read and write*), y luego:
     ```bash
     cd ~/Hadoop
     git add proyecto_vuelos/ejemplos_json
     git -c user.name="Brandon Cabrera" -c user.email="tu_correo" commit -m "Ejemplos JSON producidos por Spark"
     git push      # usuario: tu usuario de GitHub; contraseña: pega el token
     ```
   - O descárgalos con `scp` a tu PC y súbelos por la web.
3. Revisa que **no** se subió ninguna credencial: busca en el repo `private_key` y `.pem`; no debe aparecer nada.
4. Completa en `README.md` el enlace del dashboard e integrantes.

---

## Fase 9 — Informe técnico PDF (máx. 8 páginas)

El borrador está en `docs/informe_tecnico_borrador.md`, con la estructura exigida (6.1–6.6). Reemplaza cada `[COMPLETAR]` con tus valores reales (Fases 4–7), inserta 2–3 capturas clave y expórtalo a PDF como **`docs/informe_tecnico.pdf`**. Sube el PDF al repo. Distribución de puntos: arquitectura (2), ingesta/procesamiento/indicadores (1,5), validación y limitaciones (1), claridad (0,5).

---

## Fase 10 — Día de la presentación (miércoles)

### Antes de clases (≥ 45 min antes)
- [ ] Repositorio completo y URL del fork **entregada en Blackboard antes de las 11:00**.
- [ ] Iniciar la instancia (y el Learner Lab si aplica). La IP pública puede cambiar al reiniciar.
- [ ] `docker compose up -d …` y `verificar_entorno.sh`.
- [ ] Dejar corriendo streaming + productor unos 20 minutos antes, para que haya datos frescos.
- [ ] Abrir pestañas: dashboard (incógnito), Google Sheets, fork en GitHub.
- [ ] Tener las capturas a mano por si falla la red.

### Guion de 10 minutos (con comandos)
| Tramo | Tiempo | Qué mostrar |
|---|---|---|
| Infraestructura | 2 min | Consola EC2 (instancia), `docker ps`, `verificar_entorno.sh`, `docker-compose.yml` con volúmenes en el fork |
| API, Kafka y Spark | 3 min | Terminal A: `iniciar_streaming.sh` con micro-lotes · Terminal B: `productor_vuelos.py --capturas 4` publicando con partición/offset · `ver_mensajes.sh 3` · `calcular_indicadores.sh` con los **dos indicadores** y validaciones OK. Muestra en el código dónde se calcula cada indicador (`vuelos_indicadores.py`) |
| JSON | 2 min | Detener Spark (Ctrl+C) y listar `proyecto_vuelos/datos/vuelos/eventos/part-*.json`; `head -n 1` de un evento (campos `kafka_particion`/`kafka_offset` = trazabilidad); JSON de `indicadores/fases_json`; explicar el volumen `/datos` |
| Sheets y Looker | 2 min | `publicar_sheets.py` (o `ciclo_automatico.sh`), pestañas actualizadas, dashboard con 3–4 gráficos; *Actualizar datos* |
| Verificación final | 1 min | Un mismo valor (ej. aeronaves únicas y % de "Crucero") en consola Spark = JSON = Sheets = Looker. Limitación: cobertura ADS-B voluntaria y fase inferida por umbrales |

### Contingencias
| Problema | Acción |
|---|---|
| airplanes.live no responde | `export API_BASE=https://api.adsb.lol/v2` y reinicia el productor |
| Pocas aeronaves (noche) | Normal en la madrugada; el radio 150 NM incluye sobrevuelos. Puedes subir a `RADIO_NM=250` |
| El streaming no muestra filas | ¿El productor publica? ¿Mismo tópico? `ver_mensajes.sh` |
| Sheets da error 403 | La hoja no está compartida como Editor con la cuenta de servicio |
| Looker no cambia | *Actualizar datos*; la frescura del conector tiene latencia |
| Se cae la red | Mostrar capturas de `docs/img/` y explicar con el código |

---

## Preguntas que te pueden hacer (y respuesta corta)
- **¿Por qué Kafka y no llamar la API directo desde Spark?** Kafka desacopla la captura del procesamiento, conserva los eventos (se pueden reprocesar) y permite varios consumidores.
- **¿Por qué la clave del mensaje es `icao24`?** Todos los mensajes de una misma aeronave van a la misma partición y se mantiene su orden.
- **¿Qué guarda el checkpoint?** Los offsets procesados por cada consulta; al reiniciar, Spark continúa desde ahí. No elimina duplicados de negocio.
- **¿Cómo tratan los duplicados?** En batch con `dropDuplicates(["icao24","ts_captura"])`: una aeronave no puede aparecer dos veces en la misma captura.
- **¿Dónde se calcula cada indicador?** En `vuelos_indicadores.py` con `groupBy`/`countDistinct`/`avg`; Looker solo dibuja lo que llega desde Spark.
- **¿Por qué streaming + batch?** El streaming captura y enriquece continuamente (NRT); el batch calcula indicadores consistentes sobre un corte completo, con deduplicación.
- **¿Por qué la API no es en tiempo real puro?** Cada consulta REST es una instantánea; el productor la convierte en flujo al repetirla cada 15 s.
