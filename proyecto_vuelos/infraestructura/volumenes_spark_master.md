# Cambio en `docker-compose.yml`: volúmenes de `spark-master`

Para que los JSON generados por Spark **sobrevivan** a la detención del proceso,
del contenedor e incluso a su recreación, se montan dos carpetas del fork dentro
de `spark-master`.

Dentro del servicio `spark-master` del `docker-compose.yml` (en la raíz del fork),
agregar la clave `volumes` (o sumar estas dos líneas si ya existe):

```yaml
  spark-master:
    # ... (imagen, puertos, entorno y red: NO cambiar nada de lo existente)
    volumes:
      - ./proyecto_vuelos/spark:/app:ro      # código Spark (solo lectura)
      - ./proyecto_vuelos/datos:/datos       # resultados JSON persistentes
```

Aplicar el cambio recreando **solo** ese servicio:

```bash
mkdir -p proyecto_vuelos/datos
docker compose up -d spark-master     # o: docker-compose up -d spark-master
docker exec spark-master ls -d /app /datos
```

| Ruta en el contenedor | Ruta en EC2 (anfitrión) | Contenido |
|---|---|---|
| `/app` | `proyecto_vuelos/spark/` | `vuelos_streaming.py`, `vuelos_indicadores.py` |
| `/datos/vuelos/eventos/` | `proyecto_vuelos/datos/vuelos/eventos/` | JSON por observación (streaming) |
| `/datos/vuelos/checkpoint_*` | `proyecto_vuelos/datos/vuelos/checkpoint_*` | offsets procesados por Spark |
| `/datos/vuelos/indicadores/` | `proyecto_vuelos/datos/vuelos/indicadores/` | JSON/CSV de indicadores |
| `/datos/.ivy2` | `proyecto_vuelos/datos/.ivy2` | caché del conector Kafka (evita re-descargarlo) |

**Opción B (sin modificar el compose):** si no se quiere recrear el contenedor,
los scripts detectan que no existen `/app` ni `/datos`, copian el código a
`/tmp/app` y escriben en `/tmp/datos/vuelos`. Esos datos se conservan al detener
Spark y al detener/reiniciar el contenedor, pero se pierden si el contenedor se
recrea; se extraen con `scripts/exportar_resultados.sh` (usa `docker cp`).
