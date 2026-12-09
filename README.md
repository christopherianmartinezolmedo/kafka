# Práctica Kafka: consumer groups, pipeline de topics y Spark Structured Streaming

Manejo Masivo de Datos (UPQ) · Christopher Ian Martínez Olmedo · IDIA 222 · Prof. Javier Moya Moya

Kafka en modo **KRaft** (sin Zookeeper) + MongoDB + PySpark, todo en Docker.

## Qué hace cada script

| Carpeta | Script | Qué hace |
|---|---|---|
| `practica_guiada/` | `productor_votos.py` | Envía votos al topic `votos-eurovision` (3 particiones) usando el usuario como **key** |
| | `consumidor_votos.py` | Consumer group `grupo-escrutinio`: cada instancia lee una partición (rebalanceo al caer una) |
| `actividad1/` | `productor_iot.py` | Cada 2 s publica `{sensor_id, temperatura}` en `telemetria-iot` |
| | `consumidor_iot.py` | Enriquece con `ubicacion`, `responsable` y `timestamp` y guarda en MongoDB (`telemetria_enriquecida`) |
| `actividad2/` | `productor_sensor.py` | Cada 1 s publica telemetría bruta en `telemetria-bruta` |
| | `filtro_alertas.py` | Consume `telemetria-bruta` y re-publica en `alertas-criticas` solo si temperatura > 30 ºC |
| | `consumidor_mongodb.py` | Lee `alertas-criticas` e inserta en MongoDB (`alertas_temperatura`) |
| `actividad3/` | `spark_conteo.py` | Spark Structured Streaming: alertas por sensor (`complete`, cada 5 s). UI en `:4045` |
| | `spark_ventana.py` | Temperatura media por sensor en ventana de 30 s cada 10 s, watermark 30 s (`update`). UI en `:4046` |

## Cómo ejecutarlo

```bash
./iniciar.sh        # Kafka + MongoDB + contenedor app, y crea los topics
./presentar.sh      # abre 4 terminales en vivo: productor -> filtro -> spark_conteo / spark_ventana
./mongo.sh          # (opcional) ver en vivo las alertas guardadas en MongoDB
./detener.sh        # apaga todo
```

Cada script también puede ejecutarse a mano dentro del contenedor:

```bash
docker exec -it kafka-app python -u actividad2/productor_sensor.py
```

Los scripts leen `KAFKA_BOOTSTRAP` (por defecto `localhost:9092`) y `MONGO_URI` (por defecto `mongodb://localhost:27017`);
dentro del contenedor se configuran solos. Desde tu máquina, Kafka está en `localhost:9092`.

### Práctica guiada (consumer groups)
```bash
# 3 terminales con consumidores y una cuarta con el productor
docker exec -it kafka-app python -u practica_guiada/consumidor_votos.py    # x3
docker exec -it kafka-app python -u practica_guiada/productor_votos.py
```
Cierra un consumidor con `Ctrl+C` y observa el rebalanceo: otro absorbe su partición sin perder `id_voto`.

### Actividad 3
Spark lee con `startingOffsets=latest` (solo alertas nuevas). Para incluir las ya guardadas:
`docker exec -e STARTING_OFFSETS=earliest -it kafka-app python -u actividad3/spark_conteo.py`.
El conector `spark-sql-kafka` (versión acorde a PySpark, ver `sparkpkg.py`) ya viene precargado en la imagen.

## Preparar la presentación
1. `./presentar.sh` levanta todo y abre 4 terminales en vivo. **Spark tarda 1-3 min** en mostrar su primera tabla (arranque de la JVM); conviene lanzarlo con tiempo.
2. Acomoda las ventanas con Super + flechas (GNOME ignora la posición pedida).
3. Spark UI: http://localhost:4045 (conteo) y http://localhost:4046 (ventana). `./mongo.sh` muestra las alertas guardadas.
4. Al terminar: `./detener.sh`.

El conector de Kafka para Spark viene precargado en la imagen, así que la demo no necesita internet una vez construida.

## Imagen Docker y entorno
Por defecto `docker compose build` parte de `python:3.11-slim` e instala Java y PySpark desde PyPI.
Si ya tienes una imagen con PySpark y Java, úsala para no descargarlo de nuevo:

```bash
echo "SPARK_BASE=mi-imagen-con-pyspark" > .env     # .env no se sube al repositorio
```

## Reporte
`reporte/` contiene la fuente LaTeX (`main.tex`), `gen_tex.py` (arma el reporte con las salidas de `capturas/`) y
`capturar.sh` (ejecuta todo y regenera `capturas/`). El PDF final no se versiona (`*.pdf` en `.gitignore`).

## Puertos
`9092` Kafka · `27017` MongoDB · `4045` Spark UI (conteo) · `4046` Spark UI (ventana)
