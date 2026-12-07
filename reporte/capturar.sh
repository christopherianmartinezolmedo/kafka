#!/bin/bash
# Ejecuta cada actividad de verdad y guarda las salidas de consola en capturas/*.txt (evidencia del reporte).
cd "$(dirname "$0")/.."
mkdir -p capturas; rm -f capturas/*.txt
X="docker exec kafka-app"
run() { # segundos archivo script...   (corre el script con timeout y guarda lo que imprime)
  local s=$1 f=$2; shift 2
  $X timeout -s INT $s python -u "$@" > capturas/$f.txt 2>&1
}
mongo() { docker exec kafka-mongodb mongosh --quiet kafka_practica --eval "$1"; }
limpia() { docker exec kafka-app sh -c 'pkill -f "python -u" 2>/dev/null; true'; }

echo "== Practica guiada: consumer groups (3 consumidores + productor)"
limpia
docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:29092 --delete --topic votos-eurovision >/dev/null 2>&1
sleep 2; ./crear_topics.sh >/dev/null
docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:29092 --describe --topic votos-eurovision > capturas/guiada_topic.txt 2>&1
for n in 1 2 3; do run 50 guiada_consumidor$n practica_guiada/consumidor_votos.py & done
sleep 12
run 24 guiada_productor practica_guiada/productor_votos.py
wait
echo "== Actividad 1"
limpia
mongo 'db.telemetria_enriquecida.drop()' >/dev/null
run 40 act1_consumidor actividad1/consumidor_iot.py &
sleep 4
run 34 act1_productor actividad1/productor_iot.py
wait
mongo 'print("Documentos:", db.telemetria_enriquecida.countDocuments()); db.telemetria_enriquecida.find({},{_id:0}).limit(12).forEach(d=>printjson(d))' > capturas/act1_mongo.txt

echo "== Actividad 2 + 3 (pipeline completo con Spark)"
limpia
mongo 'db.alertas_temperatura.drop()' >/dev/null
run 125 act2_consumidor_mongodb actividad2/consumidor_mongodb.py &
run 125 act2_filtro actividad2/filtro_alertas.py &
run 125 act3_conteo actividad3/spark_conteo.py &
run 125 act3_ventana actividad3/spark_ventana.py &
sleep 45   # Spark tarda en arrancar
run 70 act2_productor actividad2/productor_sensor.py
wait
mongo 'print("Documentos en alertas_temperatura:", db.alertas_temperatura.countDocuments()); print("Temperatura minima:", db.alertas_temperatura.find().sort({temperatura:1}).limit(1).toArray()[0].temperatura); print("Registros con temperatura <= 30:", db.alertas_temperatura.countDocuments({temperatura:{$lte:30}})); db.alertas_temperatura.find({},{_id:0}).limit(12).forEach(d=>printjson(d))' > capturas/act2_mongo.txt
echo "Capturas en $PWD/capturas"; ls -la capturas
