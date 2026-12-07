#!/bin/bash
# Deja la demo lista en 4 terminales que se actualizan en tiempo real:
#   1 productor_sensor  ->  2 filtro_alertas  ->  3 spark_conteo  /  4 spark_ventana
# (consumidor_mongodb corre en segundo plano; ver con ./mongo.sh)
cd "$(dirname "$0")"
D="$PWD"
./iniciar.sh || exit 1
# limpia procesos de una corrida anterior dentro del contenedor
docker exec kafka-app sh -c 'pkill -f "python -u" 2>/dev/null; true'
docker exec -d kafka-app sh -c 'python -u actividad2/consumidor_mongodb.py > /tmp/consumidor_mongodb.log 2>&1'

term() {  # titulo geometria script
  gnome-terminal --title="$1" --geometry="$2" -- bash -c \
    "cd '$D'; echo '== $1 =='; docker exec -it kafka-app python -u $3; echo; echo '[terminado]'; exec bash" &
}
term "1 · productor_sensor (telemetria-bruta)" 100x24+0+0    actividad2/productor_sensor.py
term "2 · filtro_alertas (>30 C)"              100x24+960+0  actividad2/filtro_alertas.py
term "3 · spark_conteo (Spark UI :4045)"       100x24+0+540  actividad3/spark_conteo.py
term "4 · spark_ventana (Spark UI :4046)"      100x24+960+540 actividad3/spark_ventana.py
echo "4 terminales abiertas. Spark tarda ~30-60 s en mostrar la primera tabla."
echo "Spark UI: http://localhost:4045  y  http://localhost:4046"
