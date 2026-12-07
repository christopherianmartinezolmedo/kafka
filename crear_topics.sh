#!/bin/bash
# Crea los topics de la practica (idempotente). Requiere el broker levantado.
B=kafka-broker-1:29092
t() { docker exec kafka-broker-1 kafka-topics --bootstrap-server $B --create --if-not-exists --topic "$1" --partitions "$2" 2>&1 | grep -v WARNING; }
t votos-eurovision 3     # practica guiada: 3 particiones para consumer groups
t telemetria-iot   1     # actividad 1
t telemetria-bruta 1     # actividad 2
t alertas-criticas 1     # actividad 2 y 3
docker exec kafka-broker-1 kafka-topics --bootstrap-server $B --list
