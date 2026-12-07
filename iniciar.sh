#!/bin/bash
# Levanta Kafka (KRaft) + MongoDB + contenedor de apps y crea los topics.
cd "$(dirname "$0")"
docker compose up -d --build
./crear_topics.sh
echo "Listo. Presentar: ./presentar.sh   |   Apagar: ./detener.sh"
