#!/bin/bash
# Detiene los procesos de la demo y apaga los contenedores (los datos de Mongo/Kafka se conservan en volumenes).
cd "$(dirname "$0")"
docker exec kafka-app sh -c 'pkill -f "python -u" 2>/dev/null; true' 2>/dev/null
docker compose down
