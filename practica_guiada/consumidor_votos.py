"""Practica guiada: Centro de escrutinio. Varios procesos con el mismo group_id se reparten las particiones."""
import json, os
from kafka import KafkaConsumer

BOOT = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
consumer = KafkaConsumer(
    "votos-eurovision",
    bootstrap_servers=[BOOT],
    group_id="grupo-escrutinio",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    key_deserializer=lambda k: k.decode("utf-8") if k else None)

print("📊 Centro de Escrutinio iniciado. Esperando votos...")
for mensaje in consumer:
    print(f"Recibido Voto #{mensaje.value['id_voto']} en [Partición {mensaje.partition}] "
          f"- Key: {mensaje.key} -> {mensaje.value['candidato']}")
