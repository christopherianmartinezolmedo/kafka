"""Practica guiada: App de votacion. Envia votos con KEY = usuario (misma partición => orden garantizado)."""
import json, os, random, time
from kafka import KafkaProducer

BOOT = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
producer = KafkaProducer(
    bootstrap_servers=[BOOT],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"))

candidatos = ["Alice", "Bob", "Charlie", "Diana"]
print("📱 App de Votación iniciada. Enviando votos...")
for i in range(1, 1000):
    id_usuario = f"usuario-{random.randint(1, 5)}"
    mensaje = {"id_voto": i, "candidato": random.choice(candidatos), "origen": "App iOS"}
    producer.send("votos-eurovision", key=id_usuario, value=mensaje)
    print(f"Enviado {id_usuario}: {mensaje}")
    time.sleep(1)
producer.close()
