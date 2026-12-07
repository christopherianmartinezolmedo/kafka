"""Actividad 1: sensores IoT. Solo envia lo minimo (id + temperatura bruta) al topic telemetria-iot cada 2 s."""
import json, os, random, time
from kafka import KafkaProducer

BOOT = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
producer = KafkaProducer(bootstrap_servers=[BOOT],
                         value_serializer=lambda v: json.dumps(v).encode("utf-8"))

print("🌡️  Productor IoT iniciado (topic telemetria-iot)")
while True:
    mensaje = {"sensor_id": f"S-{random.randint(1, 4):02d}",
               "temperatura": round(random.uniform(15, 38), 1)}
    producer.send("telemetria-iot", mensaje)
    print(f"Enviado: {mensaje}")
    time.sleep(2)
