"""Actividad 2 (1/3): publica telemetria bruta en telemetria-bruta cada segundo."""
import json, os, random, time
from datetime import datetime
from kafka import KafkaProducer

BOOT = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
producer = KafkaProducer(bootstrap_servers=[BOOT],
                         value_serializer=lambda v: json.dumps(v).encode("utf-8"))

print("📡 Productor de sensores -> telemetria-bruta")
while True:
    mensaje = {"sensor_id": f"S-{random.randint(1, 4):02d}",
               "temperatura": round(random.uniform(15, 38), 1),
               "timestamp": datetime.now().isoformat(timespec="seconds")}
    producer.send("telemetria-bruta", mensaje)
    print(f"Enviado: {mensaje}")
    time.sleep(1)
