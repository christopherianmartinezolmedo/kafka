"""Actividad 2 (3/3): lee solo alertas-criticas y las inserta en MongoDB (alertas_temperatura)."""
import json, os
from kafka import KafkaConsumer
from pymongo import MongoClient

BOOT = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
MONGO = os.environ.get("MONGO_URI", "mongodb://localhost:27017")

coleccion = MongoClient(MONGO)["kafka_practica"]["alertas_temperatura"]
consumer = KafkaConsumer("alertas-criticas", bootstrap_servers=[BOOT], group_id="grupo-mongodb",
                         auto_offset_reset="earliest",
                         value_deserializer=lambda m: json.loads(m.decode("utf-8")))

print("🗄️  alertas-criticas -> MongoDB (alertas_temperatura)")
for msg in consumer:
    doc = dict(msg.value)
    coleccion.insert_one(doc)
    doc.pop("_id", None)
    print(f"Insertado: {doc}")
