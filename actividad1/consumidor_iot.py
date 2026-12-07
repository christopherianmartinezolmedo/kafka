"""Actividad 1: lee telemetria-iot, enriquece con ubicacion/responsable/timestamp y guarda en MongoDB."""
import json, os
from datetime import datetime
from kafka import KafkaConsumer
from pymongo import MongoClient

BOOT = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
MONGO = os.environ.get("MONGO_URI", "mongodb://localhost:27017")

sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte",  "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur",    "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas",   "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

coleccion = MongoClient(MONGO)["kafka_practica"]["telemetria_enriquecida"]
consumer = KafkaConsumer("telemetria-iot", bootstrap_servers=[BOOT], group_id="grupo-iot",
                         auto_offset_reset="earliest",
                         value_deserializer=lambda m: json.loads(m.decode("utf-8")))

print("🗄️  Consumidor IoT: enriqueciendo y guardando en MongoDB (telemetria_enriquecida)")
for msg in consumer:
    doc = dict(msg.value)
    doc.update(sensores_info.get(doc["sensor_id"], {"ubicacion": "Desconocida", "responsable": "N/A"}))
    doc["timestamp"] = datetime.now().isoformat(timespec="seconds")
    coleccion.insert_one(doc)
    doc.pop("_id", None)
    print(f"Guardado: {doc}")
