"""Actividad 2 (2/3): consumidor + productor. Re-publica en alertas-criticas solo temperatura > 30 ºC."""
import json, os
from kafka import KafkaConsumer, KafkaProducer

BOOT = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
UMBRAL = 30

consumer = KafkaConsumer("telemetria-bruta", bootstrap_servers=[BOOT], group_id="grupo-filtro",
                         auto_offset_reset="latest",
                         value_deserializer=lambda m: json.loads(m.decode("utf-8")))
producer = KafkaProducer(bootstrap_servers=[BOOT],
                         value_serializer=lambda v: json.dumps(v).encode("utf-8"))

print(f"🔎 Filtro: telemetria-bruta -> alertas-criticas (temperatura > {UMBRAL} ºC)")
for msg in consumer:
    dato = msg.value
    if dato["temperatura"] > UMBRAL:
        producer.send("alertas-criticas", dato)
        print(f"🚨 ALERTA  {dato}")
    else:
        print(f"   descartado {dato['sensor_id']} {dato['temperatura']} ºC")
