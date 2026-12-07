#!/bin/bash
# Muestra en vivo las ultimas alertas guardadas en MongoDB (solo temperatura > 30)
watch -n 2 "docker exec kafka-mongodb mongosh --quiet kafka_practica --eval 'print(\"alertas_temperatura:\", db.alertas_temperatura.countDocuments()); print(\"min temperatura:\", db.alertas_temperatura.find().sort({temperatura:1}).limit(1).toArray()[0]?.temperatura); db.alertas_temperatura.find({},{_id:0}).sort({\$natural:-1}).limit(10).forEach(d=>printjson(d))'"
