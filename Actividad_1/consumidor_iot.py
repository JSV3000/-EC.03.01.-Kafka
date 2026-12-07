import json
from datetime import datetime
from kafka import KafkaConsumer
from pymongo import MongoClient

sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"}
}

mongo_client = MongoClient("mongodb://localhost:27017/")
db = mongo_client["iot_db"]
coleccion = db["telemetria_enriquecida"]

consumer = KafkaConsumer(
    'telemetria-iot',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-enriquecimiento',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

try:
    for mensaje in consumer:
        datos = mensaje.value
        meta = sensores_info.get(datos["sensor_id"], {})
        documento = {
            "sensor_id": datos["sensor_id"],
            "temperatura": datos["temperatura"],
            "ubicacion": meta.get("ubicacion", "Desconocida"),
            "responsable": meta.get("responsable", "Sin asignar"),
            "timestamp": datetime.now().isoformat(timespec='seconds')
        }
        coleccion.insert_one(documento)
        print(f"Guardado: {documento}")
except KeyboardInterrupt:
    consumer.close()
    mongo_client.close()