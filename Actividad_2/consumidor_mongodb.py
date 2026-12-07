import json
from kafka import KafkaConsumer
from pymongo import MongoClient

mongo_client = MongoClient("mongodb://localhost:27017/")
db = mongo_client["iot_db"]
coleccion = db["alertas_temperatura"]

consumer = KafkaConsumer(
    'alertas-criticas',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-mongo-alertas',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

try:
    for mensaje in consumer:
        datos = mensaje.value
        coleccion.insert_one(datos)
        print(f"Alerta guardada en MongoDB -> {datos}")
except KeyboardInterrupt:
    consumer.close()
    mongo_client.close()