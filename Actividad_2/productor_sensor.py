import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

sensores = ["S-01", "S-02", "S-03", "S-04"]

try:
    while True:
        mensaje = {
            "sensor_id": random.choice(sensores),
            "temperatura": round(random.uniform(15.0, 38.0), 1),
            "timestamp": datetime.now().isoformat(timespec='seconds')
        }
        producer.send('telemetria-bruta', value=mensaje)
        print(f"Bruta -> {mensaje}")
        time.sleep(1)
except KeyboardInterrupt:
    producer.close()