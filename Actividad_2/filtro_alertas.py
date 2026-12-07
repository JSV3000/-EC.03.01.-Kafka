import json
from kafka import KafkaConsumer, KafkaProducer

consumer = KafkaConsumer(
    'telemetria-bruta',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-filtro-alertas',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

try:
    for mensaje in consumer:
        datos = mensaje.value
        if datos["temperatura"] > 30:
            producer.send('alertas-criticas', value=datos)
            print(f"Alerta reenviada -> {datos}")
except KeyboardInterrupt:
    consumer.close()
    producer.close()