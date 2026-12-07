# EC 03.01 - Apache Kafka, MongoDB y Spark Structured Streaming

Este repositorio contiene los scripts desarrollados para las prácticas de transmisión de eventos en tiempo real utilizando **Apache Kafka (modo KRaft)**, **Python**, **MongoDB** y **PySpark Structured Streaming**.

---

## Requisitos previos

* Docker y Docker Compose (para levantar Kafka y MongoDB).
* Python 3.x con las librerías necesarias:
  ```bash
  pip install kafka-python-ng pymongo pyspark
  ```
* Apache Spark (configurado para ejecutarse con `spark-submit`).

---

## Configuración inicial

1. Levantar los contenedores de Kafka y MongoDB:
   ```bash
   docker compose up -d
   ```

2. Crear los topics necesarios en Kafka:
   ```bash
   docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-iot
   docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-bruta
   docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic alertas-criticas
   ```

---

## Estructura y descripción de scripts

### Actividad 1: Enriquecimiento de Datos en Vuelo
Simula una red de 4 sensores IoT (`S-01` a `S-04`) que envían lecturas mínimas de temperatura, las cuales son enriquecidas con metadatos antes de almacenarse en MongoDB.

* **`productor_iot.py`**: Genera y publica cada 2 segundos un mensaje JSON con `sensor_id` y `temperatura` ($15\,^\circ\text{C}$ a $38\,^\circ\text{C}$) en el topic `telemetria-iot`.
* **`consumidor_iot.py`**: Consume los mensajes de `telemetria-iot`, añade `ubicacion`, `responsable` y `timestamp` de recepción, y guarda el documento resultante en la colección `telemetria_enriquecida` de MongoDB.

### Actividad 2: Pipeline de Dos Topics
Implementa una arquitectura desacoplada en tres etapas para filtrar únicamente las alertas críticas de temperatura ($> 30\,^\circ\text{C}$).

* **`productor_sensor.py`**: Envía lecturas continuas (`sensor_id`, `temperatura`, `timestamp`) cada segundo al topic `telemetria-bruta`.
* **`filtro_alertas.py`**: Actúa simultáneamente como consumidor de `telemetria-bruta` y productor hacia `alertas-criticas`, reenviando solo los registros cuya temperatura supera los $30\,^\circ\text{C}$.
* **`consumidor_mongodb.py`**: Escucha exclusivamente el topic `alertas-criticas` e inserta cada alerta recibida en la colección `alertas_temperatura` de MongoDB.

### Actividad 3: Análisis con Spark Structured Streaming
Conecta Apache Spark en tiempo real al topic `alertas-criticas` (requiere mantener en ejecución `productor_sensor.py` y `filtro_alertas.py`).

* **`spark_conteo.py`**: Lee el flujo de alertas y calcula en tiempo real el conteo acumulado de alertas por `sensor_id`, imprimiendo la tabla en consola cada 5 segundos.
* **`spark_ventana.py`**: Calcula la temperatura media (`temp_media`) por sensor utilizando ventanas deslizantes de 30 segundos con desplazamiento cada 10 segundos y un watermark de 30 segundos basado en el `timestamp` del evento.

**Ejecución de los scripts de Spark:**
```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 spark_conteo.py
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 spark_ventana.py
```
*(Nota: Ajusta la versión de Scala y Spark en el paquete conector según la versión instalada en tu entorno).*