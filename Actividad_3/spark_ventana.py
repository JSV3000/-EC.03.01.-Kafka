from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, from_json, round as spark_round, to_timestamp, window
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

spark = SparkSession.builder \
    .appName("VentanaAlertas") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("temperatura", DoubleType(), True),
    StructField("timestamp", StringType(), True)
])

df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "alertas-criticas") \
    .option("startingOffsets", "latest") \
    .load()

df_parsed = df_kafka.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), schema).alias("data")) \
    .select(
        col("data.sensor_id"),
        col("data.temperatura"),
        to_timestamp(col("data.timestamp")).alias("event_time")
    )

ventana = df_parsed \
    .withWatermark("event_time", "30 seconds") \
    .groupBy(
        window(col("event_time"), "30 seconds", "10 seconds"),
        col("sensor_id")
    ) \
    .agg(spark_round(avg("temperatura"), 2).alias("temp_media"))

query = ventana.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .start()

query.awaitTermination()