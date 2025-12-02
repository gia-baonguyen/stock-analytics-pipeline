import os
import sys
import json
import redis
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.avro.functions import from_avro

# --- FIX LOI WINDOWS ---
os.environ['HADOOP_HOME'] = "C:\\hadoop"
sys.path.append("C:\\hadoop\\bin")
os.environ['PATH'] += os.pathsep + "C:\\hadoop\\bin"

# === CAU HINH LOCAL ===
SPARK_MASTER = "local[1]"  # Use single thread to avoid Windows BlockManager issues
KAFKA_BOOTSTRAP = "10.1.1.10:30090,10.1.1.27:30091,10.1.1.203:30092"

# --- AVRO SCHEMA (JSON string for Spark's from_avro) ---
AVRO_SCHEMA_STR = """{
  "namespace": "com.stock.data",
  "type": "record",
  "name": "StockTick",
  "fields": [
    {"name": "symbol", "type": "string"},
    {"name": "price", "type": "double"},
    {"name": "volume", "type": "int"},
    {"name": "timestamp", "type": "long"}
  ]
}"""

def write_to_sinks(batch_df, batch_id):
    # Cache để tối 
    batch_df.cache()
    count = batch_df.count()
    if count > 0:
        print(f"--- Batch {batch_id}: {count} candles ---")
        pdf = batch_df.toPandas()
        
        # 1. Ghi Redis
        try:
            r = redis.Redis(host='localhost', port=6379, db=0)
            pipe = r.pipeline()
            for _, row in pdf.iterrows():
                symbol = row['symbol']
                key = f"ticker:{symbol}:chart"
                data = {
                    "time": row['window']['end'].strftime('%Y-%m-%d %H:%M:%S'),
                    "open": row['open'], "close": row['close'],
                    "high": row['high'], "low": row['low'], "volume": row['volume']
                }
                pipe.rpush(key, json.dumps(data))
                pipe.ltrim(key, -50, -1)
                pipe.set(f"ticker:{symbol}:price", row['close'])
            pipe.execute()
            print(" Redis Updated")
        except Exception as e:
            print(f" Redis Error: {e}")

        # 2. Ghi TimescaleDB
        try:
            db_df = batch_df.select(
                col("window.end").alias("time"),
                col("symbol"),
                col("open"), col("high"), col("low"), col("close"), col("volume")
            )
            db_df.write \
                .format("jdbc") \
                .option("url", "jdbc:postgresql://localhost:5432/stock_db") \
                .option("dbtable", "market_candles") \
                .option("user", "postgres") \
                .option("password", "password") \
                .option("driver", "org.postgresql.Driver") \
                .mode("append") \
                .save()
            print(" Database Saved")
        except Exception as e:
            print(f" DB Error: {e}")
            
    batch_df.unpersist()

# --- MAIN ---
print("[INFO] Starting Engine (Stable version 3.5.1)...")

spark = SparkSession.builder \
    .appName("StockRealtimeEngine") \
    .master(SPARK_MASTER) \
    .config("spark.sql.shuffle.partitions", "2") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.spark:spark-avro_2.12:3.5.1,org.postgresql:postgresql:42.6.0") \
    .config("spark.driver.host", "localhost") \
    .config("spark.driver.bindAddress", "0.0.0.0") \
    .config("spark.driver.extraJavaOptions", "-Djava.net.preferIPv4Stack=true") \
    .config("spark.executor.extraJavaOptions", "-Djava.net.preferIPv4Stack=true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Đọc Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", "market_ticks") \
    .option("startingOffsets", "latest") \
    .load()

# Giai ma Avro (skip 5-byte Confluent header, Spark substring is 1-indexed)
decoded_df = df.select(
    from_avro(expr("substring(value, 6)"), AVRO_SCHEMA_STR).alias("data")
).select("data.*") \
 .withColumn("timestamp", (col("timestamp") / 1000).cast("timestamp"))

# Tính toán
candle_df = decoded_df \
    .withWatermark("timestamp", "1 minute") \
    .groupBy(window("timestamp", "1 minute"), col("symbol")) \
    .agg(
        first("price").alias("open"), max("price").alias("high"),
        min("price").alias("low"), last("price").alias("close"),
        sum("volume").alias("volume")
    )

# Chạy
query = candle_df.writeStream \
    .foreachBatch(write_to_sinks) \
    .outputMode("update") \
    .trigger(processingTime="5 seconds") \
    .start()

query.awaitTermination()