from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer
import json
import time
import random

# Cấu hình Schema Registry
schema_registry_conf = {'url': 'http://localhost:8081'}
schema_registry_client = SchemaRegistryClient(schema_registry_conf)

# Load Schema
with open("producer\schemas\\tick.avsc", "r") as f:
    schema_str = f.read()

avro_serializer = AvroSerializer(schema_registry_client, schema_str)

# Cấu hình Producer trỏ về External Cluster
producer_conf = {
    'bootstrap.servers': '10.1.1.10:30090,10.1.1.27:30091,10.1.1.203:30092', # IP Thật
    'client.id': 'python-producer-local',
    'key.serializer': StringSerializer('utf_8'),
    'value.serializer': avro_serializer,
    # Tối ưu hiệu năng
    'compression.type': 'lz4',
    'batch.size': 65536,
    'linger.ms': 10,
    'acks': 1
}
producer = SerializingProducer(producer_conf)

print(" Producer started sending data...")

while True:
    # Giả lập dữ liệu
    symbol = random.choice(['VN30', 'VCB', 'FPT', 'MWG'])
    price = round(random.uniform(10000, 150000), 2)
    data = {
        "symbol": symbol,
        "price": price,
        "volume": random.randint(10, 1000),
        "timestamp": int(time.time() * 1000)
    }

    producer.produce(topic='market_ticks', key=symbol, value=data)
    producer.poll(0)
    
    time.sleep(0.1) # 10 ticks/giây (Tăng tốc độ bằng cách giảm sleep)