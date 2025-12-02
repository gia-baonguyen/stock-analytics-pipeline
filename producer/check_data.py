from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import StringDeserializer
import json

# 1. Cấu hình kết nối Schema Registry (Localhost)
schema_registry_conf = {'url': 'http://localhost:8081'}
schema_registry_client = SchemaRegistryClient(schema_registry_conf)

# 2. Load Schema để giải mã (Lấy từ file schema có sẵn)
with open("producer/schemas/tick.avsc", "r") as f:
    schema_str = f.read()

# Tạo Deserializer: Biến cục binary khó hiểu thành Dictionary Python
avro_deserializer = AvroDeserializer(schema_registry_client, schema_str)

# 3. Cấu hình Consumer
consumer_conf = {
    'bootstrap.servers': '10.1.1.10:30090,10.1.1.27:30091,10.1.1.203:30092', # IP Cluster thật
    'group.id': 'debug-consumer-group-01',
    'auto.offset.reset': 'earliest', # Đọc lại từ đầu topic
    'key.deserializer': StringDeserializer('utf_8'),
    'value.deserializer': avro_deserializer
}

consumer = DeserializingConsumer(consumer_conf)
consumer.subscribe(['market_ticks'])

print("👀 Đang lắng nghe dữ liệu từ topic 'market_ticks'...")

try:
    while True:
        msg = consumer.poll(1.0)
        
        if msg is None:
            continue
        if msg.error():
            print("Consumer error: {}".format(msg.error()))
            continue

        # In dữ liệu đã giải mã ra màn hình
        data = msg.value()
        print(f" Nhận được: {data['symbol']} | Giá: {data['price']} | Vol: {data['volume']}")

except KeyboardInterrupt:
    pass
finally:
    consumer.close()