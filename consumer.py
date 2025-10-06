from kafka import KafkaConsumer
import json

# Create consumer instance
consumer = KafkaConsumer(
    'test-topic',
    bootstrap_servers=['localhost:9092'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='earliest',  # Start from beginning
    group_id='test-consumer-group'
)

print("Consumer started. Waiting for messages...\n")

try:
    for message in consumer:
        print(f"Received message:")
        print(f"  Topic: {message.topic}")
        print(f"  Partition: {message.partition}")
        print(f"  Offset: {message.offset}")
        print(f"  Value: {message.value}")
        print()
except KeyboardInterrupt:
    print("\nShutting down consumer...")
finally:
    consumer.close()
    print("Consumer closed successfully!")