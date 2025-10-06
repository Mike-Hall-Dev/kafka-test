from kafka import KafkaProducer
import json
import time

# Create producer instance
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Send messages
for i in range(10):
    message = {
        'id': i,
        'message': f'Hello from Kafka! Message #{i}',
        'timestamp': time.time()
    }
    
    # Send to topic 'test-topic'
    future = producer.send('test-topic', value=message)
    
    # Wait for confirmation
    record_metadata = future.get(timeout=10)
    
    print(f"Sent: {message}")
    print(f"Topic: {record_metadata.topic}, Partition: {record_metadata.partition}, Offset: {record_metadata.offset}\n")
    
    time.sleep(1)

# Ensure all messages are sent
producer.flush()
producer.close()
print("Producer closed successfully!")