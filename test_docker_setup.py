import os
from kafka import KafkaProducer, KafkaConsumer
import json

print("Testing Docker/Kafka connection...")
BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVER', 'localhost:9092')
print(f"Using bootstrap server: {BOOTSTRAP_SERVERS}")

try:
    # Test producer connection
    producer = KafkaProducer(
        bootstrap_servers=[BOOTSTRAP_SERVERS],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    print("✅ Producer connected successfully")
    
    # Send test message
    test_msg = {"test": "message", "timestamp": "2024-12-01"}
    producer.send('test-topic', test_msg)
    producer.flush()
    print("✅ Test message sent")
    
    producer.close()
    
except Exception as e:
    print(f"❌ Connection failed: {e}")