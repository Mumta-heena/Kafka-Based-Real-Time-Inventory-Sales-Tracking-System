from dotenv import load_dotenv
load_dotenv()  # Load environment variables from .env file
from kafka import KafkaConsumer
import json
import os

consumer = KafkaConsumer(
    'low-stock-alerts',
    bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVER', 'localhost:9092'),
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("🔔 LOW STOCK ALERT CONSUMER")
print("=" * 50)

for message in consumer:
    alert = message.value
    print(f"\n🚨 ALERT RECEIVED:")
    print(f"   Product: {alert['product_name']}")
    print(f"   Current Stock: {alert['current_stock']}")
    print(f"   Threshold: {alert['threshold']}")
    print(f"   Time: {alert['timestamp']}")
    print(f"   Message: {alert['message']}")
    print("=" * 50)