from dotenv import load_dotenv
load_dotenv()  # Load environment variables from .env file
from kafka import KafkaConsumer
import json
import time
import os

# Kafka configuration
BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVER', 'localhost:9092')
TOPIC_SALES = 'sales-transactions'

def consume_sales():
    """Consume and display sales transactions in real-time"""
    
    print("Sales Transaction Consumer")
    print("=" * 50)
    print(f"Connecting to Kafka at {BOOTSTRAP_SERVERS}...")
    
    # Create consumer
    consumer = KafkaConsumer(
        TOPIC_SALES,
        bootstrap_servers=[BOOTSTRAP_SERVERS],
        auto_offset_reset='earliest',  # Start from beginning
        enable_auto_commit=True,
        group_id='sales-consumer-group',
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        consumer_timeout_ms=10000  # Timeout after 10s of no messages
    )
    
    print(f"Listening to topic: {TOPIC_SALES}")
    print("Waiting for messages... (Press Ctrl+C to stop)\n")
    
    try:
        message_count = 0
        for message in consumer:
            message_count += 1
            data = message.value
            
            print(f"\n📦 Sale #{message_count}")
            print(f"   Product: {data['product_name']} (ID: {data['product_id']})")
            print(f"   Quantity: {data['quantity_sold']} units")
            print(f"   Time: {data['sale_time']}")
            print(f"   Topic: {message.topic}")
            print(f"   Partition: {message.partition}")
            print(f"   Offset: {message.offset}")
            print("-" * 40)
            
    except KeyboardInterrupt:
        print("\n🛑 Consumer stopped by user")
    except Exception as e:
        print(f"\n❌ Error: {e}")
    finally:
        consumer.close()
        print(f"\n✅ Consumer closed. Total messages processed: {message_count}")

if __name__ == "__main__":
    consume_sales()