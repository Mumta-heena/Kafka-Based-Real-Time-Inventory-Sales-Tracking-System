from dotenv import load_dotenv
load_dotenv()  # Load environment variables from .env file
from kafka import KafkaConsumer, KafkaProducer
import json
import os

# Configuration
BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVER', 'localhost:9092')
TOPIC_INVENTORY = 'inventory-updates'
TOPIC_ALERTS = 'low-stock-alerts'

# Threshold for low stock
LOW_STOCK_THRESHOLD = 30

def detect_low_stock():
    """Consume inventory updates, detect low stock, and produce alerts"""
    
    print("Low Stock Detection System")
    print("=" * 50)
    print(f"Monitoring inventory with threshold: {LOW_STOCK_THRESHOLD}")
    print("Waiting for inventory updates...\n")
    
    # Create consumer for inventory updates
    consumer = KafkaConsumer(
        TOPIC_INVENTORY,
        bootstrap_servers=[BOOTSTRAP_SERVERS],
        auto_offset_reset='earliest',
        group_id='low-stock-detector',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    
    # Create producer for alerts
    producer = KafkaProducer(
        bootstrap_servers=[BOOTSTRAP_SERVERS],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    alert_count = 0
    
    try:
        for message in consumer:
            inventory_data = message.value
            product_id = inventory_data['product_id']
            product_name = inventory_data['product_name']
            inventory_level = inventory_data['inventory_level']
            timestamp = inventory_data['timestamp']
            
            print(f"📊 Inventory Update:")
            print(f"   Product: {product_name} (ID: {product_id})")
            print(f"   Stock Level: {inventory_level}")
            
            # Check if stock is low
            if inventory_level < LOW_STOCK_THRESHOLD:
                alert_count += 1
                
                # Create alert message
                alert_message = {
                    'product_id': product_id,
                    'product_name': product_name,
                    'current_stock': inventory_level,
                    'threshold': LOW_STOCK_THRESHOLD,
                    'alert_type': 'LOW_STOCK',
                    'timestamp': timestamp,
                    'message': f'Low stock alert: {product_name} has only {inventory_level} units left!'
                }
                
                # Send to alerts topic
                producer.send(TOPIC_ALERTS, alert_message)
                producer.flush()
                
                print(f"   ⚠️  LOW STOCK ALERT! Sending alert #{alert_count}")
                print(f"   📨 Alert sent to topic: {TOPIC_ALERTS}")
                
                # Print alert details
                print(f"   📝 Alert Message: {alert_message['message']}")
            else:
                print(f"   ✅ Stock level OK")
            
            print("-" * 50)
            
    except KeyboardInterrupt:
        print("\n🛑 Low stock detector stopped")
    finally:
        consumer.close()
        producer.close()
        print(f"\n✅ Detector closed. Total alerts sent: {alert_count}")

if __name__ == "__main__":
    detect_low_stock()