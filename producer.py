from dotenv import load_dotenv
load_dotenv()  # Load environment variables from .env file
from kafka import KafkaProducer
import pandas as pd
import json
import time
import sys
import os

# Kafka configuration
BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVER', 'localhost:9092')
TOPIC_SALES = 'sales-transactions'
TOPIC_INVENTORY = 'inventory-updates'

# Create Kafka producer
producer = KafkaProducer(
    bootstrap_servers=[BOOTSTRAP_SERVERS],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def simulate_sales_data():
    """Read CSV and stream data to Kafka topics"""
    try:
        # Read the CSV file
        df = pd.read_csv('sales_data.csv')
        
        print(f"Starting to stream {len(df)} records...")
        print("Press Ctrl+C to stop\n")
        
        for index, row in df.iterrows():
            # Create sales message
            sales_message = {
                'product_id': int(row['product_id']),
                'product_name': row['product_name'],
                'quantity_sold': int(row['quantity_sold']),
                'sale_time': row['sale_time']
            }
            
            # Create inventory message
            inventory_message = {
                'product_id': int(row['product_id']),
                'product_name': row['product_name'],
                'inventory_level': int(row['inventory_level']),
                'timestamp': row['sale_time']
            }
            
            # Send to Kafka topics
            producer.send(TOPIC_SALES, sales_message)
            producer.send(TOPIC_INVENTORY, inventory_message)
            
            print(f"Sent record {index + 1}:")
            print(f"  Sales: {sales_message}")
            print(f"  Inventory: {inventory_message}")
            print("-" * 40)
            
            # Simulate real-time delay (2 seconds between messages)
            time.sleep(2)
            
    except FileNotFoundError:
        print("Error: sales_data.csv not found in current directory!")
        sys.exit(1)
    except KeyboardInterrupt:
        print("\n\nStopping producer...")
    finally:
        producer.flush()
        producer.close()
        print("Producer closed.")

if __name__ == "__main__":
    print("Kafka Sales Data Producer")
    print("=" * 50)
    simulate_sales_data()