from dotenv import load_dotenv
load_dotenv()  # Load environment variables from .env file
from kafka import KafkaConsumer, KafkaProducer
import json
import pandas as pd
from collections import defaultdict
import time
from datetime import datetime
import os

# Configuration
BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVER', 'localhost:9092')
TOPIC_SALES = 'sales-transactions'
TOPIC_FORECAST = 'forecast-results'

# Store recent sales for each product
product_history = defaultdict(list)
WINDOW_SIZE = 5  # Use last 5 sales for forecasting

def simple_moving_average(history):
    """Calculate simple moving average forecast"""
    if len(history) == 0:
        return 0
    return sum(history) / len(history)

def forecast_demand():
    """Consume sales, calculate demand forecast, produce predictions"""
    
    print("Real-Time Demand Forecasting System")
    print("=" * 50)
    print(f"Using moving average window: {WINDOW_SIZE} periods")
    print("Listening for sales transactions...\n")
    
    # Create consumer
    consumer = KafkaConsumer(
        TOPIC_SALES,
        bootstrap_servers=[BOOTSTRAP_SERVERS],
        auto_offset_reset='earliest',
        group_id='forecaster-group',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    
    # Create producer for forecasts
    producer = KafkaProducer(
        bootstrap_servers=[BOOTSTRAP_SERVERS],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    forecast_count = 0
    
    try:
        for message in consumer:
            sale = message.value
            product_id = sale['product_id']
            product_name = sale['product_name']
            quantity = sale['quantity_sold']
            sale_time = sale['sale_time']
            
            # Add to history (keep only last WINDOW_SIZE)
            product_history[product_id].append(quantity)
            if len(product_history[product_id]) > WINDOW_SIZE:
                product_history[product_id].pop(0)
            
            # Calculate forecast
            history = product_history[product_id]
            if len(history) >= 3:  # Need at least 3 data points
                forecast = simple_moving_average(history)
                forecast_count += 1
                
                # Create forecast message
                forecast_message = {
                    'product_id': product_id,
                    'product_name': product_name,
                    'historical_sales': history.copy(),
                    'predicted_demand': round(forecast, 2),
                    'window_size': len(history),
                    'forecast_time': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                    'last_sale_time': sale_time,
                    'last_sale_quantity': quantity,
                    'message': f"Predicted demand for {product_name}: {round(forecast, 2)} units per sale"
                }
                
                # Send forecast
                producer.send(TOPIC_FORECAST, forecast_message)
                producer.flush()
                
                print(f"\n📈 FORECAST #{forecast_count}")
                print(f"   Product: {product_name} (ID: {product_id})")
                print(f"   Last Sale: {quantity} units at {sale_time}")
                print(f"   History (last {len(history)}): {history}")
                print(f"   📊 Predicted Demand: {round(forecast, 2)} units/sale")
                print(f"   📨 Sent to topic: {TOPIC_FORECAST}")
                print("-" * 50)
            else:
                print(f"📊 Collecting data for {product_name}... ({len(history)}/{3})")
            
    except KeyboardInterrupt:
        print("\n🛑 Forecaster stopped")
    finally:
        consumer.close()
        producer.close()
        print(f"\n✅ Forecaster closed. Total forecasts made: {forecast_count}")

if __name__ == "__main__":
    forecast_demand()