from dotenv import load_dotenv
load_dotenv()  # Load environment variables from .env file
from kafka import KafkaConsumer
import json
import os
from dotenv import load_dotenv
load_dotenv()  # Load environment variables from .env file

consumer = KafkaConsumer(
    'forecast-results',
    bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVER', 'localhost:9092'),
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("📊 DEMAND FORECAST CONSUMER")
print("=" * 50)
print("Waiting for forecast results...\n")

for message in consumer:
    forecast = message.value
    print(f"\n🔮 NEW FORECAST:")
    print(f"   Product: {forecast['product_name']}")
    print(f"   Historical Sales: {forecast['historical_sales']}")
    print(f"   📈 Predicted Demand: {forecast['predicted_demand']} units/sale")
    print(f"   Last Sale Qty: {forecast['last_sale_quantity']}")
    print(f"   Forecast Time: {forecast['forecast_time']}")
    print(f"   Message: {forecast['message']}")
    print("=" * 50)