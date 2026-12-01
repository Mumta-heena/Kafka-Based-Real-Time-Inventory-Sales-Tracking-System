# Kafka-Based Real-Time Inventory & Sales Tracking System

A streaming pipeline that tracks retail sales and inventory in real time with Apache Kafka. Sales events are streamed into Kafka, low-stock alerts and demand forecasts are produced on the fly, and a Streamlit dashboard shows everything live.

## How it works

| Component | Role |
|---|---|
| `producer.py` | Streams records from `sales_data.csv` to `sales-transactions` and `inventory-updates` |
| `consumer_sales.py` | Prints incoming sales in real time |
| `low_stock_detector.py` | Watches inventory and sends an alert to `low-stock-alerts` when stock falls below 30 |
| `demand_forecaster.py` | Moving-average demand forecast (last 5 sales), sent to `forecast-results` |
| `alert_consumer.py` / `forecast_consumer.py` | Display alerts and forecasts |
| `dashboard_no_plotly.py` | Streamlit live dashboard |

## Run

Requirements: Docker, Python 3.10+

```bash
./start_all.sh                    # starts Zookeeper, Kafka, Kafka UI and the dashboard
pip install -r requirements.txt
python producer.py                # start streaming data
```

Run the detector, forecaster and consumers in separate terminals as needed.

- Dashboard: http://localhost:8501
- Kafka UI: http://localhost:8080

## Tech stack

Python · Apache Kafka · Streamlit · Pandas · Docker
