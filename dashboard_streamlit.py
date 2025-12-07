import streamlit as st
import pandas as pd
from kafka import KafkaConsumer
import json
import plotly.express as px
import plotly.graph_objects as go
from datetime import datetime
import os
from dotenv import load_dotenv

load_dotenv()

# Streamlit config to prevent caching issues
st.set_page_config(
    page_title="Real-Time Inventory & Sales Dashboard",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Add a connection status section at the top
st.sidebar.header("🔗 Connection Status")

# Test connection immediately
try:
    from kafka import KafkaProducer
    test_producer = KafkaProducer(
        bootstrap_servers=['kafka:9092', 'localhost:9092'],
        value_serializer=lambda x: x,
        request_timeout_ms=2000
    )
    test_producer.close()
    st.sidebar.success("✅ Kafka Server Reachable")
except Exception as e:
    st.sidebar.error(f"❌ Kafka Unreachable: {str(e)[:100]}")


# Connection status
st.sidebar.header("Connection Status")

try:
    # Test Kafka connection
    test_consumer = KafkaConsumer(
        bootstrap_servers=[os.environ.get('KAFKA_BOOTSTRAP_SERVER', 'kafka:9092')],
        consumer_timeout_ms=2000
    )
    topics = test_consumer.topics()
    st.sidebar.success(f"✅ Kafka Connected")
    st.sidebar.write(f"Topics: {len(topics)}")
    
    # Check required topics
    required_topics = ['sales-transactions', 'inventory-updates', 'low-stock-alerts', 'forecast-results']
    for topic in required_topics:
        if topic in topics:
            st.sidebar.success(f"📡 {topic}")
        else:
            st.sidebar.warning(f"⚠️ {topic} missing")
    
except Exception as e:
    st.sidebar.error(f"❌ Kafka Error: {str(e)[:100]}")
    st.sidebar.info("Make sure Kafka is running and topics are created")
    
    # Show connection help
    with st.sidebar.expander("Connection Help"):
        st.code("""
# Create topics manually:
docker exec kafka kafka-topics --create \\
  --topic sales-transactions \\
  --bootstrap-server localhost:9092 \\
  --partitions 1 --replication-factor 1

# Check if Kafka is running:
docker exec kafka kafka-topics --list \\
  --bootstrap-server localhost:9092
        """)

# Title
st.title("📊 Real-Time Inventory & Sales Dashboard")
st.markdown("Live monitoring of sales, inventory, and demand forecasts")

# Initialize Kafka consumer
@st.cache_resource
@st.cache_resource
def init_kafka_consumer():
    """Create Kafka consumer with fallback options"""
    
    # Get bootstrap servers from environment or use defaults
    bootstrap_env = os.environ.get('KAFKA_BOOTSTRAP_SERVER', '')
    
    # Try different connection options in order
    connection_options = []
    
    # Add environment variable if set
    if bootstrap_env:
        connection_options.append(bootstrap_env)
    
    # Add Docker internal connection (dashboard -> kafka container)
    connection_options.append('kafka:9092')
    
    # Add localhost for outside-Docker testing
    connection_options.append('localhost:9092')
    
    st.sidebar.info(f"Trying connections: {connection_options}")
    
    for server in connection_options:
        try:
            st.sidebar.write(f"Attempting: {server}")
            consumer = KafkaConsumer(
                bootstrap_servers=[server],
                auto_offset_reset='latest',
                enable_auto_commit=True,
                value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                consumer_timeout_ms=3000,
                request_timeout_ms=3000,
                api_version_auto_timeout_ms=3000
            )
            
            # Test connection by listing topics
            topics = consumer.topics()
            st.sidebar.success(f"✅ Connected to: {server}")
            st.sidebar.success(f"📡 Topics found: {len(topics)}")
            return consumer
            
        except Exception as e:
            st.sidebar.warning(f"❌ Failed {server}: {str(e)[:80]}")
            continue
    
    # If we get here, all connections failed
    st.sidebar.error("All connection attempts failed")
    st.sidebar.info("Make sure Kafka is running and topics are created")
    
    # Return a dummy consumer that won't crash
    class DummyConsumer:
        def subscribe(self, *args, **kwargs):
            pass
        def poll(self, *args, **kwargs):
            return {}
        def topics(self):
            return set()
    
    return DummyConsumer()


# Create tabs
tab1, tab2, tab3, tab4 = st.tabs(["📈 Sales Dashboard", "📦 Inventory Monitor", "🚨 Alerts", "🔮 Forecasts"])

# Initialize data storage in session state
if 'sales_data' not in st.session_state:
    st.session_state.sales_data = []
if 'inventory_data' not in st.session_state:
    st.session_state.inventory_data = []
if 'alerts' not in st.session_state:
    st.session_state.alerts = []
if 'forecasts' not in st.session_state:
    st.session_state.forecasts = []

with tab1:
    col1, col2 = st.columns(2)
    
    with col1:
        st.subheader("Recent Sales")
        sales_consumer = init_kafka_consumer()
        sales_consumer.subscribe(['sales-transactions'])
        
        # Get latest messages
        sales_messages = list(sales_consumer.poll(timeout_ms=1000).values())
        for messages in sales_messages:
            for message in messages:
                sale = message.value
                sale['timestamp'] = datetime.now().strftime("%H:%M:%S")
                st.session_state.sales_data.append(sale)
        
        # Keep only last 20 sales
        if len(st.session_state.sales_data) > 20:
            st.session_state.sales_data = st.session_state.sales_data[-20:]
        
        # Display sales table
        if st.session_state.sales_data:
            sales_df = pd.DataFrame(st.session_state.sales_data)
            st.dataframe(sales_df[['timestamp', 'product_name', 'quantity_sold']].tail(10), 
                        use_container_width=True)
        else:
            st.info("Waiting for sales data...")
    
    with col2:
        st.subheader("Sales by Product")
        if st.session_state.sales_data:
            sales_df = pd.DataFrame(st.session_state.sales_data)
            product_sales = sales_df.groupby('product_name')['quantity_sold'].sum().reset_index()
            fig = px.bar(product_sales, x='product_name', y='quantity_sold',
                        color='product_name', title="Total Sales by Product")
            st.plotly_chart(fig, use_container_width=True)

with tab2:
    col1, col2 = st.columns(2)
    
    with col1:
        st.subheader("Current Inventory Levels")
        inventory_consumer = init_kafka_consumer()
        inventory_consumer.subscribe(['inventory-updates'])
        
        # Get latest inventory
        inventory_messages = list(inventory_consumer.poll(timeout_ms=1000).values())
        latest_inventory = {}
        for messages in inventory_messages:
            for message in messages:
                inv = message.value
                latest_inventory[inv['product_name']] = inv['inventory_level']
                st.session_state.inventory_data.append(inv)
        
        # Display inventory gauges
        for product, level in latest_inventory.items():
            st.metric(label=product, value=f"{level} units")
    
    with col2:
        st.subheader("Inventory Trends")
        if st.session_state.inventory_data:
            inv_df = pd.DataFrame(st.session_state.inventory_data)
            fig = px.line(inv_df, x='timestamp', y='inventory_level', 
                         color='product_name', title="Inventory Level Over Time")
            st.plotly_chart(fig, use_container_width=True)

with tab3:
    st.subheader("⚠️ Low Stock Alerts")
    alert_consumer = init_kafka_consumer()
    alert_consumer.subscribe(['low-stock-alerts'])
    
    alert_messages = list(alert_consumer.poll(timeout_ms=1000).values())
    for messages in alert_messages:
        for message in messages:
            alert = message.value
            alert['timestamp'] = datetime.now().strftime("%H:%M:%S")
            st.session_state.alerts.append(alert)
    
    # Display alerts
    if st.session_state.alerts:
        for alert in reversed(st.session_state.alerts[-5:]):
            with st.container():
                st.error(f"**{alert['product_name']}**: Only {alert['current_stock']} units left "
                        f"(Threshold: {alert['threshold']}) - {alert['timestamp']}")
                st.divider()
    else:
        st.success("✅ No active alerts - All stock levels are good!")

with tab4:
    st.subheader("Demand Forecasts")
    forecast_consumer = init_kafka_consumer()
    forecast_consumer.subscribe(['forecast-results'])
    
    forecast_messages = list(forecast_consumer.poll(timeout_ms=1000).values())
    for messages in forecast_messages:
        for message in messages:
            forecast = message.value
            forecast['timestamp'] = datetime.now().strftime("%H:%M:%S")
            st.session_state.forecasts.append(forecast)
    
    if st.session_state.forecasts:
        forecasts_df = pd.DataFrame(st.session_state.forecasts)
        latest_forecasts = forecasts_df.drop_duplicates('product_name', keep='last')
        
        for _, forecast in latest_forecasts.iterrows():
            col1, col2, col3 = st.columns(3)
            with col1:
                st.metric(f"{forecast['product_name']} Forecast", 
                         f"{forecast['predicted_demand']} units/sale")
            with col2:
                st.metric("Last Sale", f"{forecast['last_sale_quantity']} units")
            with col3:
                st.metric("History Window", f"{forecast['window_size']} periods")
            st.progress(min(forecast['predicted_demand'] / 20, 1.0))
            st.divider()
    else:
        st.info("Forecasts will appear after processing more sales data")

# Sidebar with system info
with st.sidebar:
    st.header("System Status")
    
    # Kafka status
    try:
        consumer = init_kafka_consumer()
        topics = consumer.topics()
        st.success(f"✅ Kafka Connected: {len(topics)} topics")
    except:
        st.error("❌ Kafka Not Connected")
    
    st.divider()
    
    st.header("Controls")
    if st.button("Clear All Data"):
        st.session_state.sales_data = []
        st.session_state.inventory_data = []
        st.session_state.alerts = []
        st.session_state.forecasts = []
        st.rerun()
    
    st.divider()
    
    st.header("Topics Monitor")
    try:
        consumer = init_kafka_consumer()
        topics = consumer.topics()
        for topic in ['sales-transactions', 'inventory-updates', 'low-stock-alerts', 'forecast-results']:
            if topic in topics:
                st.success(f"📡 {topic}")
            else:
                st.warning(f"⚠️ {topic} (not created)")
    except:
        st.error("Cannot check topics")

# Auto-refresh
st.sidebar.divider()
refresh_rate = st.sidebar.slider("Refresh Rate (seconds)", 2, 10, 5)
st.sidebar.caption(f"Next update in {refresh_rate} seconds...")

# Auto-refresh the dashboard
st.rerun()