import streamlit as st
import json
from kafka import KafkaConsumer, KafkaProducer
import os
import time

st.set_page_config(page_title="Kafka Test Dashboard", layout="wide")
st.title("🧪 Kafka Connection Test Dashboard")

st.markdown("---")

# Connection testing section
st.header("🔌 Connection Tests")

# Test different Kafka servers
servers_to_test = [
    ('localhost:9092', 'localhost (from host)'),
    ('kafka:9092', 'kafka (Docker container name)'),
    ('host.docker.internal:9092', 'host.docker.internal'),
    ('127.0.0.1:9092', '127.0.0.1'),
]

connection_results = []

for server, description in servers_to_test:
    with st.expander(f"Testing: {description} ({server})"):
        col1, col2 = st.columns([1, 3])
        
        with col1:
            test_btn = st.button(f"Test", key=f"test_{server}")
        
        with col2:
            if test_btn:
                try:
                    # Test consumer connection
                    consumer = KafkaConsumer(
                        bootstrap_servers=[server],
                        consumer_timeout_ms=3000,
                        request_timeout_ms=3000
                    )
                    topics = consumer.topics()
                    consumer.close()
                    
                    st.success(f"✅ **CONNECTED**")
                    st.write(f"Found {len(topics)} topic(s)")
                    if topics:
                        st.write(f"Topics: {list(topics)}")
                    
                    connection_results.append((server, True, len(topics)))
                    
                except Exception as e:
                    st.error(f"❌ **FAILED**")
                    st.code(str(e)[:200])
                    connection_results.append((server, False, 0))

st.markdown("---")

# Topic management section
st.header("📡 Topic Management")

# Create topic
st.subheader("Create Test Topic")
new_topic = st.text_input("Topic name", "test-topic-1")
if st.button("Create Topic"):
    try:
        # This would require KafkaAdminClient, but let's do a simple test
        from kafka import KafkaProducer
        producer = KafkaProducer(bootstrap_servers=['localhost:9092'])
        producer.send(new_topic, b'test')
        producer.flush()
        st.success(f"Topic '{new_topic}' created/tested")
    except Exception as e:
        st.error(f"Error: {e}")

# List topics
st.subheader("List All Topics")
if st.button("Refresh Topics"):
    try:
        consumer = KafkaConsumer(
            bootstrap_servers=['localhost:9092'],
            consumer_timeout_ms=2000
        )
        topics = consumer.topics()
        consumer.close()
        
        if topics:
            st.write(f"**Found {len(topics)} topic(s):**")
            for topic in sorted(topics):
                st.write(f"- `{topic}`")
        else:
            st.info("No topics found")
    except Exception as e:
        st.error(f"Cannot list topics: {e}")

st.markdown("---")

# Send test message
st.header("📨 Send Test Message")
test_topic = st.selectbox("Select topic", ["test-topic", "sales-transactions", "inventory-updates"])
test_message = st.text_area("Message (JSON)", '{"test": "hello", "timestamp": "now"}')

if st.button("Send Message"):
    try:
        producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        message_data = json.loads(test_message)
        producer.send(test_topic, message_data)
        producer.flush()
        producer.close()
        st.success(f"Message sent to '{test_topic}'")
    except json.JSONDecodeError:
        st.error("Invalid JSON format")
    except Exception as e:
        st.error(f"Failed to send: {e}")

st.markdown("---")

# System info
st.header("⚙️ System Information")
st.write(f"**Python version:** `{os.sys.version}`")
st.write(f"**Current directory:** `{os.getcwd()`}")
st.write(f"**Environment KAFKA_BOOTSTRAP_SERVER:** `{os.environ.get('KAFKA_BOOTSTRAP_SERVER', 'Not set')}`")

# Display docker-compose config
with st.expander("Docker Compose Configuration"):
    st.code("""
dashboard:
  build: .
  ports: ["8501:8501"]
  environment:
    KAFKA_BOOTSTRAP_SERVER: localhost:9092
  command: streamlit run dashboard_simple_test.py
  extra_hosts:
    - "host.docker.internal:host-gateway"
    """)

# Instructions
with st.sidebar:
    st.header("📋 Instructions")
    st.markdown("""
    1. **Start services**: `docker-compose up -d`
    2. **Wait 60 seconds** for Kafka
    3. **Test connections** using buttons above
    4. **Create topics** if needed
    5. **Send test messages**
    
    **Expected flow:**
    - Dashboard → localhost:9092 ✅
    - Producer.py → localhost:9092 ✅
    - Kafka UI → kafka:9092 ✅
    """)
    
    if st.button("🔄 Restart Dashboard"):
        st.rerun()