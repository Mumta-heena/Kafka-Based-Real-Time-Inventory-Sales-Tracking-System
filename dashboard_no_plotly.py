import streamlit as st
import pandas as pd
from kafka import KafkaConsumer
import json
from datetime import datetime
import os

st.set_page_config(page_title="Kafka Dashboard", layout="wide")
st.title("📡 Kafka Dashboard")

# Connection status
st.sidebar.header("Connection Status")

# Try to connect
try:
    consumer = KafkaConsumer(
        bootstrap_servers=['localhost:9092', 'kafka:9092'],
        consumer_timeout_ms=2000
    )
    topics = consumer.topics()
    consumer.close()
    st.sidebar.success(f"✅ Connected")
    st.sidebar.write(f"Topics: {len(topics)}")
    
    # Show topics
    for topic in topics:
        st.sidebar.write(f"• {topic}")
        
except Exception as e:
    st.sidebar.error(f"❌ Error: {str(e)[:100]}")

# Create tabs
tab1, tab2, tab3 = st.tabs(["Messages", "Topics", "Send Test"])

with tab1:
    st.header("View Messages")
    
    topic = st.selectbox("Select Topic", [
        "sales-transactions", 
        "inventory-updates", 
        "low-stock-alerts",
        "forecast-results"
    ])
    
    if st.button("Get Messages"):
        try:
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=['localhost:9092'],
                auto_offset_reset='earliest',
                consumer_timeout_ms=2000
            )
            
            messages = []
            for msg in consumer:
                try:
                    data = json.loads(msg.value.decode())
                    data['offset'] = msg.offset
                    data['partition'] = msg.partition
                    messages.append(data)
                except:
                    messages.append({'raw': str(msg.value)[:100]})
                
                if len(messages) >= 10:
                    break
            
            consumer.close()
            
            if messages:
                df = pd.DataFrame(messages)
                st.dataframe(df, use_container_width=True)
                st.write(f"Found {len(messages)} messages")
            else:
                st.info("No messages found in topic")
                
        except Exception as e:
            st.error(f"Error: {e}")

with tab2:
    st.header("System Information")
    
    col1, col2 = st.columns(2)
    
    with col1:
        st.subheader("Topics")
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=['localhost:9092'],
                consumer_timeout_ms=2000
            )
            topics = consumer.topics()
            consumer.close()
            
            for topic in sorted(topics):
                st.code(topic)
        except Exception as e:
            st.error(f"Cannot get topics: {e}")
    
    with col2:
        st.subheader("Producer Test")
        if st.button("Run Producer.py"):
            st.info("Run in terminal: python producer.py")

with tab3:
    st.header("Send Test Message")
    
    test_topic = st.text_input("Topic", "test-topic")
    test_message = st.text_area("Message (JSON)", '{"test": "data", "time": "now"}')
    
    if st.button("Send"):
        try:
            from kafka import KafkaProducer
            import json
            
            producer = KafkaProducer(
                bootstrap_servers=['localhost:9092'],
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            
            data = json.loads(test_message)
            producer.send(test_topic, data)
            producer.flush()
            producer.close()
            
            st.success("Message sent!")
            
        except Exception as e:
            st.error(f"Failed: {e}")

# Refresh
if st.sidebar.button("🔄 Refresh Dashboard"):
    st.rerun()