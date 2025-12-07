#!/bin/bash

echo "🚀 Starting Real-Time Inventory & Sales System..."
echo "================================================="

# Clean up previous containers
docker-compose down

# Build and start
echo "Building and starting containers..."
docker-compose up --build -d

echo ""
echo "⏳ Waiting for services to start (60 seconds)..."
sleep 60

echo ""
echo "✅ Services Started!"
echo ""
echo "📊 Dashboard:   http://localhost:8501"
echo "🔧 Kafka UI:    http://localhost:8080"
echo "📡 Kafka:       localhost:9092"
echo ""
echo "🎯 Next Steps:"
echo "1. Create topics (if not exists):"
echo "   docker exec kafka kafka-topics --create --topic sales-transactions --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 --if-not-exists"
echo "   docker exec kafka kafka-topics --create --topic inventory-updates --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 --if-not-exists"
echo "   docker exec kafka kafka-topics --create --topic low-stock-alerts --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 --if-not-exists"
echo "   docker exec kafka kafka-topics --create --topic forecast-results --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 --if-not-exists"
echo ""
echo "2. Run producer to send data:"
echo "   python producer.py"
echo ""
echo "3. Watch dashboard update in real-time!"
echo ""
echo "To stop: docker-compose down"