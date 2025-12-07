#!/bin/bash

echo "Starting Real-Time Inventory & Sales Dashboard..."
echo "================================================"

# Build and start containers
docker-compose up -d

echo ""
echo "Services starting... (wait 60 seconds)"
sleep 60

echo ""
echo "📊 Dashboard: http://localhost:8501"
echo "🔧 Kafka UI:   http://localhost:8080"
echo ""
echo "To stop all services: docker-compose down"
echo ""
echo "Now run your producer to start sending data:"
echo "python producer.py"