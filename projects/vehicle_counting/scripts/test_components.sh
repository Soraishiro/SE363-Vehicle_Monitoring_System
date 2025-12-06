#!/bin/bash

# Quick System Test for Vehicle Counting
# Tests components without running the full streaming pipeline

echo "========================================="
echo "Vehicle Counting System - Component Test"
echo "========================================="
echo ""

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Test function
test_component() {
    local test_name=$1
    local command=$2
    
    echo -n "Testing $test_name... "
    if eval "$command" > /dev/null 2>&1; then
        echo -e "${GREEN}✓ PASS${NC}"
        return 0
    else
        echo -e "${RED}✗ FAIL${NC}"
        return 1
    fi
}

# Test 1: Check if containers are running
echo "🐳 Testing Docker Containers..."
test_component "Kafka" "docker exec kafka kafka-topics --list --bootstrap-server localhost:9092"
test_component "PostgreSQL (vehicle)" "docker exec postgres_vehicle pg_isready -U vehicle_user"
test_component "Airflow Scheduler" "docker exec airflow-airflow-scheduler-1 echo 'OK'"
echo ""

# Test 2: Check Python dependencies in container
echo "🐍 Testing Python Dependencies..."
docker exec airflow-airflow-scheduler-1 bash -c "
python -c '
import sys
errors = []

# Test imports
try:
    import cv2
    print(\"✓ OpenCV installed\")
except ImportError:
    errors.append(\"✗ OpenCV not found\")

try:
    from kafka import KafkaProducer
    print(\"✓ kafka-python installed\")
except ImportError:
    errors.append(\"✗ kafka-python not found\")

try:
    from pyspark.sql import SparkSession
    print(\"✓ PySpark installed\")
except ImportError:
    errors.append(\"✗ PySpark not found\")

try:
    from ultralytics import YOLO
    print(\"✓ YOLO (ultralytics) installed\")
except ImportError:
    errors.append(\"✗ YOLO not found\")

try:
    import psycopg2
    print(\"✓ psycopg2 installed\")
except ImportError:
    errors.append(\"✗ psycopg2 not found\")

if errors:
    for error in errors:
        print(error)
    sys.exit(1)
'
"
echo ""

# Test 3: Check video files
echo "📹 Testing Video Files..."
docker exec airflow-airflow-scheduler-1 bash -c "
VIDEO_DIR='/opt/airflow/projects/vehicle_counting/data/video'
if [ ! -d \"\$VIDEO_DIR\" ]; then
    echo '✗ Video directory not found'
    exit 1
fi

VIDEO_COUNT=\$(find \"\$VIDEO_DIR\" -type f \( -iname '*.mp4' -o -iname '*.avi' -o -iname '*.mov' \) | wc -l)
echo \"Found \$VIDEO_COUNT video files\"

if [ \"\$VIDEO_COUNT\" -ge 2 ]; then
    echo '✓ Sufficient videos for testing (minimum 2)'
else
    echo '✗ Need at least 2 video files'
    exit 1
fi
"
echo ""

# Test 4: Check YOLO model
echo "🧠 Testing YOLO Model..."
docker exec airflow-airflow-scheduler-1 bash -c "
MODEL_PATH='/opt/airflow/projects/vehicle_counting/models/yolo11n.pt'
if [ -f \"\$MODEL_PATH\" ]; then
    echo '✓ YOLO model found'
    ls -lh \"\$MODEL_PATH\"
else
    echo '✗ YOLO model not found at' \$MODEL_PATH
    exit 1
fi
"
echo ""

# Test 5: Check Kafka topic
echo "📨 Testing Kafka Topic..."
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list | grep -q "vehicle-frames"
if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ Topic 'vehicle-frames' exists${NC}"
else
    echo -e "${YELLOW}⚠ Creating topic 'vehicle-frames'...${NC}"
    docker exec kafka kafka-topics --create --bootstrap-server localhost:9092 --topic vehicle-frames --partitions 2 --replication-factor 1
fi
echo ""

# Test 6: Check PostgreSQL database and tables
echo "🗄️  Testing PostgreSQL Database..."
docker exec postgres_vehicle psql -U vehicle_user -d vehicle_counting -c "
SELECT tablename FROM pg_tables WHERE schemaname = 'public';
" | grep -q "vehicle_detections"

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ Database tables exist${NC}"
    docker exec postgres_vehicle psql -U vehicle_user -d vehicle_counting -c "
    SELECT COUNT(*) as total_records FROM vehicle_detections;
    "
else
    echo -e "${RED}✗ Database tables not found${NC}"
    echo "Run initialization script to create tables"
fi
echo ""

echo "========================================="
echo "System Test Complete!"
echo "========================================="
echo ""
echo "Next steps:"
echo "1. Run tutorial script: ./tutorial_vehicle_counting.sh"
echo "2. View dashboard: http://localhost:8502"
echo "3. Monitor with Airflow: http://localhost:8080"
