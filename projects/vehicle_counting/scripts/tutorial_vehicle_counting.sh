#!/bin/bash

# Vehicle Counting System Tutorial Script
# This script runs the real-time vehicle counting pipeline

# Input for name and student ID
read -p "Enter your name: " name
read -p "Enter your student ID: " student_id

echo "========================================="
echo "Vehicle Counting System - Real-Time Demo"
echo "Student: $name - $student_id"
echo "========================================="
echo ""

# Configuration
VIDEO_DIR="/opt/airflow/projects/vehicle_counting/data/video"
KAFKA_SERVERS="kafka:9092"
TOPIC="vehicle-frames"
FPS_LIMIT=5
MAX_VIDEOS=2

echo "📹 Starting Spark Consumer (Vehicle Detection)..."
echo "   - Using YOLO for vehicle detection"
echo "   - Saving results to PostgreSQL"
echo ""

# Start Spark consumer in background
docker exec -d airflow-airflow-scheduler-1 bash -lc "spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.0 \
    --conf spark.sql.adaptive.enabled=true \
    --conf spark.executor.memory=2g \
    --conf spark.driver.memory=2g \
    /opt/airflow/projects/vehicle_counting/src/spark_consumer/streaming_consumer.py"

echo "✅ Consumer started in background"
echo ""

# Wait for consumer to initialize
echo "⏳ Waiting 5 seconds for consumer to initialize..."
sleep 5

echo "📤 Starting Kafka Producer (Video Frames)..."
echo "   - Processing videos from: $VIDEO_DIR"
echo "   - FPS Limit: $FPS_LIMIT"
echo "   - Max Videos: $MAX_VIDEOS"
echo "   - Kafka Topic: $TOPIC"
echo ""
echo "Press Ctrl+C to stop the producer..."
echo ""

# Run producer in foreground
docker exec -it airflow-airflow-scheduler-1 python \
    /opt/airflow/projects/vehicle_counting/src/kafka_producer/video_producer.py \
    --video-dir "$VIDEO_DIR" \
    --kafka-servers "$KAFKA_SERVERS" \
    --topic "$TOPIC" \
    --fps-limit "$FPS_LIMIT" \
    --max-videos "$MAX_VIDEOS" \
    --loop

echo ""
echo "========================================="
echo "Tutorial completed!"
echo "Check Streamlit dashboard at: http://localhost:8502"
echo "========================================="
