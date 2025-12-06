"""
Configuration for Spark streaming consumer
"""
import os

# Kafka Configuration
KAFKA_SERVERS = os.getenv('KAFKA_SERVERS', 'kafka:9092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'vehicle-frames')

# Spark Configuration
SPARK_APP_NAME = os.getenv('SPARK_APP_NAME', 'VehicleCountingStreaming')
CHECKPOINT_LOCATION = os.getenv('CHECKPOINT_LOCATION', '/tmp/spark-checkpoint')
MAX_OFFSETS_PER_TRIGGER = int(os.getenv('MAX_OFFSETS_PER_TRIGGER', '100'))
PROCESSING_TIME = os.getenv('PROCESSING_TIME', '10 seconds')

# YOLO Model Configuration
YOLO_MODEL_PATH = os.getenv('YOLO_MODEL_PATH', 'yolo11n.pt')
DETECTION_CONFIDENCE_THRESHOLD = float(
    os.getenv('DETECTION_CONFIDENCE_THRESHOLD', '0.5'))

# Database Configuration
DB_HOST = os.getenv('DB_HOST', 'postgres_vehicle')
DB_PORT = int(os.getenv('DB_PORT', '5432'))
DB_NAME = os.getenv('DB_NAME', 'vehicle_counting')
DB_USER = os.getenv('DB_USER', 'vehicle_user')
DB_PASSWORD = os.getenv('DB_PASSWORD', 'vehicle_pass')

# Vehicle Classes (COCO dataset classes)
VEHICLE_CLASSES = {
    2: 'car',
    3: 'motorcycle',
    5: 'bus',
    7: 'truck'
}

# Logging
LOG_LEVEL = os.getenv('LOG_LEVEL', 'INFO')
