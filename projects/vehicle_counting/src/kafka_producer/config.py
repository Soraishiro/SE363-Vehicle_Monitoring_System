"""
Configuration for video producer
"""
import os

# Kafka Configuration
KAFKA_SERVERS = os.getenv('KAFKA_SERVERS', 'kafka:9092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'vehicle-frames')

# Video Processing Configuration
FPS_LIMIT = int(os.getenv('FPS_LIMIT', '10'))
MAX_VIDEOS = int(os.getenv('MAX_VIDEOS', '3'))
FRAME_RESIZE_WIDTH = int(os.getenv('FRAME_RESIZE_WIDTH', '640'))
JPEG_QUALITY = int(os.getenv('JPEG_QUALITY', '70'))

# Video Directory
VIDEO_DIR = os.getenv(
    'VIDEO_DIR', '/opt/airflow/projects/vehicle_counting/data/video')

# Logging
LOG_LEVEL = os.getenv('LOG_LEVEL', 'INFO')
