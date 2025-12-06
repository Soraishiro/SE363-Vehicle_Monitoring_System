"""
Global configuration for Vehicle Counting System
"""
import os

# System Configuration
PROJECT_NAME = "vehicle_counting"
PROJECT_DIR = "/opt/airflow/projects/vehicle_counting"

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
KAFKA_TOPIC_FRAMES = os.getenv('KAFKA_TOPIC_FRAMES', 'vehicle-frames')

# Video Processing Configuration
VIDEO_DIR = os.getenv('VIDEO_DIR', f'{PROJECT_DIR}/data/video')
MAX_VIDEOS = int(os.getenv('MAX_VIDEOS', '3'))
FPS_LIMIT = int(os.getenv('FPS_LIMIT', '5'))
FRAME_RESIZE_WIDTH = int(os.getenv('FRAME_RESIZE_WIDTH', '640'))
JPEG_QUALITY = int(os.getenv('JPEG_QUALITY', '70'))

# YOLO Model Configuration
MODELS_DIR = os.getenv('MODELS_DIR', '/opt/airflow/models')
YOLO_MODEL_NAME = os.getenv('YOLO_MODEL_NAME', 'yolo11n.pt')
YOLO_MODEL_PATH = f'{MODELS_DIR}/{YOLO_MODEL_NAME}'
DETECTION_CONFIDENCE_THRESHOLD = float(
    os.getenv('DETECTION_CONFIDENCE_THRESHOLD', '0.5'))

# Vehicle Classes (COCO dataset)
VEHICLE_CLASSES = {
    2: 'car',
    3: 'motorcycle',
    5: 'bus',
    7: 'truck'
}

# Spark Configuration
SPARK_MASTER_URL = os.getenv('SPARK_MASTER_URL', 'spark://spark-master:7077')
SPARK_APP_NAME = os.getenv('SPARK_APP_NAME', 'VehicleCountingStreaming')
SPARK_DRIVER_MEMORY = os.getenv('SPARK_DRIVER_MEMORY', '2g')
SPARK_EXECUTOR_MEMORY = os.getenv('SPARK_EXECUTOR_MEMORY', '2g')
SPARK_NUM_EXECUTORS = int(os.getenv('SPARK_NUM_EXECUTORS', '2'))
SPARK_CHECKPOINT_LOCATION = os.getenv(
    'SPARK_CHECKPOINT_LOCATION', '/tmp/spark-checkpoint')
MAX_OFFSETS_PER_TRIGGER = int(os.getenv('MAX_OFFSETS_PER_TRIGGER', '100'))
PROCESSING_TIME_INTERVAL = os.getenv('PROCESSING_TIME_INTERVAL', '10 seconds')

# Database Configuration
DB_HOST = os.getenv('DB_HOST', 'postgres_vehicle')
DB_PORT = int(os.getenv('DB_PORT', '5432'))
DB_NAME = os.getenv('DB_NAME', 'vehicle_counting')
DB_USER = os.getenv('DB_USER', 'vehicle_user')
DB_PASSWORD = os.getenv('DB_PASSWORD', 'vehicle_pass')

# Database connection string
DB_CONNECTION_STRING = f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

# Streamlit Configuration
STREAMLIT_HOST = os.getenv('STREAMLIT_HOST', '0.0.0.0')
STREAMLIT_PORT = int(os.getenv('STREAMLIT_PORT', '8502'))

# Monitoring Configuration
DEFAULT_TIME_WINDOW_HOURS = int(os.getenv('DEFAULT_TIME_WINDOW_HOURS', '8'))
AUTO_REFRESH_INTERVAL = int(os.getenv('AUTO_REFRESH_INTERVAL', '30'))

# Logging Configuration
LOG_LEVEL = os.getenv('LOG_LEVEL', 'INFO')

# System Runtime Configuration
DEFAULT_RUN_DURATION_SECONDS = int(
    os.getenv('DEFAULT_RUN_DURATION_SECONDS', '300'))
WAIT_TIME_BEFORE_MONITORING = int(
    os.getenv('WAIT_TIME_BEFORE_MONITORING', '60'))

# Performance Tuning
KAFKA_PRODUCER_BATCH_SIZE = int(
    os.getenv('KAFKA_PRODUCER_BATCH_SIZE', '65536'))
KAFKA_PRODUCER_LINGER_MS = int(os.getenv('KAFKA_PRODUCER_LINGER_MS', '10'))
KAFKA_PRODUCER_MAX_REQUEST_SIZE = int(
    os.getenv('KAFKA_PRODUCER_MAX_REQUEST_SIZE', '10485760'))

# Validation function


def validate_config():
    """Validate configuration settings"""
    errors = []

    if not os.path.exists(VIDEO_DIR):
        errors.append(f"Video directory does not exist: {VIDEO_DIR}")

    if MAX_VIDEOS <= 0:
        errors.append("MAX_VIDEOS must be greater than 0")

    if FPS_LIMIT <= 0:
        errors.append("FPS_LIMIT must be greater than 0")

    if DETECTION_CONFIDENCE_THRESHOLD < 0 or DETECTION_CONFIDENCE_THRESHOLD > 1:
        errors.append("DETECTION_CONFIDENCE_THRESHOLD must be between 0 and 1")

    return errors


if __name__ == "__main__":
    # Print configuration for debugging
    print("Vehicle Counting System Configuration:")
    print("=====================================")
    print(f"Project Directory: {PROJECT_DIR}")
    print(f"Video Directory: {VIDEO_DIR}")
    print(f"Models Directory: {MODELS_DIR}")
    print(f"YOLO Model: {YOLO_MODEL_NAME}")
    print(f"Kafka Servers: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Database: {DB_CONNECTION_STRING}")
    print(f"Spark Master: {SPARK_MASTER_URL}")
    print(f"Max Videos: {MAX_VIDEOS}")
    print(f"FPS Limit: {FPS_LIMIT}")

    # Validate configuration
    errors = validate_config()
    if errors:
        print("\nConfiguration Errors:")
        for error in errors:
            print(f"  - {error}")
    else:
        print("\nConfiguration validation passed!")
