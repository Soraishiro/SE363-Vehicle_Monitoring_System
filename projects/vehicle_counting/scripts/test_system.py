#!/usr/bin/env python3
"""
Test script for Vehicle Counting System
Performs basic validation and connectivity tests
"""
import os
import sys
import logging
from datetime import datetime

# Add project to path
sys.path.append('/opt/airflow/projects/vehicle_counting')

try:
    from config.system_config import *
    import psycopg2
    import cv2
    import numpy as np
except ImportError as e:
    print(f"Import error: {e}")
    print("Please ensure all dependencies are installed")
    sys.exit(1)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def test_video_files():
    """Test if video files are available"""
    print("🎥 Testing video files...")

    if not os.path.exists(VIDEO_DIR):
        print(f"❌ Video directory not found: {VIDEO_DIR}")
        return False

    video_extensions = ['.avi', '.mp4', '.mov', '.mkv']
    video_files = [f for f in os.listdir(VIDEO_DIR)
                   if any(f.lower().endswith(ext) for ext in video_extensions)]

    if len(video_files) < 2:
        print(f"❌ Need at least 2 video files, found {len(video_files)}")
        return False

    print(f"✅ Found {len(video_files)} video files")

    # Test if we can read the first video
    try:
        test_video = os.path.join(VIDEO_DIR, video_files[0])
        cap = cv2.VideoCapture(test_video)

        if not cap.isOpened():
            print(f"❌ Cannot open video file: {test_video}")
            return False

        ret, frame = cap.read()
        if not ret:
            print(f"❌ Cannot read frame from video: {test_video}")
            return False

        cap.release()
        print(f"✅ Successfully tested video file: {video_files[0]}")

    except Exception as e:
        print(f"❌ Error testing video: {e}")
        return False

    return True


def test_database_connection():
    """Test database connectivity"""
    print("🗃️  Testing database connection...")

    try:
        conn = psycopg2.connect(
            host=DB_HOST,
            port=DB_PORT,
            database=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD
        )

        cursor = conn.cursor()
        cursor.execute("SELECT version();")
        version = cursor.fetchone()[0]

        # Test if tables exist
        cursor.execute("""
            SELECT table_name 
            FROM information_schema.tables 
            WHERE table_schema = 'public' 
            AND table_name IN ('vehicle_detections', 'vehicle_stats');
        """)

        tables = cursor.fetchall()
        table_names = [table[0] for table in tables]

        cursor.close()
        conn.close()

        print(f"✅ Database connection successful")
        print(f"   PostgreSQL version: {version.split(',')[0]}")
        print(f"   Tables found: {table_names}")

        if 'vehicle_detections' not in table_names:
            print("⚠️  Warning: vehicle_detections table not found")

        return True

    except Exception as e:
        print(f"❌ Database connection failed: {e}")
        return False


def test_yolo_model():
    """Test YOLO model loading"""
    print("🧠 Testing YOLO model...")

    try:
        from ultralytics import YOLO

        # Try to load the model
        if os.path.exists(YOLO_MODEL_PATH):
            model = YOLO(YOLO_MODEL_PATH)
            print(f"✅ YOLO model loaded from: {YOLO_MODEL_PATH}")
        else:
            # Try to download the model
            model = YOLO(YOLO_MODEL_NAME)
            print(f"✅ YOLO model downloaded: {YOLO_MODEL_NAME}")

        # Test inference on a dummy image
        dummy_image = np.zeros((640, 640, 3), dtype=np.uint8)
        results = model(dummy_image, verbose=False)

        print("✅ YOLO inference test successful")
        return True

    except ImportError:
        print("❌ ultralytics not available")
        return False
    except Exception as e:
        print(f"❌ YOLO model test failed: {e}")
        return False


def test_kafka_connectivity():
    """Test Kafka connectivity"""
    print("📨 Testing Kafka connectivity...")

    try:
        from kafka import KafkaProducer, KafkaConsumer
        from kafka.errors import KafkaError

        # Try to create a producer
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: str(v).encode('utf-8'),
            timeout_ms=5000
        )

        # Send a test message
        future = producer.send('test-topic', 'test-message')
        producer.flush()
        producer.close()

        print("✅ Kafka producer test successful")
        return True

    except ImportError:
        print("❌ kafka-python not available")
        return False
    except Exception as e:
        print(f"❌ Kafka connectivity test failed: {e}")
        return False


def test_spark_connectivity():
    """Test Spark connectivity (basic check)"""
    print("⚡ Testing Spark availability...")

    try:
        from pyspark.sql import SparkSession

        # Try to create a minimal Spark session
        spark = SparkSession.builder \
            .appName("VehicleCountingTest") \
            .config("spark.sql.adaptive.enabled", "false") \
            .getOrCreate()

        # Test basic functionality
        df = spark.range(5)
        count = df.count()

        spark.stop()

        print(
            f"✅ Spark session test successful (created DataFrame with {count} rows)")
        return True

    except ImportError:
        print("❌ pyspark not available")
        return False
    except Exception as e:
        print(f"❌ Spark test failed: {e}")
        return False


def test_system_configuration():
    """Test system configuration"""
    print("⚙️  Testing system configuration...")

    errors = validate_config()

    if errors:
        print("❌ Configuration validation failed:")
        for error in errors:
            print(f"   - {error}")
        return False

    print("✅ System configuration valid")

    # Print key configuration
    print(f"   - Max videos: {MAX_VIDEOS}")
    print(f"   - FPS limit: {FPS_LIMIT}")
    print(f"   - YOLO model: {YOLO_MODEL_NAME}")
    print(f"   - Confidence threshold: {DETECTION_CONFIDENCE_THRESHOLD}")

    return True


def main():
    """Run all tests"""
    print("🚗 Vehicle Counting System - Test Suite")
    print("=" * 50)
    print(f"Test started at: {datetime.now()}")
    print()

    tests = [
        ("System Configuration", test_system_configuration),
        ("Video Files", test_video_files),
        ("Database Connection", test_database_connection),
        ("YOLO Model", test_yolo_model),
        ("Kafka Connectivity", test_kafka_connectivity),
        ("Spark Connectivity", test_spark_connectivity),
    ]

    results = {}

    for test_name, test_func in tests:
        try:
            results[test_name] = test_func()
        except Exception as e:
            print(f"❌ {test_name} test crashed: {e}")
            results[test_name] = False
        print()

    # Summary
    print("Test Summary:")
    print("-" * 30)

    passed = 0
    for test_name, result in results.items():
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"{test_name:<25} {status}")
        if result:
            passed += 1

    print()
    print(f"Tests passed: {passed}/{len(tests)}")

    if passed == len(tests):
        print("🎉 All tests passed! System is ready.")
        return 0
    else:
        print("⚠️  Some tests failed. Please check the issues above.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
