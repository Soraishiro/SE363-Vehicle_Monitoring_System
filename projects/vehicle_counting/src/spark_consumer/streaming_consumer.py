"""
Spark Structured Streaming Consumer for Vehicle Detection
Uses YOLO model with pandas_udf for real-time vehicle counting
"""

import os
import json
import base64
import logging
from datetime import datetime
from typing import Iterator, Dict, List
import pandas as pd
import numpy as np
import cv2

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.pandas.functions import pandas_udf
import psycopg2
from psycopg2.extras import Json

# YOLO imports
try:
    from ultralytics import YOLO
except ImportError:
    YOLO = None

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Define schema for input data
INPUT_SCHEMA = StructType([
    StructField("video_source", StringType(), True),
    StructField("frame_id", IntegerType(), True),
    StructField("timestamp", StringType(), True),
    StructField("frame_data", StringType(), True),
    StructField("frame_width", IntegerType(), True),
    StructField("frame_height", IntegerType(), True)
])

# Define schema for YOLO output
OUTPUT_SCHEMA = StructType([
    StructField("video_source", StringType(), True),
    StructField("frame_timestamp", TimestampType(), True),
    StructField("vehicle_count", IntegerType(), True),
    StructField("vehicle_types", StringType(), True),  # JSON string
    StructField("detection_confidence", DoubleType(), True),
    StructField("bbox_data", StringType(), True)  # JSON string
])


class VehicleDetector:
    """Vehicle detection using YOLO model"""

    def __init__(self, model_path: str = None):
        if model_path is None:
            # Try to find model in common locations
            candidates = [
                globals().get('MODEL_PATH'),
                "yolo11n.pt",
                "/opt/bitnami/spark/models/yolo11n.pt",
                "/opt/airflow/models/yolo11n.pt"
            ]
            for candidate in candidates:
                if candidate and os.path.exists(candidate):
                    self.model_path = candidate
                    break
            else:
                self.model_path = "yolo11n.pt" # Fallback
        else:
            self.model_path = model_path
        self.model = None
        self.vehicle_classes = {
            2: 'car',
            3: 'motorcycle',
            5: 'bus',
            7: 'truck'
        }
        self._load_model()

    def _load_model(self):
        """Load YOLO model"""
        try:
            if YOLO is None:
                raise ImportError("ultralytics not available")

            self.model = YOLO(self.model_path)
            logger.info(f"Loaded YOLO model: {self.model_path}")
        except Exception as e:
            logger.error(f"Failed to load YOLO model: {e}")
            self.model = None

    def detect_vehicles(self, frame: np.ndarray) -> Dict:
        """
        Detect vehicles in frame

        Args:
            frame: OpenCV frame

        Returns:
            Dictionary with detection results
        """
        if self.model is None:
            return {
                'vehicle_count': 0,
                'vehicle_types': {},
                'avg_confidence': 0.0,
                'bboxes': []
            }

        try:
            # Run YOLO detection
            results = self.model(frame, verbose=False)

            vehicle_detections = []
            vehicle_types = {}
            confidences = []

            for result in results:
                boxes = result.boxes
                if boxes is not None:
                    for box in boxes:
                        class_id = int(box.cls[0])
                        confidence = float(box.conf[0])

                        if class_id in self.vehicle_classes and confidence > 0.5:
                            vehicle_type = self.vehicle_classes[class_id]
                            vehicle_types[vehicle_type] = vehicle_types.get(
                                vehicle_type, 0) + 1
                            confidences.append(confidence)

                            # Get bounding box coordinates
                            x1, y1, x2, y2 = box.xyxy[0].cpu().numpy()
                            vehicle_detections.append({
                                'type': vehicle_type,
                                'confidence': confidence,
                                'bbox': [float(x1), float(y1), float(x2), float(y2)]
                            })

            return {
                'vehicle_count': len(vehicle_detections),
                'vehicle_types': vehicle_types,
                'avg_confidence': np.mean(confidences) if confidences else 0.0,
                'bboxes': vehicle_detections
            }

        except Exception as e:
            logger.error(f"Error in vehicle detection: {e}")
            return {
                'vehicle_count': 0,
                'vehicle_types': {},
                'avg_confidence': 0.0,
                'bboxes': []
            }


# Global detector instance (initialized once per executor)
detector = None


def get_detector():
    """Get or create detector instance"""
    global detector
    if detector is None:
        detector = VehicleDetector()
    return detector


@pandas_udf(returnType=OUTPUT_SCHEMA, functionType=PandasUDFType.GROUPED_MAP)
def process_frames_batch(frames_df: pd.DataFrame) -> pd.DataFrame:
    """
    Process batch of frames with YOLO detection

    Args:
        frames_df: DataFrame with frame data

    Returns:
        DataFrame with detection results
    """
    import base64  # Import inside UDF for worker scope
    import json
    import cv2
    import numpy as np
    
    detector = get_detector()
    results = []

    for _, row in frames_df.iterrows():
        try:
            # Decode frame
            frame_data = base64.b64decode(row['frame_data'])
            frame_array = np.frombuffer(frame_data, dtype=np.uint8)
            frame = cv2.imdecode(frame_array, cv2.IMREAD_COLOR)

            if frame is None:
                continue

            # Detect vehicles
            detection_result = detector.detect_vehicles(frame)

            # Parse timestamp
            frame_timestamp = pd.to_datetime(row['timestamp'])

            results.append({
                'video_source': row['video_source'],
                'frame_timestamp': frame_timestamp,
                'vehicle_count': detection_result['vehicle_count'],
                'vehicle_types': json.dumps(detection_result['vehicle_types']),
                'detection_confidence': detection_result['avg_confidence'],
                'bbox_data': json.dumps(detection_result['bboxes'])
            })

        except Exception as e:
            logger.error(f"Error processing frame: {e}")
            continue

    return pd.DataFrame(results)


class DatabaseWriter:
    """Write results to PostgreSQL database"""

    def __init__(self,
                 host: str = None,
                 port: int = None,
                 database: str = None,
                 user: str = None,
                 password: str = None):
        from dotenv import load_dotenv
        import os

        load_dotenv()

        self.connection_params = {
            'host': host or os.getenv("DB_HOST", "postgres_vehicle"),
            'port': int(port or os.getenv("DB_PORT", 5432)),
            'database': database or os.getenv("DB_NAME", "vehicle_counting"),
            'user': user or os.getenv("DB_USER", "vehicle_user"),
            'password': password or os.getenv("DB_PASSWORD", "vehicle_pass")
        }

    def write_detections(self, batch_df, batch_id):
        """Write detection results to database"""
        try:
            conn = psycopg2.connect(**self.connection_params)
            cursor = conn.cursor()

            # Convert to pandas for easier processing
            pandas_df = batch_df.toPandas()

            for _, row in pandas_df.iterrows():
                cursor.execute("""
                    INSERT INTO vehicle_detections 
                    (video_source, frame_timestamp, vehicle_count, vehicle_types, 
                     detection_confidence, bbox_data)
                    VALUES (%s, %s, %s, %s, %s, %s)
                """, (
                    row['video_source'],
                    row['frame_timestamp'],
                    row['vehicle_count'],
                    Json(json.loads(row['vehicle_types'])),
                    row['detection_confidence'],
                    Json(json.loads(row['bbox_data']))
                ))

            conn.commit()
            cursor.close()
            conn.close()

            logger.info(
                f"Batch {batch_id}: Wrote {len(pandas_df)} detections to database")

        except Exception as e:
            logger.error(f"Error writing to database: {e}")


def create_spark_session():
    """Create Spark session with required packages"""
    return SparkSession.builder \
        .appName("VehicleCountingStreaming") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "org.postgresql:postgresql:42.7.0") \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoint") \
        .getOrCreate()


def main():
    """Main streaming function"""
    # Create Spark session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--model-path", default="/opt/bitnami/spark/models/yolo11n.pt", help="Path to YOLO model")
    args = parser.parse_args()

    # Set model path in global scope for the UDF to use (via get_detector)
    # Note: This is a bit hacky for distributed systems. A better way is to broadcast or use SparkConf.
    # However, since we are modifying the code, let's just update the VehicleDetector class to look in the right place.
    global MODEL_PATH
    MODEL_PATH = args.model_path

    # Read from Kafka
    kafka_df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "vehicle-frames") \
        .option("startingOffsets", "latest") \
        .option("maxOffsetsPerTrigger", 100) \
        .load()

    # Parse JSON data
    parsed_df = kafka_df.select(
        from_json(col("value").cast("string"), INPUT_SCHEMA).alias("data")
    ).select("data.*")

    # Group by video source and apply YOLO detection
    detected_df = parsed_df \
        .groupBy(window(col("timestamp"), "10 seconds"), col("video_source")) \
        .apply(process_frames_batch)

    # Create database writer
    db_writer = DatabaseWriter()

    # Write to database
    query = detected_df \
        .writeStream \
        .outputMode("append") \
        .foreachBatch(db_writer.write_detections) \
        .trigger(processingTime='10 seconds') \
        .start()

    logger.info("Started vehicle counting streaming job")

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Stopping streaming job...")
        query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
