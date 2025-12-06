"""
Video Producer for Kafka Streaming
Sends video frames from multiple video sources to Kafka topics
"""
import cv2
import json
import base64
import time
import logging
from kafka import KafkaProducer
from kafka.errors import KafkaError
import argparse
import os
from datetime import datetime
import threading
from typing import List, Dict
import numpy as np

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class VideoProducer:
    def __init__(self, kafka_servers: str = 'localhost:9092', topic: str = 'vehicle-frames'):
        """
        Initialize the video producer

        Args:
            kafka_servers: Kafka bootstrap servers
            topic: Kafka topic to send frames to
        """
        self.kafka_servers = kafka_servers
        self.topic = topic
        self.producer = None
        self.is_running = False

        self._connect_kafka()

    def _connect_kafka(self):
        """Connect to Kafka cluster"""
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=self.kafka_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode(
                    'utf-8') if isinstance(k, str) else k,
                max_request_size=10485760,  # 10MB
                buffer_memory=67108864,     # 64MB
                batch_size=65536,           # 64KB
                linger_ms=10,
                retries=3
            )
            logger.info(f"Connected to Kafka servers: {self.kafka_servers}")
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {e}")
            raise

    def encode_frame(self, frame: np.ndarray) -> str:
        """
        Encode frame to base64 string

        Args:
            frame: OpenCV frame (numpy array)

        Returns:
            Base64 encoded string
        """
        # Resize frame to reduce message size
        height, width = frame.shape[:2]
        if width > 640:
            scale = 640 / width
            new_width = int(width * scale)
            new_height = int(height * scale)
            frame = cv2.resize(frame, (new_width, new_height))

        # Encode frame
        _, buffer = cv2.imencode('.jpg', frame, [cv2.IMWRITE_JPEG_QUALITY, 70])
        frame_base64 = base64.b64encode(buffer).decode('utf-8')

        return frame_base64

    def send_frame(self, video_source: str, frame: np.ndarray, frame_id: int, timestamp: datetime):
        """
        Send frame to Kafka topic

        Args:
            video_source: Source identifier (video file name)
            frame: OpenCV frame
            frame_id: Frame sequence number
            timestamp: Frame timestamp
        """
        try:
            frame_base64 = self.encode_frame(frame)

            message = {
                'video_source': video_source,
                'frame_id': frame_id,
                'timestamp': timestamp.isoformat(),
                'frame_data': frame_base64,
                'frame_width': frame.shape[1],
                'frame_height': frame.shape[0]
            }

            # Send message with video source as key for partitioning
            future = self.producer.send(
                self.topic,
                key=video_source,
                value=message
            )

            # Non-blocking callback
            future.add_callback(self._on_send_success)
            future.add_errback(self._on_send_error)

        except Exception as e:
            logger.error(f"Error sending frame: {e}")

    def _on_send_success(self, record_metadata):
        """Callback for successful send"""
        logger.debug(
            f"Frame sent to {record_metadata.topic}:{record_metadata.partition}:{record_metadata.offset}")

    def _on_send_error(self, exception):
        """Callback for send error"""
        logger.error(f"Failed to send frame: {exception}")

    def process_video(self, video_path: str, fps_limit: int = 10, loop: bool = True):
        """
        Process single video file and send frames to Kafka

        Args:
            video_path: Path to video file
            fps_limit: Limit FPS to reduce load
            loop: Whether to loop the video
        """
        video_source = os.path.basename(video_path)
        logger.info(f"Starting to process video: {video_source}")

        cap = cv2.VideoCapture(video_path)
        if not cap.isOpened():
            logger.error(f"Could not open video: {video_path}")
            return

        # Get video properties
        original_fps = cap.get(cv2.CAP_PROP_FPS)
        frame_skip = max(1, int(original_fps / fps_limit))

        frame_id = 0

        try:
            while self.is_running:
                ret, frame = cap.read()

                if not ret:
                    if loop:
                        # Reset to beginning
                        cap.set(cv2.CAP_PROP_POS_FRAMES, 0)
                        logger.info(f"Looping video: {video_source}")
                        continue
                    else:
                        break

                # Skip frames to match desired FPS
                if frame_id % frame_skip == 0:
                    timestamp = datetime.now()
                    self.send_frame(video_source, frame, frame_id, timestamp)

                    # Control sending rate
                    time.sleep(1.0 / fps_limit)

                frame_id += 1

        except KeyboardInterrupt:
            logger.info(f"Interrupted processing of {video_source}")
        finally:
            cap.release()
            logger.info(f"Finished processing video: {video_source}")

    def process_multiple_videos(self, video_paths: List[str], fps_limit: int = 10, loop: bool = True):
        """
        Process multiple videos simultaneously using threads

        Args:
            video_paths: List of video file paths
            fps_limit: Limit FPS to reduce load
            loop: Whether to loop videos
        """
        self.is_running = True
        threads = []

        for video_path in video_paths:
            if os.path.exists(video_path):
                thread = threading.Thread(
                    target=self.process_video,
                    args=(video_path, fps_limit, loop),
                    daemon=True
                )
                threads.append(thread)
                thread.start()
                logger.info(
                    f"Started thread for video: {os.path.basename(video_path)}")
            else:
                logger.warning(f"Video file not found: {video_path}")

        try:
            # Wait for all threads
            for thread in threads:
                thread.join()
        except KeyboardInterrupt:
            logger.info("Stopping all video processing...")
            self.is_running = False

            # Wait for threads to finish gracefully
            for thread in threads:
                thread.join(timeout=5.0)

    def close(self):
        """Close the producer"""
        self.is_running = False
        if self.producer:
            self.producer.flush()
            self.producer.close()
            logger.info("Kafka producer closed")


def main():
    parser = argparse.ArgumentParser(
        description='Video Producer for Kafka Streaming')
    parser.add_argument('--video-dir', required=True,
                        help='Directory containing video files')
    parser.add_argument(
        '--kafka-servers', default='localhost:9092', help='Kafka bootstrap servers')
    parser.add_argument(
        '--topic', default='vehicle-frames', help='Kafka topic')
    parser.add_argument('--fps-limit', type=int, default=10,
                        help='FPS limit for processing')
    parser.add_argument('--max-videos', type=int, default=5,
                        help='Maximum number of videos to process')
    parser.add_argument('--loop', action='store_true',
                        help='Loop videos when finished')

    args = parser.parse_args()

    # Find video files
    video_extensions = ['.avi', '.mp4', '.mov', '.mkv']
    video_files = []

    for file in os.listdir(args.video_dir):
        if any(file.lower().endswith(ext) for ext in video_extensions):
            video_files.append(os.path.join(args.video_dir, file))

    if not video_files:
        logger.error(f"No video files found in {args.video_dir}")
        return

    # Limit number of videos
    video_files = video_files[:args.max_videos]
    logger.info(f"Found {len(video_files)} video files to process")

    # Create producer and start processing
    producer = VideoProducer(
        kafka_servers=args.kafka_servers, topic=args.topic)

    try:
        producer.process_multiple_videos(
            video_files, args.fps_limit, args.loop)
    except KeyboardInterrupt:
        logger.info("Shutting down producer...")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
