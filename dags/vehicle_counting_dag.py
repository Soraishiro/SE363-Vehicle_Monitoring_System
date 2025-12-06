"""
Airflow DAG for Vehicle Counting Real-time Streaming System
Orchestrates the entire lifecycle: start producers, consumers, monitoring, and cleanup
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.bash_operator import BashOperator
from airflow.operators.dummy_operator import DummyOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago
from airflow.models import Variable
import subprocess
import psycopg2
import logging
import time
import os

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Default arguments
default_args = {
    'owner': 'data-engineering-team',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# DAG definition
dag = DAG(
    'vehicle_counting_realtime_system',
    default_args=default_args,
    description='Real-time Vehicle Counting System with Kafka-Spark-Streamlit',
    schedule_interval=None,  # Manual trigger or external trigger
    catchup=False,
    max_active_runs=1,
    tags=['streaming', 'vehicle-counting', 'kafka', 'spark', 'yolo']
)

# Configuration
PROJECT_DIR = '/opt/airflow/projects/vehicle_counting'
VIDEO_DIR = f'{PROJECT_DIR}/data/video'
MODELS_DIR = '/opt/airflow/models'


def check_prerequisites(**context):
    """Check if all prerequisites are met"""
    logger.info("Checking system prerequisites...")

    # Check if video files exist
    if not os.path.exists(VIDEO_DIR):
        raise FileNotFoundError(f"Video directory not found: {VIDEO_DIR}")

    video_files = [f for f in os.listdir(VIDEO_DIR) if f.endswith('.avi')]
    if len(video_files) < 2:
        raise FileNotFoundError(
            f"Need at least 2 video files, found {len(video_files)}")

    logger.info(f"Found {len(video_files)} video files")

    # Check if YOLO model exists
    yolo_model_path = f'{MODELS_DIR}/yolo11n.pt'
    if not os.path.exists(yolo_model_path):
        logger.info("YOLO model not found, will be downloaded automatically")

    # Check database connection
    try:
        conn = psycopg2.connect(
            host='postgres_vehicle',
            port=5432,
            database='vehicle_counting',
            user='vehicle_user',
            password='vehicle_pass'
        )
        conn.close()
        logger.info("Database connection successful")
    except Exception as e:
        raise ConnectionError(f"Database connection failed: {e}")

    logger.info("All prerequisites checked successfully")


def download_yolo_model(**context):
    """Download YOLO model if not exists"""
    import requests

    model_path = f'{MODELS_DIR}/yolo11n.pt'

    if os.path.exists(model_path):
        logger.info("YOLO model already exists")
        return

    logger.info("Downloading YOLO11n model...")

    try:
        # Create models directory if not exists
        os.makedirs(MODELS_DIR, exist_ok=True)

        # Download YOLO model (this is a placeholder - in reality, ultralytics will download it automatically)
        from ultralytics import YOLO
        # This will download the model automatically
        model = YOLO('yolo11n.pt')
        model.save(model_path)

        logger.info(f"YOLO model downloaded to {model_path}")

    except Exception as e:
        logger.error(f"Failed to download YOLO model: {e}")
        # Continue without model - it will be downloaded by ultralytics during runtime
        pass


def setup_kafka_topics(**context):
    """Setup Kafka topics for streaming"""
    logger.info("Setting up Kafka topics...")

    # Create topics if they don't exist
    create_topic_cmd = """
    docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
        --create --if-not-exists --topic vehicle-frames \
        --partitions 3 --replication-factor 1
    """

    try:
        result = subprocess.run(
            create_topic_cmd, shell=True, capture_output=True, text=True)
        if result.returncode == 0:
            logger.info("Kafka topic 'vehicle-frames' created/verified")
        else:
            logger.warning(f"Kafka topic creation warning: {result.stderr}")
    except Exception as e:
        logger.error(f"Failed to create Kafka topic: {e}")
        raise


def start_video_producers(**context):
    """Start video producers in background"""
    logger.info("Starting video producers...")

    producer_script = f'{PROJECT_DIR}/src/kafka_producer/video_producer.py'

    cmd = [
        'python', producer_script,
        '--video-dir', VIDEO_DIR,
        '--kafka-servers', 'kafka:9092',
        '--topic', 'vehicle-frames',
        '--fps-limit', '5',
        '--max-videos', '3',
        '--loop'
    ]

    try:
        # Start producer in background
        process = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=PROJECT_DIR
        )

        # Store process ID for later cleanup
        context['task_instance'].xcom_push(
            key='producer_pid', value=process.pid)

        logger.info(f"Video producer started with PID: {process.pid}")

        # Give it a moment to start
        time.sleep(10)

        # Check if process is still running
        if process.poll() is None:
            logger.info("Video producer is running successfully")
        else:
            stdout, stderr = process.communicate()
            logger.error(f"Video producer failed to start: {stderr.decode()}")
            raise RuntimeError("Video producer failed to start")

    except Exception as e:
        logger.error(f"Failed to start video producer: {e}")
        raise


def start_spark_consumer(**context):
    """Start Spark Structured Streaming consumer"""
    logger.info("Starting Spark consumer...")

    consumer_script = '/opt/bitnami/spark/work/vehicle_counting/src/spark_consumer/streaming_consumer.py'

    # Submit Spark job using docker exec to run spark-submit inside the spark-master container
    cmd = [
        'docker', 'exec', 'spark-master',
        'spark-submit',
        '--master', 'spark://spark-master:7077',
        '--packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.0',
        '--driver-memory', '512m',
        '--executor-memory', '2g',
        '--num-executors', '1',
        '--conf', 'spark.driver.host=spark-master',
        consumer_script,
        '--model-path', '/opt/bitnami/spark/models/yolo11n.pt'
    ]

    try:
        # Start consumer in background
        process = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )

        # Store process ID for later cleanup
        context['task_instance'].xcom_push(
            key='consumer_pid', value=process.pid)

        logger.info(f"Spark consumer started with PID: {process.pid}")

        # Give it a moment to start
        time.sleep(30)

        # Check if process is still running
        if process.poll() is None:
            logger.info("Spark consumer is running successfully")
        else:
            stdout, stderr = process.communicate()
            logger.error(f"Spark consumer failed to start: {stderr.decode()}")
            raise RuntimeError("Spark consumer failed to start")

    except Exception as e:
        logger.error(f"Failed to start Spark consumer: {e}")
        raise


def monitor_system(**context):
    """Monitor the system and log statistics"""
    logger.info("Monitoring system...")

    try:
        conn = psycopg2.connect(
            host='postgres_vehicle',
            port=5432,
            database='vehicle_counting',
            user='vehicle_user',
            password='vehicle_pass'
        )

        cursor = conn.cursor()

        # Check recent detections
        cursor.execute("""
            SELECT 
                COUNT(*) as total_detections,
                COUNT(DISTINCT video_source) as unique_sources,
                AVG(vehicle_count) as avg_vehicles,
                MAX(processing_timestamp) as last_processed
            FROM vehicle_detections 
            WHERE processing_timestamp >= NOW() - INTERVAL '10 minutes'
        """)

        result = cursor.fetchone()

        if result:
            total_detections, unique_sources, avg_vehicles, last_processed = result

            logger.info(f"System Status:")
            logger.info(
                f"  - Total detections (last 10 min): {total_detections}")
            logger.info(f"  - Unique video sources: {unique_sources}")
            avg_vehicles_val = avg_vehicles if avg_vehicles is not None else 0.0
            logger.info(f"  - Average vehicles per frame: {avg_vehicles_val:.2f}")
            logger.info(f"  - Last processed: {last_processed}")

            # Store metrics in XCom for downstream tasks
            context['task_instance'].xcom_push(
                key='total_detections', value=total_detections)
            context['task_instance'].xcom_push(
                key='unique_sources', value=unique_sources)
            context['task_instance'].xcom_push(
                key='avg_vehicles', value=float(avg_vehicles) if avg_vehicles else 0.0)

        cursor.close()
        conn.close()

    except Exception as e:
        logger.error(f"Error monitoring system: {e}")
        raise


def cleanup_system(**context):
    """Cleanup processes and resources"""
    logger.info("Cleaning up system...")

    try:
        # Get process IDs from XCom
        producer_pid = context['task_instance'].xcom_pull(
            key='producer_pid', task_ids='start_video_producers')
        consumer_pid = context['task_instance'].xcom_pull(
            key='consumer_pid', task_ids='start_spark_consumer')

        # Terminate processes
        if producer_pid:
            try:
                subprocess.run(
                    ['kill', '-TERM', str(producer_pid)], check=False)
                logger.info(f"Terminated video producer (PID: {producer_pid})")
            except:
                pass

        if consumer_pid:
            try:
                subprocess.run(
                    ['kill', '-TERM', str(consumer_pid)], check=False)
                logger.info(f"Terminated Spark consumer (PID: {consumer_pid})")
            except:
                pass

        # Additional cleanup can be added here
        logger.info("System cleanup completed")

    except Exception as e:
        logger.error(f"Error during cleanup: {e}")
        # Don't raise - cleanup should not fail the DAG


# Task definitions
start_task = DummyOperator(
    task_id='start',
    dag=dag
)

check_prerequisites_task = PythonOperator(
    task_id='check_prerequisites',
    python_callable=check_prerequisites,
    dag=dag
)

download_model_task = PythonOperator(
    task_id='download_yolo_model',
    python_callable=download_yolo_model,
    dag=dag
)

setup_kafka_task = PythonOperator(
    task_id='setup_kafka_topics',
    python_callable=setup_kafka_topics,
    dag=dag
)

start_producers_task = PythonOperator(
    task_id='start_video_producers',
    python_callable=start_video_producers,
    dag=dag
)

start_consumer_task = PythonOperator(
    task_id='start_spark_consumer',
    python_callable=start_spark_consumer,
    dag=dag
)

# Wait for system to process some data
wait_task = BashOperator(
    task_id='wait_for_processing',
    bash_command='sleep 60',  # Wait 1 minute for data to flow
    dag=dag
)

monitor_task = PythonOperator(
    task_id='monitor_system',
    python_callable=monitor_system,
    dag=dag
)

# Keep system running for specified duration
run_duration_task = BashOperator(
    task_id='run_system',
    # Default 5 minutes
    bash_command='sleep {{ var.value.get("vehicle_counting_duration", "300") }}',
    dag=dag
)

cleanup_task = PythonOperator(
    task_id='cleanup_system',
    python_callable=cleanup_system,
    trigger_rule='all_done',  # Run even if upstream tasks fail
    dag=dag
)

end_task = DummyOperator(
    task_id='end',
    dag=dag
)

# Task dependencies
start_task >> check_prerequisites_task >> [
    download_model_task, setup_kafka_task]
[download_model_task, setup_kafka_task] >> start_producers_task
start_producers_task >> start_consumer_task >> wait_task
wait_task >> monitor_task >> run_duration_task
run_duration_task >> cleanup_task >> end_task
