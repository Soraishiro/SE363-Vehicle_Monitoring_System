"""
Real-time Vehicle Counting Dashboard
Streamlit app for visualizing vehicle detection results, system health, and manual inference.
"""
import streamlit as st
import pandas as pd
import numpy as np
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import psycopg2
import json
from datetime import datetime, timedelta
import time
import logging
import cv2
from PIL import Image
import tempfile
import os
from ground_truth import TrafficGroundTruth
from sklearn.metrics import confusion_matrix, classification_report
import seaborn as sns
import matplotlib.pyplot as plt

# Try to import YOLO for manual inference
try:
    from ultralytics import YOLO
    YOLO_AVAILABLE = True
except ImportError:
    YOLO_AVAILABLE = False

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Page configuration
st.set_page_config(
    page_title="Vehicle Counting System",
    page_icon="🚗",
    layout="wide",
    initial_sidebar_state="expanded"
)

class DatabaseConnection:
    """Database connection handler"""

    def __init__(self):
        self.connection_params = {
            'host': 'postgres_vehicle',
            'port': 5432,
            'database': 'vehicle_counting',
            'user': 'vehicle_user',
            'password': 'vehicle_pass'
        }

    @st.cache_data(ttl=30)
    def get_realtime_data(_self, time_window_hours: int = 1):
        """Get real-time vehicle detection data"""
        try:
            conn = psycopg2.connect(**_self.connection_params)
            query = """
            SELECT 
                video_source,
                frame_timestamp,
                vehicle_count,
                vehicle_types,
                detection_confidence,
                processing_timestamp,
                bbox_data
            FROM vehicle_detections 
            WHERE frame_timestamp >= NOW() - INTERVAL '%s hours'
            ORDER BY frame_timestamp DESC
            LIMIT 2000
            """
            df = pd.read_sql_query(query, conn, params=[time_window_hours])
            conn.close()
            return df
        except Exception as e:
            logger.error(f"Database error: {e}")
            return pd.DataFrame()

    @st.cache_data(ttl=60)
    def get_aggregated_stats(_self, time_window_hours: int = 24):
        """Get aggregated statistics"""
        try:
            conn = psycopg2.connect(**_self.connection_params)
            query = """
            SELECT 
                video_source,
                DATE_TRUNC('hour', frame_timestamp) as hour_timestamp,
                AVG(vehicle_count) as avg_vehicles,
                MAX(vehicle_count) as max_vehicles,
                COUNT(*) as frame_count
            FROM vehicle_detections 
            WHERE frame_timestamp >= NOW() - INTERVAL '%s hours'
            GROUP BY video_source, DATE_TRUNC('hour', frame_timestamp)
            ORDER BY hour_timestamp DESC
            """
            df = pd.read_sql_query(query, conn, params=[time_window_hours])
            conn.close()
            return df
        except Exception as e:
            logger.error(f"Database error: {e}")
            return pd.DataFrame()

def process_vehicle_types(df):
    """Process vehicle types JSON data"""
    if df.empty:
        return pd.DataFrame()
    
    vehicle_type_data = []
    for _, row in df.iterrows():
        try:
            vehicle_types = json.loads(row['vehicle_types']) if isinstance(row['vehicle_types'], str) else row['vehicle_types']
            for vehicle_type, count in vehicle_types.items():
                vehicle_type_data.append({
                    'video_source': row['video_source'],
                    'frame_timestamp': row['frame_timestamp'],
                    'vehicle_type': vehicle_type,
                    'count': count
                })
        except:
            continue
    return pd.DataFrame(vehicle_type_data)

# --- Chart Functions ---

def create_realtime_chart(df):
    if df.empty: return go.Figure()
    df['minute'] = df['frame_timestamp'].dt.floor('min')
    minute_data = df.groupby(['video_source', 'minute'])['vehicle_count'].mean().reset_index()
    fig = px.line(minute_data, x='minute', y='vehicle_count', color='video_source',
                  title='Real-time Vehicle Count', labels={'minute': 'Time', 'vehicle_count': 'Count'})
    fig.update_layout(height=350, margin=dict(l=20, r=20, t=40, b=20))
    return fig

def create_hourly_stats_chart(df):
    if df.empty: return go.Figure()
    fig = px.bar(df, x='hour_timestamp', y='avg_vehicles', color='video_source',
                 title='Avg Vehicles/Hour', labels={'hour_timestamp': 'Hour', 'avg_vehicles': 'Avg Count'})
    fig.update_layout(height=350, margin=dict(l=20, r=20, t=40, b=20))
    return fig

def create_vehicle_type_chart(df):
    if df.empty: return go.Figure()
    type_summary = df.groupby(['vehicle_type'])['count'].sum().reset_index()
    fig = px.pie(type_summary, values='count', names='vehicle_type', title='Vehicle Type Distribution', hole=0.4)
    fig.update_layout(height=350, margin=dict(l=20, r=20, t=40, b=20))
    return fig

def create_latency_chart(df):
    if df.empty: return go.Figure()
    # Calculate latency in seconds
    df['latency'] = (df['processing_timestamp'] - df['frame_timestamp']).dt.total_seconds()
    # Filter out negative latency (clock skew) or huge outliers
    df = df[(df['latency'] > 0) & (df['latency'] < 60)]
    
    fig = px.histogram(df, x='latency', nbins=50, title='System Latency Distribution (s)',
                       labels={'latency': 'Latency (seconds)'}, color_discrete_sequence=['#FFA15A'])
    fig.update_layout(height=350, margin=dict(l=20, r=20, t=40, b=20))
    return fig

def create_confidence_chart(df):
    if df.empty: return go.Figure()
    fig = px.histogram(df, x='detection_confidence', nbins=20, title='Detection Confidence Distribution',
                       labels={'detection_confidence': 'Confidence Score'}, color_discrete_sequence=['#00CC96'])
    fig.update_layout(height=350, margin=dict(l=20, r=20, t=40, b=20))
    return fig

# --- Main App ---

def main():
    st.title("🚗 Real-Time Vehicle Counting System")
    st.markdown("---")
    
    # Sidebar controls
    st.sidebar.title("⚙️ Controls")
    time_window = st.sidebar.selectbox("Time Window (Hours)", [1, 4, 12, 24], index=1)
    
    if st.sidebar.checkbox("Auto Refresh", value=False):
        refresh_interval = st.sidebar.slider("Refresh Interval (s)", 10, 300, 30, 10)
        time.sleep(refresh_interval)
        st.rerun()
    
    # DB Connection
    db = DatabaseConnection()
    
    # Load Data
    realtime_data = db.get_realtime_data(time_window)
    stats_data = db.get_aggregated_stats(time_window)
    
    if realtime_data.empty:
        st.warning("⚠️ No data found. Ensure the Airflow DAG is running and processing videos.")
        st.info("💡 Trigger the `vehicle_counting_realtime_system` DAG in Airflow to start processing.")
        return
    
    # ========================================
    # SECTION 1: METRICS & EVALUATION
    # ========================================
    st.header("📊 System Metrics & Performance")
    
    # Top-level metrics
    col1, col2, col3, col4 = st.columns(4)
    total_vehicles = realtime_data['vehicle_count'].sum()
    avg_vehicles = realtime_data['vehicle_count'].mean()
    avg_conf = realtime_data['detection_confidence'].mean()
    active_sources = realtime_data['video_source'].nunique()
    
    col1.metric("Total Vehicles Detected", f"{total_vehicles:,}")
    col2.metric("Avg Vehicles/Frame", f"{avg_vehicles:.1f}")
    col3.metric("Avg Confidence", f"{avg_conf:.2f}")
    col4.metric("Active Video Sources", active_sources)
    
    st.markdown("---")
    
    # Charts Row 1: Real-time trends
    st.subheader("📈 Real-Time Detection Trends")
    c1, c2 = st.columns(2)
    with c1:
        st.plotly_chart(create_realtime_chart(realtime_data), use_column_width=True)
    with c2:
        st.plotly_chart(create_hourly_stats_chart(stats_data), use_column_width=True)
    
    # Charts Row 2: Analysis
    st.subheader("🔍 Detection Analysis")
    c3, c4 = st.columns(2)
    
    vehicle_types = process_vehicle_types(realtime_data)
    with c3:
        st.plotly_chart(create_vehicle_type_chart(vehicle_types), use_column_width=True)
    
    with c4:
        st.plotly_chart(create_confidence_chart(realtime_data), use_column_width=True, key="confidence_analysis")
    
    # System Health Metrics
    st.subheader("🏥 System Health & Performance")
    
    # Calculate latency metrics
    realtime_data_copy = realtime_data.copy()
    realtime_data_copy['latency_seconds'] = (
        realtime_data_copy['processing_timestamp'] - realtime_data_copy['frame_timestamp']
    ).dt.total_seconds()
    
    # Filter valid latencies (positive values only)
    valid_latency = realtime_data_copy[realtime_data_copy['latency_seconds'] > 0]
    
    # Calculate throughput
    if len(realtime_data) > 1:
        time_span = (realtime_data['frame_timestamp'].max() - realtime_data['frame_timestamp'].min()).total_seconds()
        processing_span = (realtime_data['processing_timestamp'].max() - realtime_data['processing_timestamp'].min()).total_seconds()
        
        if time_span > 0:
            ingestion_fps = len(realtime_data) / time_span
        else:
            ingestion_fps = 0
            
        if processing_span > 0:
            processing_fps = len(realtime_data) / processing_span
        else:
            processing_fps = 0
    else:
        ingestion_fps = 0
        processing_fps = 0
    
    # Metrics row
    col_m1, col_m2, col_m3, col_m4 = st.columns(4)
    
    with col_m1:
        if len(valid_latency) > 0:
            avg_latency = valid_latency['latency_seconds'].mean()
            st.metric("Avg End-to-End Latency", f"{avg_latency:.2f}s", 
                     delta=f"Min: {valid_latency['latency_seconds'].min():.2f}s")
        else:
            st.metric("Avg End-to-End Latency", "N/A")
    
    with col_m2:
        if len(valid_latency) > 0:
            p95_latency = valid_latency['latency_seconds'].quantile(0.95)
            st.metric("P95 Latency", f"{p95_latency:.2f}s",
                     delta=f"Max: {valid_latency['latency_seconds'].max():.2f}s")
        else:
            st.metric("P95 Latency", "N/A")
    
    with col_m3:
        st.metric("Ingestion Throughput", f"{ingestion_fps:.2f} FPS",
                 delta="Frames/second from video")
    
    with col_m4:
        st.metric("Processing Throughput", f"{processing_fps:.2f} FPS",
                 delta="Frames/second to DB")
    
    st.markdown("---")
    
    # Charts row
    c5, c6 = st.columns(2)
    
    with c5:
        # Latency distribution
        if len(valid_latency) > 0:
            fig_latency = px.histogram(
                valid_latency, 
                x='latency_seconds', 
                nbins=50,
                title='End-to-End Latency Distribution',
                labels={'latency_seconds': 'Latency (seconds)', 'count': 'Frequency'},
                color_discrete_sequence=['#FFA15A']
            )
            fig_latency.update_layout(height=350, margin=dict(l=20, r=20, t=40, b=20))
            st.plotly_chart(fig_latency, use_column_width=True)
        else:
            st.info("No latency data available")
    
    with c6:
        # Latency over time
        if len(valid_latency) > 0:
            fig_latency_time = px.scatter(
                valid_latency,
                x='frame_timestamp',
                y='latency_seconds',
                color='video_source',
                title='Latency Over Time',
                labels={'frame_timestamp': 'Time', 'latency_seconds': 'Latency (s)'},
                opacity=0.6
            )
            fig_latency_time.update_layout(height=350, margin=dict(l=20, r=20, t=40, b=20))
            st.plotly_chart(fig_latency_time, use_column_width=True)
        else:
            st.info("No latency data available")
    
    # Additional metrics row
    c7, c8 = st.columns(2)
    
    with c7:
        st.plotly_chart(create_confidence_chart(realtime_data), use_column_width=True, key="confidence_health")
    
    with c8:
        # System performance summary
        st.markdown("### 📊 Performance Summary")
        
        # Data quality
        null_counts = realtime_data.isnull().sum().sum()
        st.metric("Data Integrity", "✅ Healthy" if null_counts == 0 else "⚠️ Issues", 
                 delta=f"{null_counts} missing values")
        
        # Processing efficiency
        if len(valid_latency) > 0:
            realtime_frames = len(valid_latency[valid_latency['latency_seconds'] < 5])
            realtime_pct = (realtime_frames / len(valid_latency)) * 100
            st.metric("Real-time Performance", f"{realtime_pct:.1f}%",
                     delta=f"{realtime_frames}/{len(valid_latency)} frames <5s latency")
        
        # Detection quality
        high_conf = len(realtime_data[realtime_data['detection_confidence'] > 0.7])
        conf_pct = (high_conf / len(realtime_data)) * 100 if len(realtime_data) > 0 else 0
        st.metric("High Confidence Detections", f"{conf_pct:.1f}%",
                 delta=f"{high_conf}/{len(realtime_data)} frames >0.7 confidence")
        
        st.info("💡 **Latency** = Time from frame capture to database insertion\n\n"
               "**Throughput** = Frames processed per second\n\n"
               "**Real-time** = Latency < 5 seconds")
    
    st.markdown("---")
    
    # ========================================
    # SECTION 1.5: GROUND TRUTH EVALUATION
    # ========================================
    st.header("🎯 Ground Truth Evaluation")
    st.markdown("Validation against TrafficDB density labels (Light/Medium/Heavy)")
    
    try:
        # Load ground truth
        gt = TrafficGroundTruth()
        gt_labels = gt.get_all_labels()
        
        # Aggregate vehicle counts by video source
        video_stats = realtime_data.groupby('video_source').agg({
            'vehicle_count': ['mean', 'std', 'max', 'min', 'count']
        }).reset_index()
        video_stats.columns = ['video_source', 'avg_vehicles', 'std_vehicles', 'max_vehicles', 'min_vehicles', 'frame_count']
        
        # Merge with ground truth
        eval_data = video_stats.merge(gt_labels, on='video_source', how='inner')
        
        if len(eval_data) > 0:
            # Metrics row
            col_e1, col_e2, col_e3, col_e4 = st.columns(4)
            
            with col_e1:
                st.metric("Videos with GT Labels", len(eval_data))
            
            with col_e2:
                # Calculate correlation
                correlation = eval_data['avg_vehicles'].corr(eval_data['class_numeric'])
                st.metric("Pearson Correlation", f"{correlation:.3f}",
                         delta="Count vs Density" if correlation > 0.5 else "Weak correlation")
            
            with col_e3:
                # Classify based on vehicle count thresholds
                # Define thresholds (can be tuned)
                light_threshold = eval_data['avg_vehicles'].quantile(0.33)
                heavy_threshold = eval_data['avg_vehicles'].quantile(0.67)
                
                def classify_density(avg_count):
                    if avg_count < light_threshold:
                        return 'light'
                    elif avg_count < heavy_threshold:
                        return 'medium'
                    else:
                        return 'heavy'
                
                eval_data['predicted_class'] = eval_data['avg_vehicles'].apply(classify_density)
                accuracy = (eval_data['predicted_class'] == eval_data['traffic_class']).mean()
                st.metric("Classification Accuracy", f"{accuracy*100:.1f}%",
                         delta=f"{int(accuracy*len(eval_data))}/{len(eval_data)} correct")
            
            with col_e4:
                # Average vehicles by ground truth class
                class_avg = eval_data.groupby('traffic_class')['avg_vehicles'].mean()
                ratio = class_avg.get('heavy', 0) / class_avg.get('light', 1) if class_avg.get('light', 0) > 0 else 0
                st.metric("Heavy/Light Ratio", f"{ratio:.2f}x",
                         delta="Vehicle count ratio")
            
            st.markdown("---")
            
            # Charts row
            col_c1, col_c2 = st.columns(2)
            
            with col_c1:
                # Box plot: Vehicle count by traffic class
                fig_box = px.box(
                    eval_data,
                    x='traffic_class',
                    y='avg_vehicles',
                    color='traffic_class',
                    title='Vehicle Count Distribution by Traffic Density',
                    labels={'avg_vehicles': 'Avg Vehicles per Frame', 'traffic_class': 'Ground Truth Class'},
                    category_orders={'traffic_class': ['light', 'medium', 'heavy']},
                    color_discrete_map={'light': '#00CC96', 'medium': '#FFA15A', 'heavy': '#EF553B'}
                )
                fig_box.update_layout(height=400, showlegend=False)
                st.plotly_chart(fig_box, use_column_width=True)
            
            with col_c2:
                # Scatter plot: Correlation
                fig_scatter = px.scatter(
                    eval_data,
                    x='class_numeric',
                    y='avg_vehicles',
                    color='traffic_class',
                    size='frame_count',
                    hover_data=['video_source', 'std_vehicles'],
                    title='Vehicle Count vs Traffic Density',
                    labels={'class_numeric': 'Density Class (0=Light, 1=Medium, 2=Heavy)', 
                           'avg_vehicles': 'Avg Vehicles per Frame'},
                    color_discrete_map={'light': '#00CC96', 'medium': '#FFA15A', 'heavy': '#EF553B'}
                )
                
                # Add trend line
                from scipy import stats
                slope, intercept, r_value, p_value, std_err = stats.linregress(eval_data['class_numeric'], eval_data['avg_vehicles'])
                line_x = np.array([0, 1, 2])
                line_y = slope * line_x + intercept
                fig_scatter.add_trace(go.Scatter(x=line_x, y=line_y, mode='lines', name=f'Trend (R²={r_value**2:.3f})', line=dict(dash='dash', color='white')))
                
                fig_scatter.update_layout(height=400)
                st.plotly_chart(fig_scatter, use_column_width=True)
            
            # Confusion Matrix
            st.subheader("📊 Classification Confusion Matrix")
            
            # Map to numeric for confusion matrix
            class_map = {'light': 0, 'medium': 1, 'heavy': 2}
            y_true = eval_data['traffic_class'].map(class_map)
            y_pred = eval_data['predicted_class'].map(class_map)
            
            cm = confusion_matrix(y_true, y_pred, labels=[0, 1, 2])
            
            # Create heatmap
            fig_cm = px.imshow(
                cm,
                labels=dict(x="Predicted Class", y="True Class", color="Count"),
                x=['Light', 'Medium', 'Heavy'],
                y=['Light', 'Medium', 'Heavy'],
                text_auto=True,
                color_continuous_scale='Blues',
                title='Confusion Matrix: Predicted vs Ground Truth'
            )
            fig_cm.update_layout(height=400)
            st.plotly_chart(fig_cm, use_column_width=True)
            
            # Classification report
            with st.expander("📄 Detailed Classification Report"):
                report = classification_report(
                    eval_data['traffic_class'],
                    eval_data['predicted_class'],
                    target_names=['heavy', 'light', 'medium'],
                    output_dict=True
                )
                report_df = pd.DataFrame(report).transpose()
                st.dataframe(report_df.style.format("{:.3f}"), use_container_width=True)
            
            st.info(f"💡 **Thresholds Used:** Light < {light_threshold:.1f}, Medium < {heavy_threshold:.1f}, Heavy ≥ {heavy_threshold:.1f} vehicles/frame\n\n"
                   f"**Correlation:** {correlation:.3f} indicates {'strong' if abs(correlation) > 0.7 else 'moderate' if abs(correlation) > 0.4 else 'weak'} relationship between vehicle count and traffic density.")
        
        else:
            st.warning("No videos with ground truth labels found in processed data.")
    
    except Exception as e:
        st.error(f"Error loading ground truth evaluation: {e}")
        st.info("Ground truth evaluation requires ImageMaster file at `/opt/airflow/projects/vehicle_counting/data/ImageMaster`")
    
    st.markdown("---")
    
    # ========================================
    # SECTION 2: RESULTS TABLE
    # ========================================
    st.header("📋 Detection Results Table")
    
    # Filters
    col_f1, col_f2 = st.columns(2)
    with col_f1:
        filter_source = st.multiselect("Filter by Video Source", 
                                       options=realtime_data['video_source'].unique(),
                                       default=realtime_data['video_source'].unique())
    with col_f2:
        min_vehicles = st.slider("Min Vehicles Detected", 0, int(realtime_data['vehicle_count'].max()), 0)
    
    # Apply filters
    filtered_data = realtime_data[
        (realtime_data['video_source'].isin(filter_source)) &
        (realtime_data['vehicle_count'] >= min_vehicles)
    ].copy()
    
    # Format timestamps for display
    filtered_data['frame_timestamp'] = filtered_data['frame_timestamp'].dt.strftime('%Y-%m-%d %H:%M:%S')
    filtered_data['processing_timestamp'] = filtered_data['processing_timestamp'].dt.strftime('%Y-%m-%d %H:%M:%S')
    
    # Display table
    st.dataframe(
        filtered_data[['video_source', 'frame_timestamp', 'vehicle_count', 
                      'vehicle_types', 'detection_confidence', 'processing_timestamp']],
        column_config={
            'video_source': 'Video Source',
            'frame_timestamp': 'Frame Time',
            'vehicle_count': 'Vehicles',
            'vehicle_types': 'Types (JSON)',
            'detection_confidence': st.column_config.NumberColumn('Confidence', format="%.3f"),
            'processing_timestamp': 'Processed At'
        },
        hide_index=True,
        use_container_width=True
    )
    
    st.caption(f"Showing {len(filtered_data)} of {len(realtime_data)} total frames")
    
    st.markdown("---")
    
    # ========================================
    # SECTION 3: DETECTION VISUALIZATION DEMO
    # ========================================
    st.header("🎨 Detection Visualization Demo")
    st.markdown("Browse through processed frames and see the bounding boxes from stored detection results.")
    
    # Video source selector
    demo_col1, demo_col2 = st.columns([1, 3])
    
    with demo_col1:
        video_sources = realtime_data['video_source'].unique()
        selected_source = st.selectbox("Select Video Source", video_sources, key='demo_source')
        
        # Filter data for selected source
        source_data = realtime_data[realtime_data['video_source'] == selected_source].sort_values('frame_timestamp').reset_index(drop=True)
        
        st.markdown(f"**Total frames:** {len(source_data)}")
        
        # Frame selector
        if len(source_data) > 0:
            frame_idx = st.slider("Select Frame", 0, len(source_data)-1, 0, key='frame_slider')
            selected_row = source_data.iloc[frame_idx]
            
            st.markdown("---")
            st.markdown("### Frame Info")
            st.markdown(f"**Timestamp:** {selected_row['frame_timestamp']}")
            st.markdown(f"**Vehicles:** {selected_row['vehicle_count']}")
            st.markdown(f"**Confidence:** {selected_row['detection_confidence']:.3f}")
            
            # Parse vehicle types
            try:
                vehicle_types_dict = json.loads(selected_row['vehicle_types']) if isinstance(selected_row['vehicle_types'], str) else selected_row['vehicle_types']
                if vehicle_types_dict:
                    st.markdown("**Vehicle Types:**")
                    for vtype, count in vehicle_types_dict.items():
                        st.markdown(f"- {vtype.capitalize()}: {count}")
            except:
                pass
    
    with demo_col2:
        if len(source_data) > 0:
            # Parse bbox data
            try:
                bbox_data = json.loads(selected_row['bbox_data']) if isinstance(selected_row['bbox_data'], str) else selected_row['bbox_data']
                
                if bbox_data:
                    # Try to load the actual video frame
                    video_path = f"/opt/airflow/data/video/{selected_row['video_source']}"
                    frame = None
                    
                    if os.path.exists(video_path):
                        try:
                            cap = cv2.VideoCapture(video_path)
                            
                            # Calculate frame number from timestamp
                            # Assuming ~30 FPS (adjust if needed)
                            fps = cap.get(cv2.CAP_PROP_FPS) or 30
                            frame_timestamp = selected_row['frame_timestamp']
                            
                            # Find the closest frame by seeking
                            # Note: This is approximate, actual frame matching would need frame_id
                            total_frames = int(cap.get(cv2.CAP_PROP_FRAME_COUNT))
                            
                            # Use frame index from slider as approximation
                            cap.set(cv2.CAP_PROP_POS_FRAMES, min(frame_idx, total_frames - 1))
                            ret, frame = cap.read()
                            cap.release()
                            
                            if not ret or frame is None:
                                st.warning("Could not read frame from video. Using placeholder.")
                                frame = np.ones((720, 1280, 3), dtype=np.uint8) * 50
                        except Exception as e:
                            st.warning(f"Error loading video frame: {e}. Using placeholder.")
                            frame = np.ones((720, 1280, 3), dtype=np.uint8) * 50
                    else:
                        st.info(f"Video file not found: {video_path}. Using placeholder canvas.")
                        frame = np.ones((720, 1280, 3), dtype=np.uint8) * 50
                    
                    # Color mapping
                    colors = {
                        'car': (0, 255, 0),
                        'truck': (255, 0, 0),
                        'bus': (0, 0, 255),
                        'motorcycle': (255, 255, 0)
                    }
                    
                    # Draw bounding boxes on the frame
                    for detection in bbox_data:
                        bbox = detection['bbox']
                        vtype = detection['type']
                        conf = detection['confidence']
                        
                        x1, y1, x2, y2 = map(int, bbox)
                        color = colors.get(vtype, (255, 255, 255))
                        cv2.rectangle(frame, (x1, y1), (x2, y2), color, 2)
                        
                        label = f"{vtype} {conf:.2f}"
                        cv2.putText(frame, label, (x1, y1-10), 
                                  cv2.FONT_HERSHEY_SIMPLEX, 0.5, color, 2)
                    
                    # Add metadata overlay
                    cv2.putText(frame, f"Source: {selected_row['video_source']}", 
                              (10, 30), cv2.FONT_HERSHEY_SIMPLEX, 0.7, (255, 255, 255), 2)
                    cv2.putText(frame, f"Vehicles: {selected_row['vehicle_count']}", 
                              (10, 60), cv2.FONT_HERSHEY_SIMPLEX, 0.7, (255, 255, 255), 2)
                    
                    st.image(frame, channels="BGR", use_column_width=True, 
                           caption="Detection results overlaid on actual video frame")
                    
                    st.info("💡 Bounding boxes from the Spark+YOLO pipeline overlaid on the original video frame.")
                else:
                    st.warning("No bounding box data for this frame.")
                    
            except Exception as e:
                st.error(f"Error visualizing: {e}")
        else:
            st.info("No frames available for this source.")



if __name__ == "__main__":
    main()
