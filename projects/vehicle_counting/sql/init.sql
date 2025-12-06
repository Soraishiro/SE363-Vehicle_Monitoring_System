-- Database schema for vehicle counting system
CREATE TABLE IF NOT EXISTS vehicle_detections (
    id SERIAL PRIMARY KEY,
    video_source VARCHAR(255) NOT NULL,
    frame_timestamp TIMESTAMP NOT NULL,
    vehicle_count INTEGER NOT NULL,
    vehicle_types JSONB,
    detection_confidence FLOAT,
    processing_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    bbox_data JSONB,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Index for faster queries
CREATE INDEX IF NOT EXISTS idx_video_source ON vehicle_detections(video_source);
CREATE INDEX IF NOT EXISTS idx_frame_timestamp ON vehicle_detections(frame_timestamp);
CREATE INDEX IF NOT EXISTS idx_processing_timestamp ON vehicle_detections(processing_timestamp);

-- Table for aggregated statistics
CREATE TABLE IF NOT EXISTS vehicle_stats (
    id SERIAL PRIMARY KEY,
    video_source VARCHAR(255) NOT NULL,
    hour_timestamp TIMESTAMP NOT NULL,
    total_vehicles INTEGER NOT NULL,
    avg_vehicles_per_minute FLOAT,
    vehicle_type_breakdown JSONB,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(video_source, hour_timestamp)
);

-- Index for stats table
CREATE INDEX IF NOT EXISTS idx_stats_video_source ON vehicle_stats(video_source);
CREATE INDEX IF NOT EXISTS idx_stats_hour_timestamp ON vehicle_stats(hour_timestamp);

-- View for real-time dashboard
CREATE OR REPLACE VIEW vehicle_realtime_view AS
SELECT 
    video_source,
    DATE_TRUNC('minute', frame_timestamp) as minute_timestamp,
    AVG(vehicle_count) as avg_vehicles,
    MAX(vehicle_count) as max_vehicles,
    COUNT(*) as frame_count,
    MAX(processing_timestamp) as last_updated
FROM vehicle_detections 
WHERE frame_timestamp >= NOW() - INTERVAL '1 hour'
GROUP BY video_source, DATE_TRUNC('minute', frame_timestamp)
ORDER BY minute_timestamp DESC;