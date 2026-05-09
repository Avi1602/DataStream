-- DataStream PostgreSQL Schema
-- Initializes the database with required tables and indices

-- Events table: stores all processed events
CREATE TABLE IF NOT EXISTS events (
    id BIGSERIAL PRIMARY KEY,
    event_id VARCHAR(64) UNIQUE NOT NULL,
    event_type VARCHAR(32) NOT NULL,
    source VARCHAR(64) NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE INDEX idx_events_type ON events (event_type);
CREATE INDEX idx_events_source ON events (source);
CREATE INDEX idx_events_created_at ON events (created_at DESC);
CREATE INDEX idx_events_payload_gin ON events USING GIN (payload);

-- Aggregations table: stores windowed aggregation results
CREATE TABLE IF NOT EXISTS aggregations (
    id BIGSERIAL PRIMARY KEY,
    dimension VARCHAR(64) NOT NULL,
    key VARCHAR(128) NOT NULL,
    window_size INTEGER NOT NULL,
    count INTEGER DEFAULT 0,
    sum_value DOUBLE PRECISION DEFAULT 0.0,
    avg_value DOUBLE PRECISION DEFAULT 0.0,
    min_value DOUBLE PRECISION DEFAULT 0.0,
    max_value DOUBLE PRECISION DEFAULT 0.0,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE INDEX idx_agg_dimension ON aggregations (dimension);
CREATE INDEX idx_agg_key ON aggregations (key);
CREATE INDEX idx_agg_created_at ON aggregations (created_at DESC);

-- Anomalies table: stores detected anomalies
CREATE TABLE IF NOT EXISTS anomalies (
    id BIGSERIAL PRIMARY KEY,
    source VARCHAR(64) NOT NULL,
    metric_key VARCHAR(128) NOT NULL,
    value DOUBLE PRECISION NOT NULL,
    z_score DOUBLE PRECISION NOT NULL,
    mean DOUBLE PRECISION NOT NULL,
    std_dev DOUBLE PRECISION NOT NULL,
    severity VARCHAR(16) NOT NULL,
    event_data JSONB,
    detected_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE INDEX idx_anomalies_source ON anomalies (source);
CREATE INDEX idx_anomalies_severity ON anomalies (severity);
CREATE INDEX idx_anomalies_detected_at ON anomalies (detected_at DESC);

-- Pipeline metrics table: stores pipeline health metrics
CREATE TABLE IF NOT EXISTS pipeline_metrics (
    id BIGSERIAL PRIMARY KEY,
    metric_name VARCHAR(128) NOT NULL,
    metric_value DOUBLE PRECISION NOT NULL,
    tags JSONB DEFAULT '{}',
    recorded_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE INDEX idx_metrics_name ON pipeline_metrics (metric_name);
CREATE INDEX idx_metrics_recorded_at ON pipeline_metrics (recorded_at DESC);

-- Create a materialized view for dashboard KPIs
CREATE MATERIALIZED VIEW IF NOT EXISTS dashboard_kpis AS
SELECT
    event_type,
    COUNT(*) AS total_events,
    COUNT(*) FILTER (WHERE created_at > NOW() - INTERVAL '1 minute') AS events_last_minute,
    COUNT(*) FILTER (WHERE created_at > NOW() - INTERVAL '1 hour') AS events_last_hour,
    MIN(created_at) AS first_event,
    MAX(created_at) AS last_event
FROM events
GROUP BY event_type;

-- Function to refresh the materialized view
CREATE OR REPLACE FUNCTION refresh_dashboard_kpis()
RETURNS void AS $$
BEGIN
    REFRESH MATERIALIZED VIEW dashboard_kpis;
END;
$$ LANGUAGE plpgsql;
