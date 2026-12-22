CREATE TABLE IF NOT EXISTS traffic_db.traffic_metrics (
    window_start DateTime,
    window_end DateTime,
    junction_id String,
    avg_queue_length Float64,
    avg_speed Float64,
    avg_waiting_time Float64,
    congestion_level String,
    active_plan String,
    latency_ms Float64
) ENGINE = MergeTree()
ORDER BY (junction_id, window_start);