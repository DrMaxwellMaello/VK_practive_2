CREATE TABLE IF NOT EXISTS events (
    event_id    text PRIMARY KEY,
    device_id   text NOT NULL,
    event_type  text NOT NULL,
    value       double precision,
    event_time  timestamp NOT NULL,
    ingested_at timestamp NOT NULL,
    is_late     boolean NOT NULL DEFAULT false
);
CREATE INDEX IF NOT EXISTS idx_events_event_time ON events (event_time);

CREATE TABLE IF NOT EXISTS stg_events (LIKE events);

CREATE TABLE IF NOT EXISTS live_metrics (
    window_start timestamp NOT NULL,
    window_end   timestamp NOT NULL,
    device_id    text NOT NULL,
    cnt          bigint NOT NULL,
    avg_value    double precision,
    PRIMARY KEY (window_start, device_id)
);
CREATE TABLE IF NOT EXISTS stg_live (LIKE live_metrics);

CREATE TABLE IF NOT EXISTS daily_report (
    day             date NOT NULL,
    device_id       text NOT NULL,
    events_cnt      bigint NOT NULL,
    avg_value       double precision,
    late_cnt        bigint NOT NULL,
    recalculated_at timestamp NOT NULL DEFAULT now(),
    PRIMARY KEY (day, device_id)
);
