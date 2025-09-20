-- metadata/pipeline_runs.sql
CREATE TABLE IF NOT EXISTS marketing.pipeline_runs (
    pipeline_name VARCHAR(50) NOT NULL,
    run_timestamp TIMESTAMP PRIMARY KEY DEFAULT CURRENT_TIMESTAMP,
    status VARCHAR(20) NOT NULL DEFAULT 'success',
    last_processed_until TIMESTAMP,
    records_processed INTEGER
);

-- Index for get_last_successful_run query
CREATE INDEX IF NOT EXISTS idx_pipeline_runs_lookup 
ON marketing.pipeline_runs (pipeline_name, status, run_timestamp DESC);