-- data/definitions/raw_costs.sql
-- Raw campaign cost data from Google Ads
-- Version: 1.0

-- Table creation
CREATE TABLE IF NOT EXISTS marketing.raw_costs (
    segments_date DATE NOT NULL,
    customer_id VARCHAR(20) NOT NULL,
    customer_descriptive_name VARCHAR(100),
    campaign_id VARCHAR(20) NOT NULL,
    campaign_name VARCHAR(200),
    last_extracted_at TIMESTAMP NOT NULL,
    metrics_cost_micros BIGINT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    
);

-- Primary key for natural deduplication
-- This enforces that you can only have one row per (date, customer, campaign, extraction_time)
ALTER TABLE marketing.raw_costs 
ADD CONSTRAINT pk_raw_costs 
PRIMARY KEY (segments_date, customer_id, campaign_id);

-- Index for efficient deduplication queries
-- This speeds up the window function queries significantly
CREATE INDEX IF NOT EXISTS idx_raw_costs_dedup 
ON marketing.raw_costs (segments_date, customer_id, campaign_id, last_extracted_at DESC);

-- Index for time-based queries (useful for incremental processing)
CREATE INDEX IF NOT EXISTS idx_raw_costs_extraction_time 
ON marketing.raw_costs (last_extracted_at);

