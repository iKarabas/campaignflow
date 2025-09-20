-- data/definitions/daily_spend_summary.sql
-- Aggregated daily marketing spend by country, brand, and channel
-- Version: 1.0

-- Table creation
CREATE TABLE IF NOT EXISTS marketing.daily_spend_summary (
    report_date DATE NOT NULL,
    account_country VARCHAR(100) NOT NULL,
    campaign_countries TEXT,
    brand VARCHAR(100) NOT NULL, 
    channel_type VARCHAR(100) NOT NULL,
    spend_eur DECIMAL(15,2) NOT NULL DEFAULT 0.00,
    campaign_count INTEGER NOT NULL DEFAULT 0,
    total_cost_micros BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    -- Composite primary key for unique combinations
    PRIMARY KEY (report_date, account_country, brand, channel_type)
);