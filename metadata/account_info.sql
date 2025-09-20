-- data/definitions/account_info.sql
-- Google Ads account information and metadata
-- Version: 1.0

-- Table creation
CREATE TABLE IF NOT EXISTS marketing.account_info (
    account_id VARCHAR(20) NOT NULL PRIMARY KEY,
    currency VARCHAR(3) NOT NULL,
    channel_type VARCHAR(50),
    ad_platform VARCHAR(50),
    brand VARCHAR(100),
    campaign_objective VARCHAR(100),
    domain VARCHAR(200),
    language VARCHAR(10),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);