-- data/definitions/exchange_rates.sql
-- Currency exchange rates for cost conversion
-- Version: 1.0

-- Table creation
CREATE TABLE IF NOT EXISTS marketing.exchange_rates (
    currency VARCHAR(3) NOT NULL,
    base VARCHAR(3) NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL,
    rate DECIMAL(15,8) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);


-- PRIMARY KEY:
ALTER TABLE marketing.exchange_rates 
ADD CONSTRAINT pk_exchange_rates 
PRIMARY KEY (currency, base, valid_from);