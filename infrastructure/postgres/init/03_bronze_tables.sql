-- bronze_tables.sql
-- bronze Layer: Flattened tables with chain-style linking

-- 1. Region Table
CREATE TABLE IF NOT EXISTS bronze.region(
    region_id TEXT ,
    region_name TEXT,
    region_desc TEXT,
    bad_data_flag BOOLEAN DEFAULT FALSE,
    raw_event_id UUID,
    inserted_at text 
);

-- 2. Nation Table
CREATE TABLE IF NOT EXISTS bronze.nation(
    nation_id TEXT  ,
    nation_name TEXT,
    region_id TEXT,                       -- links to region
    extra_attributes JSONB,
    bad_data_flag BOOLEAN DEFAULT FALSE,
    raw_event_id UUID,
    inserted_at text 

);

-- 3. Customer Table
CREATE TABLE IF NOT EXISTS bronze.nation(
    customer_id TEXT  ,
    customer_name TEXT,
    customer_email TEXT,
    nation_id TEXT,                        -- links to nation
    phone TEXT,
    bad_data_flag BOOLEAN DEFAULT FALSE,
    raw_event_id UUID,
    inserted_at text 

);

-- 4. Account Table
CREATE TABLE IF NOT EXISTS bronze.account(
    account_id TEXT  ,
    customer_id TEXT,                       -- links to customer
    card_type TEXT,
    card_limit NUMERIC,
    expiry_date TIMESTAMPTZ,
    bad_data_flag BOOLEAN DEFAULT FALSE,
    raw_event_id UUID,
    inserted_at text 

);

-- 5. Card Table
CREATE TABLE IF NOT EXISTS bronze.card(
    card_id TEXT  ,
    account_id TEXT,                        -- links to account
    card_type TEXT,
    credit_limit NUMERIC,
    expiry_date TIMESTAMPTZ,
    bad_data_flag BOOLEAN DEFAULT FALSE,
    raw_event_id UUID,
    inserted_at text 

);

-- 6. Transaction Table
CREATE TABLE IF NOT EXISTS bronze.transaction(
    transaction_id TEXT  ,
    account_id TEXT,                        -- links to account
    merchant_id TEXT,                        -- links to merchant
    amount NUMERIC,
    currency TEXT,
    status TEXT,
    event_timestamp TIMESTAMPTZ,
    geo_latitude NUMERIC,
    geo_longitude NUMERIC,
    bad_data_flag BOOLEAN DEFAULT FALSE,
    raw_event_id UUID,
    inserted_at text 

);

-- 7. Merchant Table
CREATE TABLE IF NOT EXISTS bronze.merchant(
    merchant_id TEXT  ,
    merchant_name TEXT,
    category TEXT,
    nation_id TEXT,                         -- links to nation
    bad_data_flag BOOLEAN DEFAULT FALSE,
    raw_event_id UUID,
    inserted_at text 

);

-- 8. Dispute Table
CREATE TABLE IF NOT EXISTS bronze.dispute(
    dispute_id TEXT  ,
    transaction_id TEXT,                     -- links to transaction
    reason TEXT,
    status TEXT,
    resolution_date TIMESTAMPTZ,
    bad_data_flag BOOLEAN DEFAULT FALSE,
    raw_event_id UUID,
    inserted_at text 

);

-- 9. Loan Table
CREATE TABLE IF NOT EXISTS bronze.loan(
    loan_id TEXT  ,
    customer_id TEXT,                        -- links to customer
    loan_amount NUMERIC,
    interest_rate NUMERIC,
    bad_data_flag BOOLEAN DEFAULT FALSE,
    raw_event_id UUID,
    inserted_at text 

);

-- 10. Fraud Table
CREATE TABLE IF NOT EXISTS bronze.fraud(
    fraud_id TEXT  ,
    transaction_id TEXT,                     -- links to transaction
    fraud_score NUMERIC,
    risk_level TEXT,
    bad_data_flag BOOLEAN DEFAULT FALSE,
    raw_event_id UUID,
    inserted_at text 

);
