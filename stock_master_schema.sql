CREATE SCHEMA IF NOT EXISTS market_data;
CREATE TABLE IF NOT EXISTS market_data.stock_master (
    instrument_id UUID PRIMARY KEY,
    tradingview_ticker_id TEXT NOT NULL UNIQUE,
    symbol TEXT NOT NULL,
    company_name TEXT,
    exchange TEXT NOT NULL,
    market TEXT NOT NULL,
    security_type TEXT,
    sector TEXT,
    industry TEXT,
    ppro8_symbol TEXT UNIQUE,
    candidate_ppro8_symbol TEXT,
    mapping_status TEXT NOT NULL CHECK (mapping_status IN ('unresolved','inferred','listed','confirmed','conflict')),
    mapping_evidence TEXT NOT NULL,
    classification_version TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS stock_master_sector_idx ON market_data.stock_master(sector,industry);
CREATE TABLE IF NOT EXISTS market_data.stock_master_snapshots (
    classification_version TEXT NOT NULL,
    instrument_id UUID NOT NULL REFERENCES market_data.stock_master(instrument_id),
    snapshot JSONB NOT NULL,
    PRIMARY KEY (classification_version,instrument_id)
);
