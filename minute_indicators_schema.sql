-- CREATE TABLE for minute_indicators

CREATE TABLE IF NOT EXISTS market_data.minute_indicators (
    symbol          VARCHAR(20) NOT NULL,
    trade_date      DATE NOT NULL,
    bar_time        TIMESTAMP NOT NULL,

    close           NUMERIC(14,6),
    volume          NUMERIC(20,4),
    synthetic       BOOLEAN,

    tr              NUMERIC(14,6),

    atr10           NUMERIC(14,6),
    atr30           NUMERIC(14,6),
    ma_atr15        NUMERIC(14,6),
    atr_day5        NUMERIC(14,6),
    atr_day5_pct    NUMERIC(18,10),

    slope10         NUMERIC(18,10),

    log_return      NUMERIC(18,10),
    hv10            NUMERIC(18,10),
    ma_hv15         NUMERIC(18,10),

    vol10           NUMERIC(20,4),
    vol60           NUMERIC(20,4),

    hh10            NUMERIC(14,6),
    ll10            NUMERIC(14,6),
    range10         NUMERIC(14,6),
    upper10         NUMERIC(14,6),
    lower10         NUMERIC(14,6),
    count_upper10   INTEGER,
    count_lower10   INTEGER,

    hh20            NUMERIC(14,6),
    ll20            NUMERIC(14,6),
    mid20           NUMERIC(14,6),
    up_count20      INTEGER,
    dn_count20      INTEGER,

    publish_status  TEXT DEFAULT 'PENDING',
    created_at      TIMESTAMPTZ DEFAULT now(),
    updated_at      TIMESTAMPTZ DEFAULT now(),

    PRIMARY KEY (symbol, trade_date, bar_time)
);

-- Index for faster range query and polling
ALTER TABLE market_data.minute_indicators
    ADD COLUMN IF NOT EXISTS atr_day5_pct NUMERIC(18,10),
    ADD COLUMN IF NOT EXISTS publish_status TEXT DEFAULT 'PENDING';

CREATE INDEX IF NOT EXISTS idx_minute_indicators_symbol_time
    ON market_data.minute_indicators (symbol, bar_time);
