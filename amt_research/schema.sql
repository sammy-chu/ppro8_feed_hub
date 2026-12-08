CREATE TABLE IF NOT EXISTS amt_event_samples (
 sample_id BIGSERIAL PRIMARY KEY, event_id TEXT NOT NULL, source_event_id BIGINT,
 feed_name TEXT NOT NULL, symbol TEXT NOT NULL, event_type TEXT NOT NULL,
 direction SMALLINT NOT NULL CHECK(direction BETWEEN -1 AND 1), market_state TEXT,
 event_time TIMESTAMPTZ NOT NULL, confirmed_at TIMESTAMPTZ NOT NULL,
 available_at TIMESTAMPTZ NOT NULL, event_price DOUBLE PRECISION NOT NULL CHECK(event_price>0),
 session_type TEXT, trading_date DATE, parent_event_id TEXT,
 reference_poc DOUBLE PRECISION, reference_vah DOUBLE PRECISION, reference_val DOUBLE PRECISION,
 developing_poc DOUBLE PRECISION, developing_vah DOUBLE PRECISION, developing_val DOUBLE PRECISION,
 feature_snapshot JSONB NOT NULL, data_quality JSONB NOT NULL, frozen_context JSONB NOT NULL,
 feature_version TEXT NOT NULL, detector_version TEXT NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(event_id,detector_version)
);
CREATE INDEX IF NOT EXISTS idx_amt_samples_event ON amt_event_samples(event_type,event_time);
CREATE INDEX IF NOT EXISTS idx_amt_samples_symbol ON amt_event_samples(feed_name,available_at);
CREATE TABLE IF NOT EXISTS amt_event_outcomes (
 sample_id BIGINT NOT NULL REFERENCES amt_event_samples(sample_id), horizon_seconds INTEGER NOT NULL,
 start_price DOUBLE PRECISION, end_price DOUBLE PRECISION,
 forward_return_bps DOUBLE PRECISION, signed_return_bps DOUBLE PRECISION,
 mfe_bps DOUBLE PRECISION, mae_bps DOUBLE PRECISION,
 time_to_mfe_seconds DOUBLE PRECISION, time_to_mae_seconds DOUBLE PRECISION,
 hit_reference_poc BOOLEAN, hit_opposite_va BOOLEAN, return_to_value BOOLEAN,
 time_to_return_seconds DOUBLE PRECISION, breakout_extension_bps DOUBLE PRECISION,
 coverage_ratio DOUBLE PRECISION, outcome_status TEXT NOT NULL,
 details JSONB NOT NULL DEFAULT '{}', calculated_at TIMESTAMPTZ DEFAULT clock_timestamp(),
 PRIMARY KEY(sample_id,horizon_seconds)
);
CREATE INDEX IF NOT EXISTS idx_amt_outcomes_pending ON amt_event_outcomes(outcome_status,sample_id);
CREATE TABLE IF NOT EXISTS amt_event_paths (
 feed_name TEXT NOT NULL, source_id TEXT NOT NULL, market_time DOUBLE PRECISION NOT NULL,
 received_at DOUBLE PRECISION NOT NULL, price DOUBLE PRECISION NOT NULL,
 PRIMARY KEY(feed_name,source_id)
);
CREATE INDEX IF NOT EXISTS idx_amt_paths_time ON amt_event_paths(feed_name,received_at);
CREATE TABLE IF NOT EXISTS amt_research_stream_state (feed_name TEXT PRIMARY KEY,state JSONB NOT NULL);
CREATE TABLE IF NOT EXISTS amt_research_collected (source_event_id BIGINT PRIMARY KEY,status TEXT NOT NULL,
 collected_at TIMESTAMPTZ DEFAULT clock_timestamp());
CREATE TABLE IF NOT EXISTS amt_control_samples (
 event_sample_id BIGINT PRIMARY KEY REFERENCES amt_event_samples(sample_id),
 control_sample_id BIGINT NOT NULL REFERENCES amt_event_samples(sample_id),
 method TEXT NOT NULL, matched_at TIMESTAMPTZ DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS amt_research_runs (
 run_id BIGSERIAL PRIMARY KEY,version TEXT NOT NULL,parameters JSONB NOT NULL,
 started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),finished_at TIMESTAMPTZ, status TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS amt_research_results (
 run_id BIGINT REFERENCES amt_research_runs(run_id), result_key TEXT NOT NULL, result JSONB NOT NULL,
 PRIMARY KEY(run_id,result_key)
);
CREATE INDEX IF NOT EXISTS idx_amt_events_frozen_research ON amt_events(id) WHERE event ? 'research';
