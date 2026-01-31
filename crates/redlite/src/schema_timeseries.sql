-- Time series storage
CREATE TABLE IF NOT EXISTS timeseries (
    key_id INTEGER NOT NULL REFERENCES keys(id) ON DELETE CASCADE,
    timestamp INTEGER NOT NULL,
    value REAL NOT NULL,
    UNIQUE(key_id, timestamp)
);

-- Explicit index for efficient range scans (TS.RANGE, TS.REVRANGE)
CREATE INDEX IF NOT EXISTS idx_timeseries_key_ts ON timeseries(key_id, timestamp ASC);

CREATE TABLE IF NOT EXISTS timeseries_meta (
    key_id INTEGER PRIMARY KEY REFERENCES keys(id) ON DELETE CASCADE,
    total_samples INTEGER NOT NULL DEFAULT 0,
    first_timestamp INTEGER,
    last_timestamp INTEGER,
    retention INTEGER NOT NULL DEFAULT 0,
    duplicate_policy TEXT NOT NULL DEFAULT 'last',
    chunk_size INTEGER NOT NULL DEFAULT 4096
);

-- Label storage for TS.MGET, TS.MRANGE, TS.MREVRANGE, TS.QUERYINDEX
CREATE TABLE IF NOT EXISTS timeseries_labels (
    key_id INTEGER NOT NULL REFERENCES keys(id) ON DELETE CASCADE,
    label TEXT NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY (key_id, label)
);
CREATE INDEX IF NOT EXISTS idx_ts_labels_lookup ON timeseries_labels(label, value);

-- Compaction rules for TS.CREATERULE / TS.DELETERULE
CREATE TABLE IF NOT EXISTS timeseries_rules (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_key_id INTEGER NOT NULL REFERENCES keys(id) ON DELETE CASCADE,
    dest_key_id INTEGER NOT NULL REFERENCES keys(id) ON DELETE CASCADE,
    aggregation TEXT NOT NULL,
    bucket_duration INTEGER NOT NULL,
    alignment INTEGER NOT NULL DEFAULT 0,
    UNIQUE(source_key_id, dest_key_id)
);
