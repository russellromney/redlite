-- Time series storage
CREATE TABLE IF NOT EXISTS timeseries (
    key_id INTEGER NOT NULL REFERENCES keys(id) ON DELETE CASCADE,
    timestamp INTEGER NOT NULL,
    value REAL NOT NULL,
    UNIQUE(key_id, timestamp)
);

CREATE TABLE IF NOT EXISTS timeseries_meta (
    key_id INTEGER PRIMARY KEY REFERENCES keys(id) ON DELETE CASCADE,
    total_samples INTEGER NOT NULL DEFAULT 0,
    first_timestamp INTEGER,
    last_timestamp INTEGER
);
