-- HyperLogLog storage
CREATE TABLE IF NOT EXISTS hll (
    key_id INTEGER PRIMARY KEY REFERENCES keys(id) ON DELETE CASCADE,
    registers BLOB NOT NULL
);
