-- Bloom filter storage (scalable bloom filters serialized as blobs)
CREATE TABLE IF NOT EXISTS bloom_filters (
    key_id INTEGER PRIMARY KEY REFERENCES keys(id) ON DELETE CASCADE,
    data BLOB NOT NULL
);
