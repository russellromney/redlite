use serde::{Deserialize, Serialize};
use wasm_bindgen::prelude::*;

/// Key types in Redlite (matching Redis data structure types)
#[wasm_bindgen]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(i32)]
pub enum KeyType {
    String = 1,
    Hash = 2,
    List = 3,
    Set = 4,
    ZSet = 5,
    Stream = 6,
    Json = 7,
}

impl KeyType {
    pub fn from_i32(v: i32) -> Option<Self> {
        match v {
            1 => Some(KeyType::String),
            2 => Some(KeyType::Hash),
            3 => Some(KeyType::List),
            4 => Some(KeyType::Set),
            5 => Some(KeyType::ZSet),
            6 => Some(KeyType::Stream),
            7 => Some(KeyType::Json),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            KeyType::String => "string",
            KeyType::Hash => "hash",
            KeyType::List => "list",
            KeyType::Set => "set",
            KeyType::ZSet => "zset",
            KeyType::Stream => "stream",
            KeyType::Json => "json",
        }
    }
}

/// Options for SET command
#[wasm_bindgen]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SetOptions {
    /// Expire time in seconds
    #[wasm_bindgen(skip)]
    pub ex: Option<i64>,
    /// Expire time in milliseconds
    #[wasm_bindgen(skip)]
    pub px: Option<i64>,
    /// Only set if key does not exist
    #[wasm_bindgen(skip)]
    pub nx: bool,
    /// Only set if key exists
    #[wasm_bindgen(skip)]
    pub xx: bool,
}

#[wasm_bindgen]
impl SetOptions {
    #[wasm_bindgen(constructor)]
    pub fn new() -> Self {
        Self::default()
    }

    /// Set expiration in seconds
    #[wasm_bindgen(js_name = "withEx")]
    pub fn with_ex(mut self, seconds: i64) -> Self {
        self.ex = Some(seconds);
        self
    }

    /// Set expiration in milliseconds
    #[wasm_bindgen(js_name = "withPx")]
    pub fn with_px(mut self, millis: i64) -> Self {
        self.px = Some(millis);
        self
    }

    /// Only set if key does not exist
    #[wasm_bindgen(js_name = "withNx")]
    pub fn with_nx(mut self) -> Self {
        self.nx = true;
        self
    }

    /// Only set if key exists
    #[wasm_bindgen(js_name = "withXx")]
    pub fn with_xx(mut self) -> Self {
        self.xx = true;
        self
    }
}

impl SetOptions {
    /// Get TTL in milliseconds
    pub fn ttl_ms(&self) -> Option<i64> {
        if let Some(ex) = self.ex {
            Some(ex * 1000)
        } else {
            self.px
        }
    }
}

/// A sorted set member with score
#[wasm_bindgen]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZMember {
    #[wasm_bindgen(skip)]
    pub score: f64,
    #[wasm_bindgen(skip)]
    pub member: Vec<u8>,
}

#[wasm_bindgen]
impl ZMember {
    #[wasm_bindgen(constructor)]
    pub fn new(score: f64, member: Vec<u8>) -> Self {
        Self { score, member }
    }

    #[wasm_bindgen(getter)]
    pub fn score(&self) -> f64 {
        self.score
    }

    #[wasm_bindgen(getter)]
    pub fn member(&self) -> Vec<u8> {
        self.member.clone()
    }
}

/// Direction for list operations
#[wasm_bindgen]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ListDirection {
    Left,
    Right,
}

/// Key metadata
#[wasm_bindgen]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KeyInfo {
    #[wasm_bindgen(skip)]
    pub key_type: KeyType,
    #[wasm_bindgen(skip)]
    pub ttl: i64,
    #[wasm_bindgen(skip)]
    pub created_at: i64,
    #[wasm_bindgen(skip)]
    pub updated_at: i64,
}

#[wasm_bindgen]
impl KeyInfo {
    #[wasm_bindgen(getter, js_name = "keyType")]
    pub fn key_type(&self) -> KeyType {
        self.key_type
    }

    #[wasm_bindgen(getter)]
    pub fn ttl(&self) -> i64 {
        self.ttl
    }

    #[wasm_bindgen(getter, js_name = "createdAt")]
    pub fn created_at(&self) -> i64 {
        self.created_at
    }

    #[wasm_bindgen(getter, js_name = "updatedAt")]
    pub fn updated_at(&self) -> i64 {
        self.updated_at
    }
}

/// Scan result for SCAN, HSCAN, SSCAN, ZSCAN commands
#[wasm_bindgen]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScanResult {
    #[wasm_bindgen(skip)]
    pub cursor: i64,
    #[wasm_bindgen(skip)]
    pub keys: Vec<String>,
}

#[wasm_bindgen]
impl ScanResult {
    #[wasm_bindgen(getter)]
    pub fn cursor(&self) -> i64 {
        self.cursor
    }

    #[wasm_bindgen(getter)]
    pub fn keys(&self) -> Vec<String> {
        self.keys.clone()
    }
}

/// Options for JSON.SET command
#[wasm_bindgen]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct JsonSetOptions {
    /// Only set if key does not exist
    #[wasm_bindgen(skip)]
    pub nx: bool,
    /// Only set if key exists
    #[wasm_bindgen(skip)]
    pub xx: bool,
}

#[wasm_bindgen]
impl JsonSetOptions {
    #[wasm_bindgen(constructor)]
    pub fn new() -> Self {
        Self::default()
    }

    /// Only set if key does not exist (NX flag)
    #[wasm_bindgen(js_name = "withNx")]
    pub fn with_nx(mut self) -> Self {
        self.nx = true;
        self.xx = false;
        self
    }

    /// Only set if key exists (XX flag)
    #[wasm_bindgen(js_name = "withXx")]
    pub fn with_xx(mut self) -> Self {
        self.xx = true;
        self.nx = false;
        self
    }
}

/// History retention type
#[wasm_bindgen]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HistoryRetention {
    Unlimited,
    Time,
    Count,
}

impl HistoryRetention {
    pub fn as_str(&self) -> &'static str {
        match self {
            HistoryRetention::Unlimited => "unlimited",
            HistoryRetention::Time => "time",
            HistoryRetention::Count => "count",
        }
    }
}

/// Time series data point
#[wasm_bindgen]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TSDataPoint {
    #[wasm_bindgen(skip)]
    pub timestamp: i64,
    #[wasm_bindgen(skip)]
    pub value: f64,
}

#[wasm_bindgen]
impl TSDataPoint {
    #[wasm_bindgen(getter)]
    pub fn timestamp(&self) -> i64 {
        self.timestamp
    }

    #[wasm_bindgen(getter)]
    pub fn value(&self) -> f64 {
        self.value
    }
}

/// Time series metadata
#[wasm_bindgen]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TSInfo {
    #[wasm_bindgen(skip)]
    pub total_samples: i64,
    #[wasm_bindgen(skip)]
    pub first_timestamp: i64,
    #[wasm_bindgen(skip)]
    pub last_timestamp: i64,
}

#[wasm_bindgen]
impl TSInfo {
    #[wasm_bindgen(getter, js_name = "totalSamples")]
    pub fn total_samples(&self) -> i64 {
        self.total_samples
    }

    #[wasm_bindgen(getter, js_name = "firstTimestamp")]
    pub fn first_timestamp(&self) -> i64 {
        self.first_timestamp
    }

    #[wasm_bindgen(getter, js_name = "lastTimestamp")]
    pub fn last_timestamp(&self) -> i64 {
        self.last_timestamp
    }
}

/// Bloom filter metadata
#[wasm_bindgen]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BloomFilterInfo {
    #[wasm_bindgen(skip)]
    pub capacity: i64,
    #[wasm_bindgen(skip)]
    pub size: i64,
    #[wasm_bindgen(skip)]
    pub num_filters: i64,
    #[wasm_bindgen(skip)]
    pub num_hashes: i64,
    #[wasm_bindgen(skip)]
    pub items_added: i64,
    #[wasm_bindgen(skip)]
    pub error_rate: f64,
    #[wasm_bindgen(skip)]
    pub expansion: u32,
}

#[wasm_bindgen]
impl BloomFilterInfo {
    #[wasm_bindgen(getter)]
    pub fn capacity(&self) -> i64 {
        self.capacity
    }

    #[wasm_bindgen(getter)]
    pub fn size(&self) -> i64 {
        self.size
    }

    #[wasm_bindgen(getter, js_name = "numHashes")]
    pub fn num_hashes(&self) -> i64 {
        self.num_hashes
    }

    #[wasm_bindgen(getter, js_name = "errorRate")]
    pub fn error_rate(&self) -> f64 {
        self.error_rate
    }
}
