use std::time::Duration;

/// Configuration for adaptive polling in sync blocking operations.
/// Used by blpop_sync, brpop_sync, xread_block_sync, xreadgroup_block_sync.
#[derive(Debug, Clone, Copy)]
pub struct PollConfig {
    /// Initial polling interval (default: 250μs)
    pub initial_interval: Duration,
    /// Maximum polling interval after ramp-up (default: 1ms)
    pub max_interval: Duration,
    /// How much to increase interval each iteration (default: 50μs)
    pub ramp_step: Duration,
}

impl Default for PollConfig {
    fn default() -> Self {
        Self {
            initial_interval: Duration::from_micros(250),
            max_interval: Duration::from_millis(1),
            ramp_step: Duration::from_micros(50),
        }
    }
}

impl PollConfig {
    /// Create a new PollConfig with custom values
    pub fn new(initial_interval: Duration, max_interval: Duration, ramp_step: Duration) -> Self {
        Self {
            initial_interval,
            max_interval,
            ramp_step,
        }
    }

    /// Create a config for aggressive polling (lower latency, more CPU)
    pub fn aggressive() -> Self {
        Self {
            initial_interval: Duration::from_micros(100),
            max_interval: Duration::from_micros(500),
            ramp_step: Duration::from_micros(25),
        }
    }

    /// Create a config for relaxed polling (higher latency, less CPU)
    pub fn relaxed() -> Self {
        Self {
            initial_interval: Duration::from_millis(1),
            max_interval: Duration::from_millis(10),
            ramp_step: Duration::from_micros(500),
        }
    }
}

/// Condition flags for EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT (Redis 7.0+)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpireCondition {
    /// No condition -- always set
    None,
    /// NX -- set expiry only when the key has no expiry
    NX,
    /// XX -- set expiry only when the key has an existing expiry
    XX,
    /// GT -- set expiry only when the new expiry is greater than current
    GT,
    /// LT -- set expiry only when the new expiry is less than current
    LT,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum KeyType {
    String = 1,
    Hash = 2,
    List = 3,
    Set = 4,
    ZSet = 5,
    Stream = 6,
    Json = 7,
    Hll = 8,
    BloomFilter = 9,
    TimeSeries = 10,
    VectorSet = 11,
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
            8 => Some(KeyType::Hll),
            9 => Some(KeyType::BloomFilter),
            10 => Some(KeyType::TimeSeries),
            11 => Some(KeyType::VectorSet),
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
            KeyType::Json => "ReJSON-RL",
            KeyType::Hll => "hll",
            KeyType::BloomFilter => "bloom",
            KeyType::TimeSeries => "timeseries",
            KeyType::VectorSet => "vectorset",
        }
    }
}

#[derive(Debug, Clone)]
pub struct ZMember {
    pub score: f64,
    pub member: Vec<u8>,
}

impl ZMember {
    pub fn new(score: f64, member: impl Into<Vec<u8>>) -> Self {
        Self {
            score,
            member: member.into(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct SetOptions {
    pub ttl: Option<Duration>,
    /// Absolute expiry timestamp in milliseconds (for EXAT/PXAT)
    pub expire_at_ms: Option<i64>,
    pub nx: bool,
    pub xx: bool,
    /// Return old value (GET option)
    pub get: bool,
    /// Preserve existing TTL (KEEPTTL option)
    pub keepttl: bool,
}

impl SetOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn nx(mut self) -> Self {
        self.nx = true;
        self
    }

    pub fn xx(mut self) -> Self {
        self.xx = true;
        self
    }
}

/// Direction for list operations (LMOVE, BLMOVE)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListDirection {
    Left,
    Right,
}

/// BITFIELD encoding type (e.g., u8, i16)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BitfieldEncoding {
    pub signed: bool,
    pub bits: u8,
}

impl BitfieldEncoding {
    pub fn parse(s: &str) -> Option<Self> {
        let (signed, rest) = if s.starts_with('i') {
            (true, &s[1..])
        } else if s.starts_with('u') {
            (false, &s[1..])
        } else {
            return None;
        };

        let bits: u8 = rest.parse().ok()?;
        if signed && (bits == 0 || bits > 64) {
            return None;
        }
        if !signed && (bits == 0 || bits > 63) {
            return None;
        }

        Some(BitfieldEncoding { signed, bits })
    }
}

/// BITFIELD overflow mode
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BitfieldOverflow {
    Wrap,
    Sat,
    Fail,
}

/// BITFIELD sub-operation
#[derive(Debug, Clone)]
pub enum BitfieldOp {
    Get { encoding: BitfieldEncoding, offset: u64 },
    Set { encoding: BitfieldEncoding, offset: u64, value: i64 },
    IncrBy { encoding: BitfieldEncoding, offset: u64, increment: i64 },
    Overflow { mode: BitfieldOverflow },
}

/// Options for GETEX command
#[derive(Debug, Clone, Copy)]
pub enum GetExOption {
    /// EX seconds - set expiration in seconds
    Ex(i64),
    /// PX milliseconds - set expiration in milliseconds
    Px(i64),
    /// EXAT unix-time-seconds - set expiration at unix timestamp
    ExAt(i64),
    /// PXAT unix-time-milliseconds - set expiration at unix timestamp in milliseconds
    PxAt(i64),
    /// PERSIST - remove expiration
    Persist,
}

/// Metadata about a key (returned by KEYINFO)
#[derive(Debug, Clone)]
pub struct KeyInfo {
    pub key_type: KeyType,
    pub ttl: i64,        // TTL in seconds (-1 if no expiry)
    pub created_at: i64, // Timestamp in milliseconds
    pub updated_at: i64, // Timestamp in milliseconds
}

/// Stream entry ID (timestamp-sequence)
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct StreamId {
    pub ms: i64,  // Timestamp in milliseconds
    pub seq: i64, // Sequence number within the same millisecond
}

impl StreamId {
    pub fn new(ms: i64, seq: i64) -> Self {
        Self { ms, seq }
    }

    /// Parse stream ID from string like "1234567890123-0" or special values
    pub fn parse(s: &str) -> Option<Self> {
        if s == "-" {
            return Some(Self::min());
        }
        if s == "+" {
            return Some(Self::max());
        }
        if s == "$" {
            // Special: means "last ID" - caller should handle this
            return None;
        }
        if s == ">" {
            // Special: means "new messages only" - caller should handle this
            return None;
        }

        let parts: Vec<&str> = s.split('-').collect();
        if parts.len() == 1 {
            // Just timestamp, seq defaults to 0
            let ms = parts[0].parse().ok()?;
            Some(Self { ms, seq: 0 })
        } else if parts.len() == 2 {
            let ms = parts[0].parse().ok()?;
            let seq = parts[1].parse().ok()?;
            Some(Self { ms, seq })
        } else {
            None
        }
    }

    pub fn min() -> Self {
        Self { ms: 0, seq: 0 }
    }

    pub fn max() -> Self {
        Self {
            ms: i64::MAX,
            seq: i64::MAX,
        }
    }

}

impl std::fmt::Display for StreamId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}-{}", self.ms, self.seq)
    }
}

/// A stream entry with ID and field-value pairs
#[derive(Debug, Clone)]
pub struct StreamEntry {
    pub id: StreamId,
    pub fields: Vec<(Vec<u8>, Vec<u8>)>,
}

impl StreamEntry {
    pub fn new(id: StreamId, fields: Vec<(Vec<u8>, Vec<u8>)>) -> Self {
        Self { id, fields }
    }
}

/// Stream info (returned by XINFO STREAM)
#[derive(Debug, Clone)]
pub struct StreamInfo {
    pub length: i64,
    pub radix_tree_keys: i64,  // Not applicable for SQLite, return 0
    pub radix_tree_nodes: i64, // Not applicable for SQLite, return 0
    pub last_generated_id: StreamId,
    pub first_entry: Option<StreamEntry>,
    pub last_entry: Option<StreamEntry>,
}

/// Consumer group info (returned by XINFO GROUPS)
#[derive(Debug, Clone)]
pub struct ConsumerGroupInfo {
    pub name: String,
    pub consumers: i64, // Number of consumers in this group
    pub pending: i64,   // Number of pending entries
    pub last_delivered_id: StreamId,
}

/// Consumer info (returned by XINFO CONSUMERS)
#[derive(Debug, Clone)]
pub struct ConsumerInfo {
    pub name: String,
    pub pending: i64, // Number of pending entries for this consumer
    pub idle: i64,    // Milliseconds since last interaction
}

/// Pending entry info (returned by XPENDING)
#[derive(Debug, Clone)]
pub struct PendingEntry {
    pub id: StreamId,
    pub consumer: String,
    pub idle: i64,           // Milliseconds since last delivery
    pub delivery_count: i64, // Number of times this entry has been delivered
}

/// Summary for XPENDING without range arguments
#[derive(Debug, Clone)]
pub struct PendingSummary {
    pub count: i64, // Total pending entries in group
    pub smallest_id: Option<StreamId>,
    pub largest_id: Option<StreamId>,
    pub consumers: Vec<(String, i64)>, // Consumer name -> pending count
}

/// History tracking level (three-tier opt-in)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryLevel {
    /// Global history for all databases
    Global,
    /// History for specific database (0-15)
    Database(i32),
    /// History for specific key
    Key,
}

impl HistoryLevel {
    pub fn as_str(&self) -> &'static str {
        match self {
            HistoryLevel::Global => "global",
            HistoryLevel::Database(_) => "database",
            HistoryLevel::Key => "key",
        }
    }
}

/// Retention policy type for history entries
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionType {
    /// Keep all history entries (no limit)
    Unlimited,
    /// Keep entries for N milliseconds (time-based retention)
    Time(i64),
    /// Keep only the last N versions (count-based retention)
    Count(i64),
}

impl RetentionType {
    pub fn as_str(&self) -> &'static str {
        match self {
            RetentionType::Unlimited => "unlimited",
            RetentionType::Time(_) => "time",
            RetentionType::Count(_) => "count",
        }
    }
}

/// History configuration for a specific level and target
#[derive(Debug, Clone)]
pub struct HistoryConfig {
    pub id: i64,
    pub level: HistoryLevel,
    pub target: String, // '*' for global, '0-15' for db, 'db:key' for key
    pub enabled: bool,
    pub retention: RetentionType,
    pub created_at: i64, // Timestamp in milliseconds
}

impl HistoryConfig {
    pub fn new(level: HistoryLevel, target: String, retention: RetentionType) -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        Self {
            id: 0,
            level,
            target,
            enabled: true,
            retention,
            created_at: now,
        }
    }
}

/// A versioned history entry for a key
#[derive(Debug, Clone)]
pub struct HistoryEntry {
    pub id: i64,
    pub key_id: i64,
    pub db: i32,
    pub key: String,
    pub key_type: KeyType,
    pub version_num: i64,
    pub operation: String, // 'SET', 'DEL', 'HSET', 'LPUSH', etc.
    pub timestamp_ms: i64,
    pub data_snapshot: Option<Vec<u8>>, // MessagePack encoded current state
    pub expire_at: Option<i64>,         // TTL at time of operation
}

impl HistoryEntry {
    pub fn new(
        db: i32,
        key: String,
        key_type: KeyType,
        version_num: i64,
        operation: String,
        timestamp_ms: i64,
    ) -> Self {
        Self {
            id: 0,
            key_id: 0,
            db,
            key,
            key_type,
            version_num,
            operation,
            timestamp_ms,
            data_snapshot: None,
            expire_at: None,
        }
    }
}

/// Statistics about history tracking for a key or globally
#[derive(Debug, Clone)]
pub struct HistoryStats {
    pub total_entries: i64,
    pub oldest_timestamp: Option<i64>,
    pub newest_timestamp: Option<i64>,
    pub storage_bytes: i64,
}

impl HistoryStats {
    pub fn new(total: i64, oldest: Option<i64>, newest: Option<i64>, storage: i64) -> Self {
        Self {
            total_entries: total,
            oldest_timestamp: oldest,
            newest_timestamp: newest,
            storage_bytes: storage,
        }
    }
}

// ============================================================================
// Full-Text Search Types (Session 24.1)
// ============================================================================

/// FTS configuration level (four-tier opt-in: global, database, pattern, key)
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FtsLevel {
    /// Global FTS for all databases
    Global,
    /// FTS for specific database (0-15)
    Database(i32),
    /// FTS for keys matching a glob pattern
    Pattern(String),
    /// FTS for specific key
    Key,
}

impl FtsLevel {
    pub fn as_str(&self) -> &'static str {
        match self {
            FtsLevel::Global => "global",
            FtsLevel::Database(_) => "database",
            FtsLevel::Pattern(_) => "pattern",
            FtsLevel::Key => "key",
        }
    }
}

/// FTS configuration for a specific level and target
#[derive(Debug, Clone)]
pub struct FtsConfig {
    pub id: i64,
    pub level: FtsLevel,
    pub target: String, // '*' for global, '0-15' for db, 'glob*' for pattern, 'db:key' for key
    pub enabled: bool,
    pub created_at: i64, // Timestamp in milliseconds
}

impl FtsConfig {
    pub fn new(level: FtsLevel, target: String) -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        Self {
            id: 0,
            level,
            target,
            enabled: true,
            created_at: now,
        }
    }
}

/// A full-text search result
#[derive(Debug, Clone)]
pub struct FtsResult {
    pub db: i32,
    pub key: String,
    pub content: Vec<u8>,
    pub rank: f64,               // BM25 relevance score
    pub snippet: Option<String>, // Highlighted snippet (if requested)
}

impl FtsResult {
    pub fn new(db: i32, key: String, content: Vec<u8>, rank: f64) -> Self {
        Self {
            db,
            key,
            content,
            rank,
            snippet: None,
        }
    }
}

/// Statistics about FTS indexing
#[derive(Debug, Clone)]
pub struct FtsStats {
    pub indexed_keys: i64,
    pub total_tokens: i64,
    pub storage_bytes: i64,
    pub configs: Vec<FtsConfig>,
}

impl FtsStats {
    pub fn new(indexed_keys: i64, total_tokens: i64, storage_bytes: i64) -> Self {
        Self {
            indexed_keys,
            total_tokens,
            storage_bytes,
            configs: Vec::new(),
        }
    }
}

// ============================================================================
// RediSearch-Compatible Types (Session 23)
// ============================================================================

/// FTS5 tokenizer type for TEXT fields
/// See: https://sqlite.org/fts5.html#tokenizers
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum FtTokenizer {
    /// Porter stemmer with unicode61 - good for natural language (default)
    #[default]
    Porter,
    /// Trigram tokenizer - enables substring/fuzzy matching
    /// Supports LIKE/GLOB queries efficiently
    Trigram,
    /// Unicode-aware tokenizer without stemming
    Unicode61,
    /// ASCII-only tokenizer (fastest, English only)
    Ascii,
}

impl FtTokenizer {
    pub fn as_str(&self) -> &'static str {
        match self {
            FtTokenizer::Porter => "porter",
            FtTokenizer::Trigram => "trigram",
            FtTokenizer::Unicode61 => "unicode61",
            FtTokenizer::Ascii => "ascii",
        }
    }

    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "porter" => Some(FtTokenizer::Porter),
            "trigram" => Some(FtTokenizer::Trigram),
            "unicode61" => Some(FtTokenizer::Unicode61),
            "ascii" => Some(FtTokenizer::Ascii),
            _ => None,
        }
    }

    /// Generate the FTS5 tokenize clause
    pub fn to_fts5_clause(&self) -> String {
        match self {
            FtTokenizer::Porter => "tokenize='porter unicode61'".to_string(),
            FtTokenizer::Trigram => "tokenize='trigram'".to_string(),
            FtTokenizer::Unicode61 => "tokenize='unicode61'".to_string(),
            FtTokenizer::Ascii => "tokenize='ascii'".to_string(),
        }
    }
}

/// Field type in an FT index schema
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FtFieldType {
    Text,    // Full-text searchable
    Numeric, // Range queries
    Tag,     // Exact match (no tokenization)
    Geo,     // Geospatial (future)
    Vector,  // Vector similarity (future)
}

impl FtFieldType {
    pub fn as_str(&self) -> &'static str {
        match self {
            FtFieldType::Text => "TEXT",
            FtFieldType::Numeric => "NUMERIC",
            FtFieldType::Tag => "TAG",
            FtFieldType::Geo => "GEO",
            FtFieldType::Vector => "VECTOR",
        }
    }

    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_uppercase().as_str() {
            "TEXT" => Some(FtFieldType::Text),
            "NUMERIC" => Some(FtFieldType::Numeric),
            "TAG" => Some(FtFieldType::Tag),
            "GEO" => Some(FtFieldType::Geo),
            "VECTOR" => Some(FtFieldType::Vector),
            _ => None,
        }
    }
}

/// Algorithm for vector similarity search
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum FtVectorAlgorithm {
    #[default]
    Flat, // Brute-force exact search
    Hnsw, // Hierarchical Navigable Small World (approximate)
}

impl FtVectorAlgorithm {
    pub fn as_str(&self) -> &'static str {
        match self {
            FtVectorAlgorithm::Flat => "FLAT",
            FtVectorAlgorithm::Hnsw => "HNSW",
        }
    }

    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_uppercase().as_str() {
            "FLAT" => Some(FtVectorAlgorithm::Flat),
            "HNSW" => Some(FtVectorAlgorithm::Hnsw),
            _ => None,
        }
    }
}

/// Distance metric for vector similarity
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum FtDistanceMetric {
    #[default]
    Cosine, // Cosine similarity (1 - cosine_distance)
    L2,     // Euclidean distance
    Ip,     // Inner product (dot product)
}

impl FtDistanceMetric {
    pub fn as_str(&self) -> &'static str {
        match self {
            FtDistanceMetric::Cosine => "COSINE",
            FtDistanceMetric::L2 => "L2",
            FtDistanceMetric::Ip => "IP",
        }
    }

    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_uppercase().as_str() {
            "COSINE" => Some(FtDistanceMetric::Cosine),
            "L2" => Some(FtDistanceMetric::L2),
            "IP" => Some(FtDistanceMetric::Ip),
            _ => None,
        }
    }
}

/// Options for VECTOR field type in FT index schema
#[derive(Debug, Clone, Default)]
pub struct FtVectorOptions {
    pub algorithm: FtVectorAlgorithm,
    pub dim: u32,
    pub distance_metric: FtDistanceMetric,
    pub data_type: String, // FLOAT32, FLOAT64
    // HNSW-specific options (stored but HNSW runs as FLAT in v1)
    pub m: Option<u32>,              // Max outgoing edges
    pub ef_construction: Option<u32>, // Build-time search depth
    pub ef_runtime: Option<u32>,      // Query-time search depth
    pub initial_cap: Option<u32>,     // Initial capacity
}

impl FtVectorOptions {
    pub fn new(dim: u32) -> Self {
        Self {
            algorithm: FtVectorAlgorithm::Flat,
            dim,
            distance_metric: FtDistanceMetric::Cosine,
            data_type: "FLOAT32".to_string(),
            m: None,
            ef_construction: None,
            ef_runtime: None,
            initial_cap: None,
        }
    }
}

/// A field definition in an FT index schema
#[derive(Debug, Clone)]
pub struct FtField {
    pub name: String,
    pub field_type: FtFieldType,
    pub sortable: bool,
    pub noindex: bool,
    pub nostem: bool,           // TEXT only: disable stemming
    pub weight: f64,            // TEXT only: field weight for scoring
    pub separator: char,        // TAG only: tag separator (default ',')
    pub case_sensitive: bool,   // TAG only
    pub tokenizer: FtTokenizer, // TEXT only: tokenizer type (porter, trigram, etc.)
    pub vector_options: Option<FtVectorOptions>, // VECTOR only: algorithm, dim, metric
}

impl FtField {
    pub fn new(name: &str, field_type: FtFieldType) -> Self {
        Self {
            name: name.to_string(),
            field_type,
            sortable: false,
            noindex: false,
            nostem: false,
            weight: 1.0,
            separator: ',',
            case_sensitive: false,
            tokenizer: FtTokenizer::default(),
            vector_options: None,
        }
    }

    /// Create a VECTOR field with the specified options
    pub fn vector(name: &str, options: FtVectorOptions) -> Self {
        let mut field = Self::new(name, FtFieldType::Vector);
        field.vector_options = Some(options);
        field
    }

    pub fn text(name: &str) -> Self {
        Self::new(name, FtFieldType::Text)
    }

    /// Create a TEXT field with trigram tokenizer for fuzzy/substring matching
    pub fn text_trigram(name: &str) -> Self {
        let mut field = Self::new(name, FtFieldType::Text);
        field.tokenizer = FtTokenizer::Trigram;
        field
    }

    pub fn numeric(name: &str) -> Self {
        Self::new(name, FtFieldType::Numeric)
    }

    pub fn tag(name: &str) -> Self {
        Self::new(name, FtFieldType::Tag)
    }

    pub fn sortable(mut self) -> Self {
        self.sortable = true;
        self
    }

    /// Set the tokenizer for this TEXT field
    pub fn tokenizer(mut self, tokenizer: FtTokenizer) -> Self {
        self.tokenizer = tokenizer;
        self
    }
}

/// Type of data structure the index is built on
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FtOnType {
    Hash,
    Json,
}

impl FtOnType {
    pub fn as_str(&self) -> &'static str {
        match self {
            FtOnType::Hash => "HASH",
            FtOnType::Json => "JSON",
        }
    }

    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_uppercase().as_str() {
            "HASH" => Some(FtOnType::Hash),
            "JSON" => Some(FtOnType::Json),
            _ => None,
        }
    }
}

/// A RediSearch-compatible index definition
#[derive(Debug, Clone)]
pub struct FtIndex {
    pub id: i64,
    pub name: String,
    pub on_type: FtOnType,
    pub prefixes: Vec<String>,
    pub schema: Vec<FtField>,
    pub language: String,
    pub score_field: Option<String>,
    pub payload_field: Option<String>,
    pub created_at: i64,
}

impl FtIndex {
    pub fn new(name: &str, on_type: FtOnType) -> Self {
        Self {
            id: 0,
            name: name.to_string(),
            on_type,
            prefixes: Vec::new(),
            schema: Vec::new(),
            language: "english".to_string(),
            score_field: None,
            payload_field: None,
            created_at: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64,
        }
    }

    pub fn with_prefix(mut self, prefix: &str) -> Self {
        self.prefixes.push(prefix.to_string());
        self
    }

    pub fn with_field(mut self, field: FtField) -> Self {
        self.schema.push(field);
        self
    }
}

/// RediSearch index info (for FT.INFO)
#[derive(Debug, Clone)]
pub struct FtIndexInfo {
    pub name: String,
    pub on_type: FtOnType,
    pub prefixes: Vec<String>,
    pub schema: Vec<FtField>,
    pub num_docs: i64,
    pub num_terms: i64,
    pub num_records: i64,
    pub inverted_sz_mb: f64,
    pub total_inverted_index_blocks: i64,
    pub max_doc_id: i64,
}

/// A search result from FT.SEARCH
#[derive(Debug, Clone)]
pub struct FtSearchResult {
    pub key: String,
    pub score: f64,
    pub fields: Vec<(String, Vec<u8>)>,
    pub payload: Option<Vec<u8>>,
}

impl FtSearchResult {
    pub fn new(key: String, score: f64) -> Self {
        Self {
            key,
            score,
            fields: Vec::new(),
            payload: None,
        }
    }
}

/// Options for FT.SEARCH
#[derive(Debug, Clone)]
pub struct FtSearchOptions {
    pub nocontent: bool,
    pub verbatim: bool,
    pub nostopwords: bool,
    pub withscores: bool,
    pub withsortkeys: bool,
    pub withpayloads: bool,
    pub limit_offset: i64,
    pub limit_num: i64,
    pub sortby: Option<(String, bool)>, // (field, ascending)
    pub language: Option<String>,
    pub return_fields: Vec<String>,
    pub highlight_fields: Vec<String>,
    pub highlight_tags: Option<(String, String)>, // (open, close) tags for highlighting
    pub summarize_fields: Vec<String>,
    pub summarize_len: Option<usize>,      // Snippet length (default 20 words)
    pub summarize_frags: Option<usize>,    // Number of fragments (default 3)
    pub summarize_separator: Option<String>, // Separator between fragments (default "...")
    pub inkeys: Vec<String>,
    pub infields: Vec<String>,
    pub params: std::collections::HashMap<String, Vec<u8>>, // PARAMS for KNN vector queries
}

impl Default for FtSearchOptions {
    fn default() -> Self {
        Self {
            nocontent: false,
            verbatim: false,
            nostopwords: false,
            withscores: false,
            withsortkeys: false,
            withpayloads: false,
            limit_offset: 0,
            limit_num: 10,
            sortby: None,
            language: None,
            return_fields: Vec::new(),
            highlight_fields: Vec::new(),
            highlight_tags: None,
            summarize_fields: Vec::new(),
            summarize_len: None,
            summarize_frags: None,
            summarize_separator: None,
            inkeys: Vec::new(),
            infields: Vec::new(),
            params: std::collections::HashMap::new(),
        }
    }
}

impl FtSearchOptions {
    pub fn new() -> Self {
        Self::default()
    }
}

/// Reduce function for FT.AGGREGATE
#[derive(Debug, Clone)]
pub enum FtReduceFunction {
    Count,
    CountDistinct(String),     // field
    CountDistinctIsh(String),  // field (approximate)
    Sum(String),               // field
    Min(String),               // field
    Max(String),               // field
    Avg(String),               // field
    StdDev(String),            // field
    Quantile(String, f64),     // field, quantile
    ToList(String),            // field
    FirstValue(String),        // field
    RandomSample(String, i64), // field, count
}

impl FtReduceFunction {
    pub fn name(&self) -> &'static str {
        match self {
            FtReduceFunction::Count => "COUNT",
            FtReduceFunction::CountDistinct(_) => "COUNT_DISTINCT",
            FtReduceFunction::CountDistinctIsh(_) => "COUNT_DISTINCTISH",
            FtReduceFunction::Sum(_) => "SUM",
            FtReduceFunction::Min(_) => "MIN",
            FtReduceFunction::Max(_) => "MAX",
            FtReduceFunction::Avg(_) => "AVG",
            FtReduceFunction::StdDev(_) => "STDDEV",
            FtReduceFunction::Quantile(_, _) => "QUANTILE",
            FtReduceFunction::ToList(_) => "TOLIST",
            FtReduceFunction::FirstValue(_) => "FIRST_VALUE",
            FtReduceFunction::RandomSample(_, _) => "RANDOM_SAMPLE",
        }
    }
}

/// A reducer with optional alias
#[derive(Debug, Clone)]
pub struct FtReducer {
    pub function: FtReduceFunction,
    pub alias: Option<String>,
}

/// GROUPBY clause for FT.AGGREGATE
#[derive(Debug, Clone)]
pub struct FtGroupBy {
    pub fields: Vec<String>,
    pub reducers: Vec<FtReducer>,
}

/// APPLY expression for FT.AGGREGATE
#[derive(Debug, Clone)]
pub struct FtApply {
    pub expression: String,
    pub alias: String,
}

/// Options for FT.AGGREGATE
#[derive(Debug, Clone, Default)]
pub struct FtAggregateOptions {
    pub load_fields: Vec<String>,             // LOAD fields
    pub group_by: Option<FtGroupBy>,          // GROUPBY clause
    pub sort_by: Vec<(String, bool)>,         // (field, ascending)
    pub sort_max: Option<i64>,                // MAX for SORTBY
    pub applies: Vec<FtApply>,                // APPLY expressions
    pub filter: Option<String>,               // FILTER expression
    pub limit_offset: i64,
    pub limit_num: i64,
}

impl FtAggregateOptions {
    pub fn new() -> Self {
        Self {
            limit_num: 10, // Default limit
            ..Default::default()
        }
    }
}

/// A row in aggregate results (map of field -> value)
pub type FtAggregateRow = std::collections::HashMap<String, String>;

/// A suggestion entry for FT.SUGADD/FT.SUGGET
#[derive(Debug, Clone)]
pub struct FtSuggestion {
    pub string: String,
    pub score: f64,
    pub payload: Option<String>,
}

impl FtSuggestion {
    pub fn new(string: &str, score: f64) -> Self {
        Self {
            string: string.to_string(),
            score,
            payload: None,
        }
    }
}

// ============================================================================
// Vector Search Types (Session 24.2) - Feature-gated
// ============================================================================

// ============================================================================
// Redis 8 Vector Types (V* commands)
// ============================================================================

/// Quantization type for vector storage
#[cfg(feature = "vectors")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum VectorQuantization {
    #[default]
    NoQuant, // Full FP32 precision
    Q8,    // 8-bit quantization
    BF16,  // BFloat16
}

#[cfg(feature = "vectors")]
impl VectorQuantization {
    pub fn as_str(&self) -> &'static str {
        match self {
            VectorQuantization::NoQuant => "NOQUANT",
            VectorQuantization::Q8 => "Q8",
            VectorQuantization::BF16 => "BF16",
        }
    }

    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_uppercase().as_str() {
            "NOQUANT" | "FP32" | "NONE" => Some(VectorQuantization::NoQuant),
            "Q8" | "INT8" => Some(VectorQuantization::Q8),
            "BF16" | "BFLOAT16" => Some(VectorQuantization::BF16),
            _ => None,
        }
    }
}

/// A stored vector element in a vector set
#[cfg(feature = "vectors")]
#[derive(Debug, Clone)]
pub struct VectorElement {
    pub id: i64,
    pub key_id: i64,
    pub element: String,
    pub embedding: Vec<f32>,
    pub dimensions: i32,
    pub quantization: VectorQuantization,
    pub attributes: Option<String>,
    pub created_at: i64,
}

/// Vector similarity search result
#[cfg(feature = "vectors")]
#[derive(Debug, Clone)]
pub struct VectorSimResult {
    pub element: String,
    pub score: f64,
    pub attributes: Option<String>,
}

/// Vector set info returned by VINFO
#[cfg(feature = "vectors")]
#[derive(Debug, Clone)]
pub struct VectorSetInfo {
    pub key: String,
    pub cardinality: i64,
    pub dimensions: Option<i32>,
    pub quantization: VectorQuantization,
}

/// Input format for vector data
#[cfg(feature = "vectors")]
#[derive(Debug, Clone)]
pub enum VectorInput {
    /// Raw FP32 blob
    Fp32Blob(Vec<u8>),
    /// VALUES n v1 v2 ... vn format
    Values(Vec<f32>),
    /// Element reference (for VSIM)
    Element(String),
}

// ============================================================================
// Geo Types (feature = "geo")
// ============================================================================

/// Distance unit for geo commands
#[cfg(feature = "geo")]
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum GeoUnit {
    #[default]
    Meters,
    Kilometers,
    Miles,
    Feet,
}

#[cfg(feature = "geo")]
impl GeoUnit {
    pub fn as_str(&self) -> &'static str {
        match self {
            GeoUnit::Meters => "m",
            GeoUnit::Kilometers => "km",
            GeoUnit::Miles => "mi",
            GeoUnit::Feet => "ft",
        }
    }

    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_uppercase().as_str() {
            "M" => Some(GeoUnit::Meters),
            "KM" => Some(GeoUnit::Kilometers),
            "MI" => Some(GeoUnit::Miles),
            "FT" => Some(GeoUnit::Feet),
            _ => None,
        }
    }

    /// Convert meters to this unit
    pub fn from_meters(&self, meters: f64) -> f64 {
        match self {
            GeoUnit::Meters => meters,
            GeoUnit::Kilometers => meters / 1000.0,
            GeoUnit::Miles => meters / 1609.344,
            GeoUnit::Feet => meters * 3.28084,
        }
    }

    /// Convert this unit to meters
    pub fn to_meters(&self, value: f64) -> f64 {
        match self {
            GeoUnit::Meters => value,
            GeoUnit::Kilometers => value * 1000.0,
            GeoUnit::Miles => value * 1609.344,
            GeoUnit::Feet => value / 3.28084,
        }
    }
}

/// A geo member with coordinates and optional computed fields
#[cfg(feature = "geo")]
#[derive(Debug, Clone)]
pub struct GeoMember {
    pub member: String,
    pub longitude: f64,
    pub latitude: f64,
    pub geohash: Option<String>,
    pub distance: Option<f64>,
}

/// Options for GEOSEARCH command
#[cfg(feature = "geo")]
#[derive(Debug, Clone, Default)]
pub struct GeoSearchOptions {
    pub from_member: Option<String>,
    pub from_lonlat: Option<(f64, f64)>,
    pub by_radius: Option<(f64, GeoUnit)>,
    pub by_box: Option<(f64, f64, GeoUnit)>, // width, height, unit
    pub ascending: bool,
    pub count: Option<usize>,
    pub any: bool,
    pub with_coord: bool,
    pub with_dist: bool,
    pub with_hash: bool,
}

// ============================================================================
// Bloom Filter Types (Session 53)
// ============================================================================

/// Bloom filter info returned by BF.INFO
#[derive(Debug, Clone)]
pub struct BloomFilterInfo {
    pub capacity: i64,
    pub size: i64,         // Total filter size in bytes
    pub num_filters: i64,  // Number of sub-filters
    pub num_hashes: i64,   // Number of hash functions
    pub items_added: i64,  // Number of items added
    pub error_rate: f64,   // Target false positive rate
    pub expansion: u32,    // Expansion factor for new sub-filters
}

// ============================================================================
// Time Series Types (Session 53)
// ============================================================================

/// Duplicate policy for time series keys
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DuplicatePolicy {
    Block,
    First,
    Last,
    Min,
    Max,
    Sum,
}

impl DuplicatePolicy {
    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "block" => Some(Self::Block),
            "first" => Some(Self::First),
            "last" => Some(Self::Last),
            "min" => Some(Self::Min),
            "max" => Some(Self::Max),
            "sum" => Some(Self::Sum),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Block => "block",
            Self::First => "first",
            Self::Last => "last",
            Self::Min => "min",
            Self::Max => "max",
            Self::Sum => "sum",
        }
    }
}

/// Compaction rule info returned by TS.INFO
#[derive(Debug, Clone)]
pub struct TSRule {
    pub dest_key: String,
    pub aggregation: String,
    pub bucket_duration: i64,
    pub alignment: i64,
}

/// Time series info returned by TS.INFO
#[derive(Debug, Clone)]
pub struct TSInfo {
    pub total_samples: i64,
    pub first_timestamp: Option<i64>,
    pub last_timestamp: Option<i64>,
    pub retention: i64,
    pub duplicate_policy: DuplicatePolicy,
    pub chunk_size: i64,
    pub labels: Vec<(String, String)>,
    pub rules: Vec<TSRule>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_history_level_global() {
        let level = HistoryLevel::Global;
        assert_eq!(level.as_str(), "global");
        assert_eq!(level, HistoryLevel::Global);
    }

    #[test]
    fn test_history_level_database() {
        let level = HistoryLevel::Database(5);
        assert_eq!(level.as_str(), "database");
        assert_eq!(level, HistoryLevel::Database(5));
    }

    #[test]
    fn test_history_level_key() {
        let level = HistoryLevel::Key;
        assert_eq!(level.as_str(), "key");
        assert_eq!(level, HistoryLevel::Key);
    }

    #[test]
    fn test_retention_type_unlimited() {
        let retention = RetentionType::Unlimited;
        assert_eq!(retention.as_str(), "unlimited");
        assert_eq!(retention, RetentionType::Unlimited);
    }

    #[test]
    fn test_retention_type_time() {
        let retention = RetentionType::Time(2592000000); // 30 days in ms
        assert_eq!(retention.as_str(), "time");
        assert_eq!(retention, RetentionType::Time(2592000000));
    }

    #[test]
    fn test_retention_type_count() {
        let retention = RetentionType::Count(100);
        assert_eq!(retention.as_str(), "count");
        assert_eq!(retention, RetentionType::Count(100));
    }

    #[test]
    fn test_history_config_new() {
        let config = HistoryConfig::new(
            HistoryLevel::Global,
            "*".to_string(),
            RetentionType::Time(2592000000),
        );
        assert_eq!(config.level, HistoryLevel::Global);
        assert_eq!(config.target, "*");
        assert_eq!(config.retention, RetentionType::Time(2592000000));
        assert!(config.enabled);
        assert!(config.created_at > 0);
    }

    #[test]
    fn test_history_config_database() {
        let config = HistoryConfig::new(
            HistoryLevel::Database(0),
            "0".to_string(),
            RetentionType::Count(100),
        );
        assert_eq!(config.level, HistoryLevel::Database(0));
        assert_eq!(config.target, "0");
        assert_eq!(config.retention, RetentionType::Count(100));
    }

    #[test]
    fn test_history_config_key() {
        let config = HistoryConfig::new(
            HistoryLevel::Key,
            "0:mykey".to_string(),
            RetentionType::Unlimited,
        );
        assert_eq!(config.level, HistoryLevel::Key);
        assert_eq!(config.target, "0:mykey");
        assert_eq!(config.retention, RetentionType::Unlimited);
    }

    #[test]
    fn test_history_entry_new() {
        let entry = HistoryEntry::new(
            0,
            "mykey".to_string(),
            KeyType::String,
            1,
            "SET".to_string(),
            1673000000000,
        );
        assert_eq!(entry.db, 0);
        assert_eq!(entry.key, "mykey");
        assert_eq!(entry.key_type, KeyType::String);
        assert_eq!(entry.version_num, 1);
        assert_eq!(entry.operation, "SET");
        assert_eq!(entry.timestamp_ms, 1673000000000);
        assert!(entry.data_snapshot.is_none());
        assert!(entry.expire_at.is_none());
    }

    #[test]
    fn test_history_entry_with_snapshot() {
        let mut entry = HistoryEntry::new(
            0,
            "mykey".to_string(),
            KeyType::String,
            1,
            "SET".to_string(),
            1673000000000,
        );
        entry.data_snapshot = Some(vec![1, 2, 3, 4, 5]);
        entry.expire_at = Some(1673000100000);

        assert_eq!(entry.data_snapshot, Some(vec![1, 2, 3, 4, 5]));
        assert_eq!(entry.expire_at, Some(1673000100000));
    }

    #[test]
    fn test_history_entry_different_types() {
        let types = vec![
            KeyType::String,
            KeyType::Hash,
            KeyType::List,
            KeyType::Set,
            KeyType::ZSet,
            KeyType::Stream,
        ];

        for (idx, key_type) in types.iter().enumerate() {
            let entry = HistoryEntry::new(
                0,
                "key".to_string(),
                *key_type,
                idx as i64,
                "OPERATION".to_string(),
                1000000 + idx as i64,
            );
            assert_eq!(entry.key_type, *key_type);
        }
    }
}
