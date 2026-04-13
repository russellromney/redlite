use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
#[cfg(feature = "vectors")]
use std::sync::Once;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;

use crate::error::{KvError, Result};
use crate::types::{
    ExpireCondition, GetExOption, KeyInfo, KeyType, ListDirection, PollConfig, SetOptions,
    StreamEntry, StreamId,
};
#[cfg(test)]
use crate::types::ZMember;

mod bits;
mod hashes;
mod json;
mod lists;
mod sets;
mod sorted_sets;
mod streams;
mod strings;
mod fts;
mod history;
mod vectors;
mod geo;
mod probabilistic;
mod timeseries;

#[cfg(test)]
mod tests;

// Initialize sqlite-vec extension globally (once, before any connections)
#[cfg(feature = "vectors")]
static INIT_SQLITE_VEC: Once = Once::new();

#[cfg(feature = "vectors")]
fn init_sqlite_vec() {
    INIT_SQLITE_VEC.call_once(|| {
        unsafe {
            rusqlite::ffi::sqlite3_auto_extension(Some(std::mem::transmute(
                sqlite_vec::sqlite3_vec_init as *const (),
            )));
        }
    });
}

#[cfg(not(feature = "vectors"))]
fn init_sqlite_vec() {}

/// Initialize compressed VFS for transparent page-level compression.
/// VFS-level compression works with all SQLite features (search, UPSERT, etc).
#[cfg(feature = "compression")]
static INIT_COMPRESSED_VFS: std::sync::Once = std::sync::Once::new();

#[cfg(feature = "compression")]
fn init_compressed_vfs(base_dir: &std::path::Path) {
    INIT_COMPRESSED_VFS.call_once(|| {
        let vfs = sqlite_compress_vfs::CompressedVfs::new(base_dir, 3);
        sqlite_compress_vfs::register("compressed", vfs)
            .expect("Failed to register compressed VFS");
    });
}

/// Convert Result<T, E> to Result<T, KvError> with context
#[macro_export]
macro_rules! ok_or_internal {
    ($expr:expr, $context:expr) => {
        $expr.map_err(|e| $crate::error::KvError::InternalError(format!("{}: {}", $context, e)))?
    };
}

/// Convert Option<T> to Result<T, KvError> with context
#[macro_export]
macro_rules! some_or_internal {
    ($expr:expr, $context:expr) => {
        $expr.ok_or_else(|| $crate::error::KvError::InternalError($context.into()))?
    };
}

/// Default autovacuum interval in milliseconds (60 seconds)
const DEFAULT_AUTOVACUUM_INTERVAL_MS: i64 = 60_000;

/// Hooks for custom behavior on database operations.
///
/// Implement this trait to add custom logic for access tracking, eviction,
/// metrics, logging, or any other side effects you need.
///
/// # Example
/// ```ignore
/// use redlite::{Db, DbHooks};
/// use std::sync::Arc;
///
/// struct MyHooks;
///
/// impl DbHooks for MyHooks {
///     fn on_get(&self, key: &str, value: Option<&[u8]>) {
///         println!("GET {} -> {:?}", key, value.map(|v| v.len()));
///     }
/// }
///
/// let db = Db::open("db.sqlite").unwrap();
/// db.set_hooks(Some(Arc::new(MyHooks)));
/// ```
pub trait DbHooks: Send + Sync {
    /// Called after a successful GET operation.
    /// `value` is None if the key doesn't exist.
    fn on_get(&self, key: &str, value: Option<&[u8]>) {
        let _ = (key, value);
    }

    /// Called after a successful SET operation.
    fn on_set(&self, key: &str, value: &[u8]) {
        let _ = (key, value);
    }

    /// Called after a DEL operation.
    /// `deleted` is true if the key was deleted, false if it didn't exist.
    fn on_del(&self, key: &str, deleted: bool) {
        let _ = (key, deleted);
    }
}

/// Default number of read-only connections in the pool
const DEFAULT_READ_POOL_SIZE: usize = 8;

/// Default mmap as a fraction of database file size (1.0 = 100%)
const DEFAULT_MMAP_RATIO: f64 = 1.0;

/// Default page cache as a fraction of database file size (0.2 = 20%)
const DEFAULT_CACHE_RATIO: f64 = 0.2;

/// Minimum mmap size in MB (for new/empty databases)
const MIN_MMAP_MB: i64 = 256;

/// Minimum page cache size in MB (for new/empty databases)
const MIN_CACHE_MB: i64 = 64;

/// Compute mmap and cache sizes from file size using default ratios.
/// Returns (mmap_mb, cache_mb).
fn auto_tune_memory(path: &str) -> (i64, i64) {
    let file_size_bytes = std::fs::metadata(path)
        .map(|m| m.len())
        .unwrap_or(0);
    let file_size_mb = (file_size_bytes as f64 / 1_048_576.0).ceil() as i64;

    let mmap_mb = ((file_size_mb as f64 * DEFAULT_MMAP_RATIO).ceil() as i64).max(MIN_MMAP_MB);
    let cache_mb = ((file_size_mb as f64 * DEFAULT_CACHE_RATIO).ceil() as i64).max(MIN_CACHE_MB);
    (mmap_mb, cache_mb)
}

#[allow(dead_code)]
struct DbCore {
    /// Write connection (serialized). Arc-wrapped so it can be shared with
    /// an external connection manager (e.g. HaQLite) in shared mode.
    conn: Arc<parking_lot::Mutex<Connection>>,
    /// Read-only connection pool for concurrent reads (WAL mode)
    read_pool: Vec<parking_lot::Mutex<Connection>>,
    /// Round-robin index for read pool
    read_pool_index: AtomicUsize,
    /// Path to database file (needed to create read connections)
    db_path: String,
    /// Whether autovacuum is enabled (default: true)
    autovacuum_enabled: AtomicBool,
    /// Last cleanup timestamp in milliseconds (shared across all sessions)
    last_cleanup: AtomicI64,
    /// Autovacuum interval in milliseconds (configurable, default: 60s)
    autovacuum_interval_ms: AtomicI64,
    /// Whether the connection is externally managed (e.g. by HaQLite).
    /// When true: checkpoint() is a no-op, and PRAGMAs owned by the
    /// external manager are not set.
    shared: bool,
    /// Optional notifier for server mode (None for embedded mode)
    /// Maps key name to broadcast sender for notifications
    /// Uses RwLock to allow updating after creation (for server mode attachment)
    notifier: RwLock<Option<Arc<RwLock<HashMap<String, broadcast::Sender<()>>>>>>,
    /// Polling configuration for sync blocking operations (blpop_sync, xreadgroup_block_sync, etc.)
    poll_config: RwLock<PollConfig>,
    /// Optional hooks for lifecycle events (pre/post set/get/del)
    hooks: RwLock<Option<Arc<dyn DbHooks>>>,
    /// In-memory HNSW vector cache for accelerating VSIM.
    /// Keyed by (db_number, key_name). Ephemeral; rebuilt from SQLite on cache miss.
    #[cfg(feature = "vectors")]
    vector_cache: dashmap::DashMap<(i32, String), Arc<parking_lot::RwLock<vectors::VectorCache>>>,
    /// Tombstone version counter for WATCH: tracks key modification versions
    /// that survive DEL so that WATCH can detect create+delete cycles.
    /// Keyed by (db_number, key_name). Monotonically increasing per key.
    tombstone_versions: dashmap::DashMap<(i32, String), u64>,
}

/// Database session with per-instance selected database.
///
/// Each `Db` instance has its own `selected_db` state, allowing multiple
/// sessions to operate on different Redis databases concurrently.
///
/// # Example
/// ```
/// use redlite::Db;
///
/// let db = Db::open(":memory:").unwrap();
/// db.set("key", b"value", None).unwrap();
///
/// // Create another session for a different database
/// let mut db2 = db.session();
/// db2.select(1).unwrap();
/// db2.set("key", b"other", None).unwrap();
///
/// // Original session still sees db 0
/// assert_eq!(db.get("key").unwrap(), Some(b"value".to_vec()));
/// ```
#[derive(Clone)]
pub struct Db {
    core: Arc<DbCore>,
    selected_db: i32,
}

/// Simple glob pattern matching (supports *, ?, and [abc])
fn glob_match(pattern: &str, text: &str) -> bool {
    let mut text_idx = 0;
    let mut pattern_idx = 0;
    let text_bytes = text.as_bytes();
    let pattern_bytes = pattern.as_bytes();

    while pattern_idx < pattern_bytes.len() {
        match pattern_bytes[pattern_idx] {
            b'*' => {
                // Skip consecutive '*'
                while pattern_idx < pattern_bytes.len() && pattern_bytes[pattern_idx] == b'*' {
                    pattern_idx += 1;
                }
                // If pattern ends with '*', it matches the rest
                if pattern_idx >= pattern_bytes.len() {
                    return true;
                }
                // Find next match position
                let remaining_pattern =
                    std::str::from_utf8(&pattern_bytes[pattern_idx..]).unwrap_or("");
                while text_idx <= text_bytes.len() {
                    if glob_match(remaining_pattern, &text[text_idx..]) {
                        return true;
                    }
                    text_idx += 1;
                }
                return false;
            }
            b'?' => {
                if text_idx >= text_bytes.len() {
                    return false;
                }
                text_idx += 1;
                pattern_idx += 1;
            }
            b'[' => {
                if text_idx >= text_bytes.len() {
                    return false;
                }
                pattern_idx += 1;
                let mut matched = false;
                let mut negated = false;
                if pattern_idx < pattern_bytes.len() && pattern_bytes[pattern_idx] == b'^' {
                    negated = true;
                    pattern_idx += 1;
                }
                while pattern_idx < pattern_bytes.len() && pattern_bytes[pattern_idx] != b']' {
                    let ch = pattern_bytes[pattern_idx];
                    // Check for range pattern: a-z
                    if pattern_idx + 2 < pattern_bytes.len()
                        && pattern_bytes[pattern_idx + 1] == b'-'
                        && pattern_bytes[pattern_idx + 2] != b']'
                    {
                        let range_end = pattern_bytes[pattern_idx + 2];
                        let (lo, hi) = if ch <= range_end {
                            (ch, range_end)
                        } else {
                            (range_end, ch)
                        };
                        if text_bytes[text_idx] >= lo && text_bytes[text_idx] <= hi {
                            matched = true;
                        }
                        pattern_idx += 3;
                    } else {
                        if ch == text_bytes[text_idx] {
                            matched = true;
                        }
                        pattern_idx += 1;
                    }
                }
                if pattern_idx < pattern_bytes.len() {
                    pattern_idx += 1; // Skip ']'
                }
                if matched == negated {
                    return false;
                }
                text_idx += 1;
            }
            c => {
                if text_idx >= text_bytes.len() || text_bytes[text_idx] != c {
                    return false;
                }
                text_idx += 1;
                pattern_idx += 1;
            }
        }
    }
    text_idx == text_bytes.len()
}

impl Db {
    /// Create read-only connections for the pool with shared cache.
    /// Shared cache means all connections share the same page cache, saving memory
    /// and allowing reads to benefit from pages already loaded by writes.
    fn create_read_pool(path: &str, mmap_bytes: i64, pool_size: usize) -> Vec<parking_lot::Mutex<Connection>> {
        let mut pool = Vec::with_capacity(pool_size);
        // Read-only + shared cache flags - readers share the writer's page cache
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_SHARED_CACHE;
        for _ in 0..pool_size {
            if let Ok(conn) = Connection::open_with_flags(path, flags) {
                // Configure read connection - cache_size shared with writer via SHARED_CACHE
                // mmap needs to match writer for consistent memory-mapped access
                if let Err(e) = conn.execute_batch(&format!(
                    "PRAGMA journal_mode = WAL;
                     PRAGMA synchronous = NORMAL;
                     PRAGMA foreign_keys = ON;
                     PRAGMA busy_timeout = 5000;
                     PRAGMA mmap_size = {};
                     PRAGMA temp_store = MEMORY;",
                    mmap_bytes
                )) {
                    tracing::warn!("Failed to configure read pool connection: {}", e);
                }
                pool.push(parking_lot::Mutex::new(conn));
            }
        }
        pool
    }

    /// Get a read connection from the pool using round-robin distribution.
    /// Falls back to write connection if pool is empty (e.g., :memory: databases).
    /// Returns the pool index for the acquired connection (or None if using write conn).
    fn get_read_conn_index(&self) -> Option<usize> {
        if self.core.read_pool.is_empty() {
            return None;
        }
        let idx = self.core.read_pool_index.fetch_add(1, Ordering::Relaxed) % self.core.read_pool.len();
        Some(idx)
    }

    /// Get current time in milliseconds (for TTL handling)
    pub(crate) fn now_ms() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
    }

    /// Open or create a database at the given path.
    ///
    /// Auto-tunes memory settings based on file size:
    /// - **mmap**: 100% of database file size (min 256MB)
    /// - **page cache**: 20% of database file size (min 64MB)
    ///
    /// For explicit control, use `open_with_full_options()`.
    pub fn open(path: &str) -> Result<Self> {
        let is_memory_db = path == ":memory:";

        let (mmap_mb, cache_mb) = if is_memory_db {
            (0, MIN_CACHE_MB)
        } else {
            auto_tune_memory(path)
        };

        let db = Self::open_with_full_options(path, cache_mb, mmap_mb, DEFAULT_READ_POOL_SIZE)?;

        // Verify database integrity on startup
        let errors = db.verify_integrity()?;
        if !errors.is_empty() {
            return Err(KvError::Other(format!(
                "Database integrity check failed: {}",
                errors.join(", ")
            )));
        }

        // Set query timeout to 1 second (protects against long-running queries)
        db.set_query_timeout(1000)?;

        Ok(db)
    }

    /// Open an in-memory database (useful for testing)
    pub fn open_memory() -> Result<Self> {
        Self::open(":memory:")
    }

    /// Open a database with a specific cache size in MB.
    ///
    /// Larger cache = more reads served from RAM = faster.
    /// Default is 64MB. Set to your available RAM for best performance.
    ///
    /// # Example
    /// ```
    /// use redlite::Db;
    ///
    /// // Use 1GB cache for high-performance reads
    /// let db = Db::open_with_cache("mydata.db", 1024).unwrap();
    ///
    /// // Use 256MB cache
    /// let db = Db::open_with_cache("mydata.db", 256).unwrap();
    /// ```
    pub fn open_with_cache(path: &str, cache_mb: i64) -> Result<Self> {
        // Legacy API: cache_mb controls both page cache and mmap (4x cache)
        // For new code, prefer open_with_full_options() for explicit control
        let mmap_mb = cache_mb * 4;
        Self::open_with_full_options(path, cache_mb, mmap_mb, DEFAULT_READ_POOL_SIZE)
    }

    /// Open a database with configurable mmap size and read pool size.
    ///
    /// **mmap is the primary memory setting** - it controls how much of the database
    /// file the OS maps into memory for fast access. Page cache is fixed at 64MB.
    /// For dynamic cache sizing, use `open_with_full_options()`.
    ///
    /// - `mmap_mb`: Memory-mapped I/O size in MB. Default auto-tune uses 100% of DB size.
    /// - `pool_size`: Number of read-only connections for concurrent reads (WAL mode).
    ///
    /// # Example
    /// ```
    /// use redlite::Db;
    ///
    /// // 2GB mmap (covers a 2GB database), 8 reader connections
    /// let db = Db::open_with_options("mydata.db", 2048, 8).unwrap();
    /// ```
    pub fn open_with_options(path: &str, mmap_mb: i64, pool_size: usize) -> Result<Self> {
        // Fixed page cache - mmap is the primary memory setting
        let cache_mb: i64 = 64;
        Self::open_with_full_options(path, cache_mb, mmap_mb, pool_size)
    }

    /// Open a database with auto-tuned mmap and page cache based on file size.
    ///
    /// - **mmap**: 100% of database file size (virtual memory, cheap)
    /// - **page cache**: 20% of database file size (committed memory)
    /// - **read pool**: Uses provided pool_size for concurrent readers
    ///
    /// # Example
    /// ```
    /// use redlite::Db;
    ///
    /// // Auto-tune based on file size with 8 reader connections
    /// let db = Db::open_file_auto("mydata.db", 8).unwrap();
    /// ```
    pub fn open_file_auto(path: &str, pool_size: usize) -> Result<Self> {
        let (mmap_mb, cache_mb) = auto_tune_memory(path);
        Self::open_with_full_options(path, cache_mb, mmap_mb, pool_size)
    }

    /// Open a database with fully configurable cache, mmap, and pool size.
    ///
    /// - `cache_mb`: SQLite page cache in MB (fallback when mmap misses)
    /// - `mmap_mb`: Memory-mapped I/O size in MB (primary - set to DB size for best perf)
    /// - `pool_size`: Number of read-only connections for concurrent reads
    ///
    /// # Example
    /// ```
    /// use redlite::Db;
    ///
    /// // 64MB cache, 2GB mmap, 16 readers
    /// let db = Db::open_with_full_options("mydata.db", 64, 2048, 16).unwrap();
    /// ```
    pub fn open_with_full_options(path: &str, cache_mb: i64, mmap_mb: i64, pool_size: usize) -> Result<Self> {
        // Initialize sqlite-vec extension before opening connection
        init_sqlite_vec();

        // Detect database type and set smart defaults
        let is_memory_db = path == ":memory:";

        // Open with shared cache for file-based databases so all connections share page cache
        let conn = if is_memory_db {
            Connection::open(path)?
        } else {
            let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_SHARED_CACHE;
            Connection::open_with_flags(path, flags)?
        };

        // Base pragmas (WAL mode, etc.)
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;
             PRAGMA temp_store = MEMORY;",
        )?;

        // Apply cache size (negative = KB, so multiply by 1000)
        let cache_kb = cache_mb * 1000;
        conn.execute_batch(&format!("PRAGMA cache_size = -{};", cache_kb))?;

        // Apply mmap size (primary memory setting for reads)
        let mmap_bytes = mmap_mb * 1024 * 1024;
        conn.execute_batch(&format!("PRAGMA mmap_size = {};", mmap_bytes))?;

        // Create read-only connection pool for file-based databases
        // Readers share page cache with writer (SHARED_CACHE) and use same mmap
        let read_pool = if is_memory_db {
            Vec::new()
        } else {
            Self::create_read_pool(path, mmap_bytes, pool_size)
        };

        let core = Arc::new(DbCore {
            conn: Arc::new(parking_lot::Mutex::new(conn)),
            read_pool,
            read_pool_index: AtomicUsize::new(0),
            db_path: path.to_string(),
            autovacuum_enabled: AtomicBool::new(true),
            last_cleanup: AtomicI64::new(0),
            autovacuum_interval_ms: AtomicI64::new(DEFAULT_AUTOVACUUM_INTERVAL_MS),
            shared: false,
            notifier: RwLock::new(None),
            poll_config: RwLock::new(PollConfig::default()),
            hooks: RwLock::new(None),
            #[cfg(feature = "vectors")]
            vector_cache: dashmap::DashMap::new(),
            tombstone_versions: dashmap::DashMap::new(),
        });

        let db = Self {
            core,
            selected_db: 0,
        };

        db.migrate()?;
        Ok(db)
    }

    /// Get the current read pool size
    pub fn read_pool_size(&self) -> usize {
        self.core.read_pool.len()
    }

    /// Open a database with transparent VFS-level compression.
    ///
    /// Uses page-level compression that works with all SQLite features
    /// including FTS5 search, UPSERT, and WAL mode.
    ///
    /// Compressor is selected at compile time via sqlite-compress-vfs features:
    /// - `zstd` (default): Best compression ratio
    /// - `lz4`: Fastest compression/decompression
    /// - `snappy`: Very fast, moderate compression
    ///
    /// # Example
    /// ```ignore
    /// use redlite::Db;
    ///
    /// let db = Db::open_compressed("/path/to/data.db").unwrap();
    /// ```
    #[cfg(feature = "compression")]
    pub fn open_compressed(path: &str) -> Result<Self> {
        use std::path::Path;
        init_sqlite_vec();

        let db_path = Path::new(path);
        let base_dir = db_path.parent().unwrap_or(Path::new(".")).to_path_buf();
        init_compressed_vfs(&base_dir);

        let (mmap_mb, cache_mb) = auto_tune_memory(path);

        let conn = Connection::open_with_flags_and_vfs(
            db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_CREATE,
            "compressed",
        )?;

        // Base pragmas
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;
             PRAGMA temp_store = MEMORY;",
        )?;

        // Apply auto-tuned memory settings
        let cache_kb = cache_mb * 1000;
        conn.execute_batch(&format!("PRAGMA cache_size = -{};", cache_kb))?;
        let mmap_bytes = mmap_mb * 1024 * 1024;
        conn.execute_batch(&format!("PRAGMA mmap_size = {};", mmap_bytes))?;

        let core = Arc::new(DbCore {
            conn: Arc::new(parking_lot::Mutex::new(conn)),
            read_pool: Vec::new(), // Compressed VFS doesn't support shared cache
            read_pool_index: AtomicUsize::new(0),
            db_path: path.to_string(),
            autovacuum_enabled: AtomicBool::new(true),
            last_cleanup: AtomicI64::new(0),
            autovacuum_interval_ms: AtomicI64::new(DEFAULT_AUTOVACUUM_INTERVAL_MS),
            shared: false,
            notifier: RwLock::new(None),
            poll_config: RwLock::new(PollConfig::default()),
            hooks: RwLock::new(None),
            #[cfg(feature = "vectors")]
            vector_cache: dashmap::DashMap::new(),
            tombstone_versions: dashmap::DashMap::new(),
        });

        let db = Self {
            core,
            selected_db: 0,
        };

        db.migrate()?;
        Ok(db)
    }

    /// Open an encrypted database using SQLCipher.
    ///
    /// Requires the `encryption` feature (build with `--no-default-features --features encryption,geo`).
    /// The key can be a passphrase or raw key in hex format.
    ///
    /// # Example
    /// ```ignore
    /// use redlite::Db;
    ///
    /// // Using a passphrase
    /// let db = Db::open_encrypted("secure.db", "my-secret-passphrase").unwrap();
    ///
    /// // Using a raw 256-bit key (64 hex chars)
    /// let db = Db::open_encrypted("secure.db", "x'0102030405...'").unwrap();
    /// ```
    #[cfg(feature = "encryption")]
    pub fn open_encrypted(path: &str, key: &str) -> Result<Self> {
        init_sqlite_vec();

        let conn = Connection::open(path)?;

        // Set the encryption key (SQLCipher PRAGMA)
        conn.execute_batch(&format!("PRAGMA key = '{}';", key.replace('\'', "''")))
            .map_err(|e| KvError::Other(format!("Failed to set encryption key: {}", e)))?;

        let is_memory_db = path == ":memory:";
        let (mmap_mb, cache_mb) = if is_memory_db {
            (0, MIN_CACHE_MB)
        } else {
            auto_tune_memory(path)
        };

        // Base pragmas
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;
             PRAGMA temp_store = MEMORY;",
        )?;

        // Apply auto-tuned memory settings
        let cache_kb = cache_mb * 1000;
        conn.execute_batch(&format!("PRAGMA cache_size = -{};", cache_kb))?;
        let mmap_bytes: i64 = mmap_mb * 1024 * 1024;
        conn.execute_batch(&format!("PRAGMA mmap_size = {};", mmap_bytes))?;

        // Create read pool for file-based databases
        let read_pool = if is_memory_db {
            Vec::new()
        } else {
            Self::create_read_pool(path, mmap_bytes, DEFAULT_READ_POOL_SIZE)
        };

        let core = Arc::new(DbCore {
            conn: Arc::new(parking_lot::Mutex::new(conn)),
            read_pool,
            read_pool_index: AtomicUsize::new(0),
            db_path: path.to_string(),
            autovacuum_enabled: AtomicBool::new(true),
            last_cleanup: AtomicI64::new(0),
            autovacuum_interval_ms: AtomicI64::new(DEFAULT_AUTOVACUUM_INTERVAL_MS),
            shared: false,
            notifier: RwLock::new(None),
            poll_config: RwLock::new(PollConfig::default()),
            hooks: RwLock::new(None),
            #[cfg(feature = "vectors")]
            vector_cache: dashmap::DashMap::new(),
            tombstone_versions: dashmap::DashMap::new(),
        });

        let db = Self {
            core,
            selected_db: 0,
        };

        db.migrate()?;
        Ok(db)
    }

    /// Create a Db from an externally-managed shared connection handle.
    ///
    /// The connection must already be open and in WAL mode. This constructor
    /// applies redlite's schema and custom functions but does NOT set
    /// journal_mode, synchronous, mmap_size, or wal_autocheckpoint PRAGMAs.
    /// Those are owned by the external connection manager (e.g. HaQLite).
    ///
    /// The read pool is empty in shared mode: all operations use the single
    /// shared connection. This is acceptable for managed Redis workloads.
    pub fn from_shared_connection(
        conn: Arc<parking_lot::Mutex<rusqlite::Connection>>,
        cache_mb: i64,
    ) -> Result<Self> {
        // Init sqlite-vec if vectors feature enabled
        init_sqlite_vec();

        // Apply only PRAGMAs that don't conflict with HaQLite.
        // Do NOT set: journal_mode, synchronous, mmap_size, wal_autocheckpoint
        {
            let c = conn.lock();
            c.execute_batch(
                "PRAGMA foreign_keys = ON;
                 PRAGMA busy_timeout = 5000;
                 PRAGMA temp_store = MEMORY;",
            )?;
            let pages = (cache_mb * 1024 * 1024 / 4096).max(64);
            c.execute_batch(&format!("PRAGMA cache_size = -{}", pages))?;
        }

        let core = Arc::new(DbCore {
            conn,
            read_pool: vec![], // No read pool in shared mode
            read_pool_index: AtomicUsize::new(0),
            db_path: String::new(),
            autovacuum_enabled: AtomicBool::new(false), // Disabled in shared mode
            last_cleanup: AtomicI64::new(0),
            autovacuum_interval_ms: AtomicI64::new(DEFAULT_AUTOVACUUM_INTERVAL_MS),
            shared: true,
            notifier: RwLock::new(None),
            poll_config: RwLock::new(PollConfig::default()),
            hooks: RwLock::new(None),
            #[cfg(feature = "vectors")]
            vector_cache: dashmap::DashMap::new(),
            tombstone_versions: dashmap::DashMap::new(),
        });

        let db = Db { core, selected_db: 0 };
        db.migrate()?;
        Ok(db)
    }

    /// Set the page cache size in MB at runtime.
    /// Also updates mmap to 5x cache (matching the default 100%/20% ratio).
    /// Propagates mmap to all read pool connections.
    pub fn set_cache_mb(&self, cache_mb: i64) -> Result<()> {
        let mmap_mb = cache_mb * 5;
        self.set_memory(cache_mb, mmap_mb)
    }

    /// Set page cache and mmap independently at runtime (both in MB).
    /// Updates writer connection and propagates mmap to all read pool connections.
    /// Page cache is already shared via SQLITE_OPEN_SHARED_CACHE.
    pub fn set_memory(&self, cache_mb: i64, mmap_mb: i64) -> Result<()> {
        let cache_kb = cache_mb * 1000;

        // Update writer connection page cache
        let conn = self.core.conn.lock();
        conn.execute_batch(&format!("PRAGMA cache_size = -{};", cache_kb))?;

        // In shared mode, skip mmap changes (HaQLite/turbolite manages page access)
        if self.core.shared {
            return Ok(());
        }

        let mmap_bytes = mmap_mb * 1024 * 1024;
        conn.execute_batch(&format!("PRAGMA mmap_size = {};", mmap_bytes))?;
        drop(conn);

        // Propagate mmap to read pool connections
        // (page cache is shared via SQLITE_OPEN_SHARED_CACHE, but mmap is per-connection)
        for reader in &self.core.read_pool {
            let rconn = reader.lock();
            let _ = rconn.execute_batch(&format!("PRAGMA mmap_size = {};", mmap_bytes));
        }

        Ok(())
    }

    /// Get current cache size in MB.
    pub fn cache_mb(&self) -> Result<i64> {
        let conn = self.core.conn.lock();
        let cache_size: i64 = conn.query_row("PRAGMA cache_size", [], |r| r.get(0))?;
        // Negative means KB
        Ok(if cache_size < 0 {
            -cache_size / 1000
        } else {
            cache_size * 4 / 1000
        })
    }

    /// Checkpoint the WAL file to persist changes to the main database file.
    ///
    /// This truncates the WAL file after checkpointing, which is useful for
    /// reducing disk usage before stopping a database.
    ///
    /// # Example
    /// ```
    /// use redlite::Db;
    ///
    /// let db = Db::open("mydata.db").unwrap();
    /// db.checkpoint().unwrap();
    /// ```
    pub fn checkpoint(&self) -> Result<()> {
        if self.core.shared {
            return Ok(()); // External manager handles checkpoints
        }
        let conn = self.core.conn.lock();
        conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
        Ok(())
    }

    /// Release as much memory as possible by shrinking internal caches.
    ///
    /// This is useful before stopping a database to free up memory resources.
    ///
    /// # Example
    /// ```
    /// use redlite::Db;
    ///
    /// let db = Db::open("mydata.db").unwrap();
    /// db.shrink_memory().unwrap();
    /// ```
    pub fn shrink_memory(&self) -> Result<()> {
        if self.core.shared {
            return Ok(()); // External manager handles memory lifecycle
        }
        let conn = self.core.conn.lock();
        conn.execute_batch("PRAGMA shrink_memory;")?;
        Ok(())
    }

    /// Create a new session sharing the same database backend.
    /// The new session starts at database 0.
    pub fn session(&self) -> Self {
        Self {
            core: Arc::clone(&self.core),
            selected_db: 0,
        }
    }

    /// Verify database integrity on startup.
    /// Returns a vector of error messages (empty if no errors).
    pub fn verify_integrity(&self) -> Result<Vec<String>> {
        let conn = self.core.conn.lock();
        let mut stmt = conn.prepare("PRAGMA integrity_check")?;
        let errors: Vec<String> = stmt
            .query_map([], |row| row.get(0))?
            .filter_map(|r| r.ok())
            .filter(|s: &String| s != "ok")
            .collect();
        Ok(errors)
    }

    /// Set query timeout using SQLite's progress handler.
    /// Timeout is specified in milliseconds.
    /// Note: This sets a per-connection timeout. Each query that runs longer than
    /// the timeout will be interrupted.
    fn set_query_timeout(&self, _timeout_ms: i64) -> Result<()> {
        // Note: SQLite's progress_handler requires a 'static callback, which makes it
        // difficult to implement a per-query timeout. For now, we rely on:
        // 1. WAL busy_timeout (5000ms) - prevents lock contention issues
        // 2. Application-level timeouts in async contexts
        //
        // Future improvement: Use a thread-local or connection-specific timeout mechanism
        // if long-running queries become an issue.
        Ok(())
    }

    /// Run schema migrations
    fn migrate(&self) -> Result<()> {
        let conn = self.core.conn.lock();
        conn.execute_batch(include_str!("../schema.sql"))?;
        conn.execute_batch(include_str!("../schema_history.sql"))?;
        conn.execute_batch(include_str!("../schema_fts.sql"))?;
        conn.execute_batch(include_str!("../schema_ft.sql"))?; // RediSearch-compatible indexes
        #[cfg(feature = "vectors")]
        conn.execute_batch(include_str!("../schema_vectors.sql"))?;
        #[cfg(feature = "geo")]
        conn.execute_batch(include_str!("../schema_geo.sql"))?;
        conn.execute_batch(include_str!("../schema_bloom.sql"))?;
        conn.execute_batch(include_str!("../schema_hll.sql"))?;
        conn.execute_batch(include_str!("../schema_timeseries.sql"))?;

        // Migration: Add version column to keys table if it doesn't exist
        // SQLite doesn't support ADD COLUMN IF NOT EXISTS, so we check first
        let has_version: bool = conn
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('keys') WHERE name = 'version'",
                [],
                |row| row.get::<_, i32>(0).map(|c| c > 0),
            )
            .unwrap_or(false);

        if !has_version {
            conn.execute(
                "ALTER TABLE keys ADD COLUMN version INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }

        // Migration: Add last_accessed column for LRU eviction
        let has_last_accessed: bool = conn
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('keys') WHERE name = 'last_accessed'",
                [],
                |row| row.get::<_, i32>(0).map(|c| c > 0),
            )
            .unwrap_or(false);

        if !has_last_accessed {
            conn.execute(
                "ALTER TABLE keys ADD COLUMN last_accessed INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_keys_last_accessed ON keys(last_accessed)",
                [],
            )?;
        }

        // Migration: Add access_count column for LFU eviction
        let has_access_count: bool = conn
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('keys') WHERE name = 'access_count'",
                [],
                |row| row.get::<_, i32>(0).map(|c| c > 0),
            )
            .unwrap_or(false);

        if !has_access_count {
            conn.execute(
                "ALTER TABLE keys ADD COLUMN access_count INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_keys_access_count ON keys(access_count)",
                [],
            )?;
        }

        // Migration: Add expire_at column to hashes table for per-field TTL (Redis 7.4+)
        let has_hashes_expire: bool = conn
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('hashes') WHERE name = 'expire_at'",
                [],
                |row| row.get::<_, i32>(0).map(|c| c > 0),
            )
            .unwrap_or(false);

        if !has_hashes_expire {
            conn.execute(
                "ALTER TABLE hashes ADD COLUMN expire_at INTEGER",
                [],
            )?;
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_hashes_expire ON hashes(key_id, expire_at) WHERE expire_at IS NOT NULL",
                [],
            )?;
        }

        // Migration: Add lua_libraries and lua_functions tables for FUNCTION/FCALL
        let has_lua_libraries: bool = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='lua_libraries'",
                [],
                |row| row.get::<_, i32>(0).map(|c| c > 0),
            )
            .unwrap_or(false);

        if !has_lua_libraries {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS lua_libraries (
                    name TEXT PRIMARY KEY,
                    engine TEXT NOT NULL DEFAULT 'lua',
                    code TEXT NOT NULL,
                    created_at INTEGER NOT NULL DEFAULT (unixepoch('now', 'subsec') * 1000)
                );
                CREATE TABLE IF NOT EXISTS lua_functions (
                    name TEXT PRIMARY KEY,
                    library_name TEXT NOT NULL REFERENCES lua_libraries(name) ON DELETE CASCADE,
                    description TEXT,
                    flags TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_lua_functions_library ON lua_functions(library_name);",
            )?;
        }

        // Migration: Add retention, duplicate_policy, chunk_size to timeseries_meta
        let has_ts_retention: bool = conn
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('timeseries_meta') WHERE name = 'retention'",
                [],
                |row| row.get::<_, i32>(0).map(|c| c > 0),
            )
            .unwrap_or(false);

        if !has_ts_retention {
            conn.execute_batch(
                "ALTER TABLE timeseries_meta ADD COLUMN retention INTEGER NOT NULL DEFAULT 0;
                 ALTER TABLE timeseries_meta ADD COLUMN duplicate_policy TEXT NOT NULL DEFAULT 'last';
                 ALTER TABLE timeseries_meta ADD COLUMN chunk_size INTEGER NOT NULL DEFAULT 4096;",
            )?;
        }

        // Migration: Add timeseries_labels table
        let has_ts_labels: bool = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='timeseries_labels'",
                [],
                |row| row.get::<_, i32>(0).map(|c| c > 0),
            )
            .unwrap_or(false);

        if !has_ts_labels {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS timeseries_labels (
                    key_id INTEGER NOT NULL REFERENCES keys(id) ON DELETE CASCADE,
                    label TEXT NOT NULL,
                    value TEXT NOT NULL,
                    PRIMARY KEY (key_id, label)
                );
                CREATE INDEX IF NOT EXISTS idx_ts_labels_lookup ON timeseries_labels(label, value);",
            )?;
        }

        // Migration: Add timeseries_rules table
        let has_ts_rules: bool = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='timeseries_rules'",
                [],
                |row| row.get::<_, i32>(0).map(|c| c > 0),
            )
            .unwrap_or(false);

        if !has_ts_rules {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS timeseries_rules (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    source_key_id INTEGER NOT NULL REFERENCES keys(id) ON DELETE CASCADE,
                    dest_key_id INTEGER NOT NULL REFERENCES keys(id) ON DELETE CASCADE,
                    aggregation TEXT NOT NULL,
                    bucket_duration INTEGER NOT NULL,
                    alignment INTEGER NOT NULL DEFAULT 0,
                    UNIQUE(source_key_id, dest_key_id)
                );",
            )?;
        }

        // Migration: Add distance_metric column to vector_sets + fix key types
        #[cfg(feature = "vectors")]
        {
            let has_distance_metric: bool = conn
                .query_row(
                    "SELECT COUNT(*) FROM pragma_table_info('vector_sets') WHERE name = 'distance_metric'",
                    [],
                    |row| row.get::<_, i32>(0).map(|c| c > 0),
                )
                .unwrap_or(false);

            if !has_distance_metric {
                conn.execute(
                    "ALTER TABLE vector_sets ADD COLUMN distance_metric TEXT DEFAULT 'COSINE'",
                    [],
                )?;
            }

            // Migrate existing vector keys from KeyType::String (1) to KeyType::VectorSet (11)
            conn.execute(
                "UPDATE keys SET type = ?1 WHERE type = 1 AND id IN (SELECT DISTINCT key_id FROM vector_sets)",
                rusqlite::params![crate::types::KeyType::VectorSet as i32],
            )?;

            // Drop redundant index if it exists (idx_vector_sets_key_id is covered by idx_vector_sets_element)
            conn.execute_batch("DROP INDEX IF EXISTS idx_vector_sets_key_id")?;
        }

        Ok(())
    }

    /// Select a database (0-15)
    pub fn select(&mut self, db: i32) -> Result<()> {
        if !(0..=15).contains(&db) {
            return Err(KvError::SyntaxError);
        }
        self.selected_db = db;
        Ok(())
    }

    /// Get current database number
    pub fn current_db(&self) -> i32 {
        self.selected_db
    }

    /// Enable or disable autovacuum (automatic cleanup of expired keys)
    pub fn set_autovacuum(&self, enabled: bool) {
        self.core
            .autovacuum_enabled
            .store(enabled, Ordering::Release);
    }

    /// Check if autovacuum is enabled
    pub fn autovacuum_enabled(&self) -> bool {
        self.core.autovacuum_enabled.load(Ordering::Acquire)
    }

    /// Set autovacuum interval in milliseconds (default: 60000 = 60s)
    pub fn set_autovacuum_interval(&self, interval_ms: i64) {
        self.core
            .autovacuum_interval_ms
            .store(interval_ms.max(1000), Ordering::Release); // Min 1 second
    }

    /// Get current autovacuum interval in milliseconds
    pub fn autovacuum_interval(&self) -> i64 {
        self.core.autovacuum_interval_ms.load(Ordering::Acquire)
    }

    /// Set polling configuration for sync blocking operations
    /// (blpop_sync, brpop_sync, xread_block_sync, xreadgroup_block_sync)
    pub fn set_poll_config(&self, config: PollConfig) {
        *self.core.poll_config.write().unwrap_or_else(|e| e.into_inner()) = config;
    }

    /// Get current polling configuration
    pub fn poll_config(&self) -> PollConfig {
        *self.core.poll_config.read().unwrap_or_else(|e| e.into_inner())
    }

    /// Check if an error is SQLITE_LOCKED (error code 262), which occurs with
    /// shared-cache mode and is NOT handled by busy_timeout (which only handles SQLITE_BUSY).
    fn is_sqlite_locked(err: &KvError) -> bool {
        matches!(
            err,
            KvError::Sqlite(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error { code: rusqlite::ErrorCode::DatabaseLocked, .. },
                _
            ))
        )
    }

    /// Set hooks for custom behavior on database operations.
    ///
    /// # Example
    /// ```ignore
    /// use redlite::{Db, DbHooks};
    /// use std::sync::Arc;
    ///
    /// struct MyHooks;
    ///
    /// impl DbHooks for MyHooks {
    ///     fn on_get(&self, key: &str, value: Option<&[u8]>) {
    ///         println!("GET {}", key);
    ///     }
    /// }
    ///
    /// let db = Db::open(":memory:").unwrap();
    /// db.set_hooks(Some(Arc::new(MyHooks)));
    /// ```
    pub fn set_hooks(&self, hooks: Option<Arc<dyn DbHooks>>) {
        *self.core.hooks.write().unwrap_or_else(|e| e.into_inner()) = hooks;
    }

    /// Call on_get hook if hooks are set
    fn call_on_get(&self, key: &str, value: Option<&[u8]>) {
        if let Ok(guard) = self.core.hooks.read() {
            if let Some(ref hooks) = *guard {
                hooks.on_get(key, value);
            }
        }
    }

    /// Call on_set hook if hooks are set
    fn call_on_set(&self, key: &str, value: &[u8]) {
        if let Ok(guard) = self.core.hooks.read() {
            if let Some(ref hooks) = *guard {
                hooks.on_set(key, value);
            }
        }
    }

    /// Call on_del hook if hooks are set
    fn call_on_del(&self, key: &str, deleted: bool) {
        if let Ok(guard) = self.core.hooks.read() {
            if let Some(ref hooks) = *guard {
                hooks.on_del(key, deleted);
            }
        }
    }

    /// Maybe run autovacuum if enabled and interval has passed.
    /// Called on read operations. Uses atomic compare-exchange to ensure
    /// only one connection does cleanup per interval.
    fn maybe_autovacuum(&self) {
        if !self.core.autovacuum_enabled.load(Ordering::Acquire) {
            return;
        }

        let now = Self::now_ms();
        let last = self.core.last_cleanup.load(Ordering::Acquire);
        let interval = self.core.autovacuum_interval_ms.load(Ordering::Acquire);

        if now - last < interval {
            return;
        }

        // Try to claim cleanup duty (only one connection wins)
        if self
            .core
            .last_cleanup
            .compare_exchange(last, now, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            // We won - delete all expired keys (across all dbs, no SQLite VACUUM)
            let conn = self.core.conn.lock();
            let _ = conn.execute(
                "DELETE FROM keys WHERE expire_at IS NOT NULL AND expire_at <= ?1",
                params![now],
            );
            // Also clean up expired hash fields (Redis 7.4+ per-field TTL)
            let _ = conn.execute(
                "DELETE FROM hashes WHERE expire_at IS NOT NULL AND expire_at <= ?1",
                params![now],
            );
        }
    }


    /// Get key_id for a given key name
    pub fn get_key_id(&self, key: &str) -> Result<Option<i64>> {
        let conn = self.core.conn.lock();
        let db = self.selected_db;

        match conn.query_row(
            "SELECT id FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| row.get(0),
        ) {
            Ok(id) => Ok(Some(id)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Calculate approximate memory usage for a specific key in bytes
    /// Includes key name, value(s), and metadata overhead
    pub fn calculate_key_memory(&self, key_id: i64) -> Result<u64> {
        let conn = self.core.conn.lock();

        // Get key metadata: key length and type
        let (key_len, key_type): (usize, i32) = conn.query_row(
            "SELECT length(key), type FROM keys WHERE id = ?1",
            params![key_id],
            |row| Ok((row.get::<_, String>(0)?.len(), row.get(1)?)),
        )?;

        // Calculate value size based on type
        let value_size: u64 = match key_type {
            t if t == KeyType::String as i32 => {
                // Sum of string value length
                conn.query_row(
                    "SELECT COALESCE(length(value), 0) FROM strings WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap_or(0) as u64
            }
            t if t == KeyType::Hash as i32 => {
                // Sum of all field + value lengths
                conn.query_row(
                    "SELECT COALESCE(SUM(length(field) + length(value)), 0) FROM hashes WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap_or(0) as u64
            }
            t if t == KeyType::List as i32 => {
                // Sum of all list value lengths
                conn.query_row(
                    "SELECT COALESCE(SUM(length(value)), 0) FROM lists WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap_or(0) as u64
            }
            t if t == KeyType::Set as i32 => {
                // Sum of all set member lengths
                conn.query_row(
                    "SELECT COALESCE(SUM(length(member)), 0) FROM sets WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap_or(0) as u64
            }
            t if t == KeyType::ZSet as i32 => {
                // Sum of all member lengths + 8 bytes per score (REAL = 8 bytes)
                let member_size: i64 = conn
                    .query_row(
                        "SELECT COALESCE(SUM(length(member)), 0) FROM zsets WHERE key_id = ?1",
                        params![key_id],
                        |row| row.get(0),
                    )
                    .unwrap_or(0);
                let score_count: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
                        params![key_id],
                        |row| row.get(0),
                    )
                    .unwrap_or(0);
                (member_size + score_count * 8) as u64
            }
            t if t == KeyType::Stream as i32 => {
                // Sum of all stream entry data lengths
                conn.query_row(
                    "SELECT COALESCE(SUM(length(data)), 0) FROM streams WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap_or(0) as u64
            }
            _ => 0,
        };

        // Fixed overhead per key:
        // - Metadata (id, db, key, type, timestamps, access tracking): ~100 bytes
        // - Index entries: ~50 bytes
        const FIXED_OVERHEAD: u64 = 150;

        Ok(key_len as u64 + value_size + FIXED_OVERHEAD)
    }

    /// Calculate total memory usage for all keys in current database
    pub fn total_memory_usage(&self) -> Result<u64> {
        let conn = self.core.conn.lock();
        let db = self.selected_db;

        // Get all key IDs in current database
        let mut stmt = conn.prepare("SELECT id FROM keys WHERE db = ?1")?;
        let key_ids: Vec<i64> = stmt
            .query_map(params![db], |row| row.get(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        drop(stmt);
        drop(conn);

        // Sum memory for all keys
        let mut total: u64 = 0;
        for key_id in key_ids {
            total += self.calculate_key_memory(key_id)?;
        }

        Ok(total)
    }

    /// GET key
    pub fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        // No autovacuum on reads - keep read path fast
        // Autovacuum happens on write operations instead

        // Use read pool for concurrent reads (WAL mode)
        let conn_guard;
        let write_guard;
        let conn: &Connection = if let Some(idx) = self.get_read_conn_index() {
            conn_guard = self.core.read_pool[idx].lock();
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock();
            &*write_guard
        };

        let db = self.selected_db;
        let now = Self::now_ms();

        // Single LEFT JOIN query to get key metadata and value in one roundtrip
        // LEFT JOIN allows us to detect non-string keys (value will be NULL)
        // This eliminates the N+1 pattern (was 2 queries, now 1)
        let result: std::result::Result<(i64, i32, Option<i64>, Option<Vec<u8>>), _> = conn.query_row(
            "SELECT k.id, k.type, k.expire_at, s.value
             FROM keys k
             LEFT JOIN strings s ON k.id = s.key_id
             WHERE k.db = ?1 AND k.key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        );

        let result = match result {
            Ok((_key_id, key_type, expire_at, value_opt)) => {
                // Check expiration - return None for expired keys, autovacuum will clean up
                if let Some(exp) = expire_at {
                    if exp <= now {
                        return Ok(None);
                    }
                }

                // Check type - must be string
                if key_type != KeyType::String as i32 {
                    return Err(KvError::WrongType);
                }

                Ok(value_opt)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        };

        // Call on_get hook
        if let Ok(ref value) = result {
            self.call_on_get(key, value.as_deref());
        }

        result
    }

    /// SET key value [TTL]
    pub fn set(&self, key: &str, value: &[u8], ttl: Option<Duration>) -> Result<()> {
        self.set_opts(
            key,
            value,
            SetOptions {
                ttl,
                ..Default::default()
            },
        )
        .map(|_| ())
    }

    /// SET with options, returns (was_set, old_value_if_GET)
    ///
    /// When `opts.get` is true, the old value is fetched atomically within
    /// the same lock acquisition as the write, preventing race conditions.
    pub fn set_opts(&self, key: &str, value: &[u8], opts: SetOptions) -> Result<(bool, Option<Vec<u8>>)> {
        let conn = self.core.conn.lock();
        let db = self.selected_db;
        let now = Self::now_ms();

        // Query existing key info (used for NX/XX, KEEPTTL, and GET — single query)
        let existing = match conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i32>(1)?, row.get::<_, Option<i64>>(2)?)),
        ) {
            Ok(info) => Some(info),
            Err(rusqlite::Error::QueryReturnedNoRows) => None,
            Err(e) => return Err(e.into()),
        };

        // Key is "alive" if it exists and is not expired
        let alive = existing
            .as_ref()
            .map_or(false, |(_, _, exp)| exp.map_or(true, |e| e > now));

        // If GET option, fetch old value atomically (within same lock)
        let old_value = if opts.get {
            if let Some((key_id, key_type, _)) = &existing {
                if !alive {
                    None
                } else if *key_type != KeyType::String as i32 {
                    return Err(KvError::WrongType);
                } else {
                    conn.query_row(
                        "SELECT value FROM strings WHERE key_id = ?1",
                        params![key_id],
                        |row| row.get::<_, Vec<u8>>(0),
                    )
                    .ok()
                }
            } else {
                None
            }
        } else {
            None
        };

        // Check NX/XX conditions (return old_value even on failure for GET)
        if opts.nx && alive {
            return Ok((false, old_value));
        }
        if opts.xx && !alive {
            return Ok((false, old_value));
        }

        // Determine expire_at based on options priority: keepttl > expire_at_ms > ttl
        let expire_at: Option<i64> = if opts.keepttl {
            if alive {
                existing.as_ref().and_then(|(_, _, exp)| *exp)
            } else {
                None
            }
        } else if let Some(abs) = opts.expire_at_ms {
            Some(abs)
        } else {
            opts.ttl.map(|d| now + d.as_millis() as i64)
        };

        // Upsert key and get key_id in one query using RETURNING
        let key_id: i64 = conn.query_row(
            "INSERT INTO keys (db, key, type, expire_at, updated_at, version)
             VALUES (?1, ?2, ?3, ?4, ?5, 1)
             ON CONFLICT(db, key) DO UPDATE SET
                 type = excluded.type,
                 expire_at = excluded.expire_at,
                 updated_at = excluded.updated_at,
                 version = version + 1
             RETURNING id",
            params![db, key, KeyType::String as i32, expire_at, now],
            |row| row.get(0),
        )?;

        // Upsert value
        conn.execute(
            "INSERT INTO strings (key_id, value) VALUES (?1, ?2)
             ON CONFLICT(key_id) DO UPDATE SET value = excluded.value",
            params![key_id, value],
        )?;

        // Release connection before recording history
        drop(conn);

        // Record history for SET operation with data snapshot
        let _ = self.record_history(db, key, "SET", Some(value.to_vec()));

        // Index for FTS if enabled
        let _ = self.fts_index(key, value);

        // Call on_set hook
        self.call_on_set(key, value);

        Ok((true, old_value))
    }

    /// DEL key [key ...]
    pub fn del(&self, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock();
        let db = self.selected_db;
        let now = Self::now_ms();

        // Get key IDs and types before deleting (for unindexing hash keys)
        let placeholders: String = (0..keys.len())
            .map(|i| format!("?{}", i + 2))
            .collect::<Vec<_>>()
            .join(",");

        let select_sql = format!(
            "SELECT id, key, type FROM keys WHERE db = ?1 AND key IN ({}) AND (expire_at IS NULL OR expire_at > ?{})",
            placeholders,
            keys.len() + 2
        );

        let mut select_stmt = conn.prepare(&select_sql)?;
        let mut params_vec: Vec<&dyn rusqlite::ToSql> = vec![&db];
        for key in keys {
            params_vec.push(key);
        }
        params_vec.push(&now);

        let key_info: Vec<(i64, String, i32)> = select_stmt
            .query_map(params_vec.as_slice(), |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, i32>(2)?))
            })?
            .filter_map(|r| r.ok())
            .collect();
        drop(select_stmt);

        // Wrap tombstone bumps + delete in a transaction for crash safety
        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<usize> {
            // Bump tombstone versions for WATCH: record that these keys were modified
            // so that WATCH can detect create+delete cycles even after the row is gone.
            for (_id, key_name, _type) in &key_info {
                let map_key = (db, key_name.clone());
                let table_ver: u64 = conn
                    .query_row(
                        "SELECT version FROM keys WHERE db = ?1 AND key = ?2",
                        params![db, key_name],
                        |row| row.get::<_, i64>(0).map(|v| v as u64),
                    )
                    .unwrap_or(0);
                let current_tombstone = self
                    .core
                    .tombstone_versions
                    .get(&map_key)
                    .map(|v| *v)
                    .unwrap_or(0);
                self.core
                    .tombstone_versions
                    .insert(map_key, std::cmp::max(table_ver, current_tombstone) + 1);
            }

            // Now delete the keys
            let delete_sql = format!(
                "DELETE FROM keys WHERE db = ?1 AND key IN ({})",
                (0..keys.len())
                    .map(|i| format!("?{}", i + 2))
                    .collect::<Vec<_>>()
                    .join(",")
            );

            let mut delete_stmt = conn.prepare(&delete_sql)?;

            let mut delete_params: Vec<&dyn rusqlite::ToSql> = vec![&db];
            for key in keys {
                delete_params.push(key);
            }

            let count = delete_stmt.execute(delete_params.as_slice())?;
            Ok(count)
        })();

        match result {
            Ok(count) => {
                conn.execute_batch("COMMIT")?;
                drop(conn);

                // Record history and deindex only for keys that actually existed
                for (_key_id, key_name, _key_type) in &key_info {
                    let _ = self.record_history(db, key_name, "DEL", None);
                    let _ = self.fts_deindex(key_name);
                }

                // Unindex from RediSearch FTS5 tables for hash keys
                for (key_id, key, key_type) in &key_info {
                    if *key_type == 2 {
                        // Type 2 = Hash
                        let _ = self.ft_unindex_document(key, *key_id);
                    }
                }

                // Call on_del hooks for each key
                let deleted_keys: std::collections::HashSet<&str> =
                    key_info.iter().map(|(_, k, _)| k.as_str()).collect();
                for key in keys {
                    self.call_on_del(key, deleted_keys.contains(*key));
                    // Evict vector cache for deleted keys
                    #[cfg(feature = "vectors")]
                    self.vector_cache_evict(key);
                }

                Ok(count as i64)
            }
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }

    /// TYPE key - returns key type or None if not found
    pub fn key_type(&self, key: &str) -> Result<Option<KeyType>> {
        // Use read pool for concurrent reads (WAL mode)
        let conn_guard;
        let write_guard;
        let conn: &Connection = if let Some(idx) = self.get_read_conn_index() {
            conn_guard = self.core.read_pool[idx].lock();
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock();
            &*write_guard
        };

        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<i32, _> = conn.query_row(
            "SELECT type FROM keys
             WHERE db = ?1 AND key = ?2
             AND (expire_at IS NULL OR expire_at > ?3)",
            params![db, key, now],
            |row| row.get(0),
        );

        match result {
            Ok(type_int) => Ok(KeyType::from_i32(type_int)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// TTL key - returns remaining TTL in seconds (-2 if no key, -1 if no expiry)
    pub fn ttl(&self, key: &str) -> Result<i64> {
        // Use read pool for concurrent reads (WAL mode)
        let conn_guard;
        let write_guard;
        let conn: &Connection = if let Some(idx) = self.get_read_conn_index() {
            conn_guard = self.core.read_pool[idx].lock();
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock();
            &*write_guard
        };

        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<(i64, Option<i64>), _> = conn.query_row(
            "SELECT id, expire_at FROM keys
             WHERE db = ?1 AND key = ?2
             AND (expire_at IS NULL OR expire_at > ?3)",
            params![db, key, now],
            |row| Ok((row.get(0)?, row.get(1)?)),
        );

        match result {
            Ok((_key_id, Some(expire_at))) => Ok((expire_at - now) / 1000),
            Ok((_key_id, None)) => Ok(-1), // No expiry
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(-2), // Key not found
            Err(e) => Err(e.into()),
        }
    }

    /// PTTL key - returns remaining TTL in milliseconds (-2 if no key, -1 if no expiry)
    pub fn pttl(&self, key: &str) -> Result<i64> {
        // Use read pool for concurrent reads (WAL mode)
        let conn_guard;
        let write_guard;
        let conn: &Connection = if let Some(idx) = self.get_read_conn_index() {
            conn_guard = self.core.read_pool[idx].lock();
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock();
            &*write_guard
        };

        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<(i64, Option<i64>), _> = conn.query_row(
            "SELECT id, expire_at FROM keys
             WHERE db = ?1 AND key = ?2
             AND (expire_at IS NULL OR expire_at > ?3)",
            params![db, key, now],
            |row| Ok((row.get(0)?, row.get(1)?)),
        );

        match result {
            Ok((_key_id, Some(expire_at))) => Ok(expire_at - now),
            Ok((_key_id, None)) => Ok(-1), // No expiry
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(-2), // Key not found
            Err(e) => Err(e.into()),
        }
    }

    /// EXPIRETIME key - returns the absolute Unix timestamp (in seconds) at which the key will expire.
    /// Returns -2 if the key does not exist, -1 if the key exists but has no associated expiry.
    pub fn expiretime(&self, key: &str) -> Result<i64> {
        // Use read pool for concurrent reads (WAL mode)
        let conn_guard;
        let write_guard;
        let conn: &Connection = if let Some(idx) = self.get_read_conn_index() {
            conn_guard = self.core.read_pool[idx].lock();
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock();
            &*write_guard
        };
        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<Option<i64>, _> = conn.query_row(
            "SELECT expire_at FROM keys
             WHERE db = ?1 AND key = ?2
             AND (expire_at IS NULL OR expire_at > ?3)",
            params![db, key, now],
            |row| row.get(0),
        );

        match result {
            Ok(Some(expire_at)) => Ok(expire_at / 1000), // Convert ms to seconds
            Ok(None) => Ok(-1), // Key exists but no expiry
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(-2), // Key not found or expired
            Err(e) => Err(e.into()),
        }
    }

    /// PEXPIRETIME key - returns the absolute Unix timestamp (in milliseconds) at which the key will expire.
    /// Returns -2 if the key does not exist, -1 if the key exists but has no associated expiry.
    pub fn pexpiretime(&self, key: &str) -> Result<i64> {
        // Use read pool for concurrent reads (WAL mode)
        let conn_guard;
        let write_guard;
        let conn: &Connection = if let Some(idx) = self.get_read_conn_index() {
            conn_guard = self.core.read_pool[idx].lock();
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock();
            &*write_guard
        };
        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<Option<i64>, _> = conn.query_row(
            "SELECT expire_at FROM keys
             WHERE db = ?1 AND key = ?2
             AND (expire_at IS NULL OR expire_at > ?3)",
            params![db, key, now],
            |row| row.get(0),
        );

        match result {
            Ok(Some(expire_at)) => Ok(expire_at), // Already in milliseconds
            Ok(None) => Ok(-1), // Key exists but no expiry
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(-2), // Key not found or expired
            Err(e) => Err(e.into()),
        }
    }

    /// COPY source destination [DB dest-db] [REPLACE] - copy a key to another key
    /// Returns true if the key was copied, false if source doesn't exist or dest exists without REPLACE.
    pub fn copy(&self, source: &str, dest: &str, dest_db: Option<i32>, replace: bool) -> Result<bool> {
        let conn = self.core.conn.lock();
        let src_db = self.selected_db;
        let target_db = dest_db.unwrap_or(src_db);
        let now = Self::now_ms();

        // Get source key info
        let src_info: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![src_db, source],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        let (src_id, src_type, src_expire_at) = match src_info {
            Ok((id, t, exp)) => {
                // Check expiration
                if let Some(e) = exp {
                    if e <= now {
                        let _ = conn.execute("DELETE FROM keys WHERE id = ?1", params![id]);
                        return Ok(false);
                    }
                }
                (id, t, exp)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => return Ok(false),
            Err(e) => return Err(e.into()),
        };

        // Self-copy: avoid data loss from delete-before-copy with REPLACE
        // Must come after source existence check so COPY of nonexistent key returns false
        if src_db == target_db && source == dest {
            return Ok(replace);
        }

        // Check dest key
        let dest_info: std::result::Result<i64, _> = conn.query_row(
            "SELECT id FROM keys WHERE db = ?1 AND key = ?2",
            params![target_db, dest],
            |row| row.get(0),
        );

        // Wrap mutating operations in a transaction for crash safety
        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<bool> {
            match dest_info {
                Ok(dest_id) => {
                    // Check if dest key is expired
                    let dest_expire: std::result::Result<Option<i64>, _> = conn.query_row(
                        "SELECT expire_at FROM keys WHERE id = ?1",
                        params![dest_id],
                        |row| row.get(0),
                    );
                    let dest_expired = match dest_expire {
                        Ok(Some(exp)) if exp <= now => true,
                        _ => false,
                    };

                    if !dest_expired && !replace {
                        return Ok(false);
                    }
                    // Delete dest key (CASCADE handles data tables)
                    conn.execute(
                        "DELETE FROM keys WHERE db = ?1 AND key = ?2",
                        params![target_db, dest],
                    )?;
                }
                Err(rusqlite::Error::QueryReturnedNoRows) => {
                    // Dest doesn't exist, good to proceed
                }
                Err(e) => return Err(e.into()),
            }

            // Insert new key entry
            conn.execute(
                "INSERT INTO keys (db, key, type, expire_at, version) VALUES (?1, ?2, ?3, ?4, 1)",
                params![target_db, dest, src_type, src_expire_at],
            )?;
            let new_id = conn.last_insert_rowid();

            // Copy type-specific data based on KeyType enum values
            match src_type {
                t if t == KeyType::String as i32 => {
                    conn.execute(
                        "INSERT INTO strings (key_id, value) SELECT ?1, value FROM strings WHERE key_id = ?2",
                        params![new_id, src_id],
                    )?;
                }
                t if t == KeyType::Hash as i32 => {
                    conn.execute(
                        "INSERT INTO hashes (key_id, field, value, expire_at) SELECT ?1, field, value, expire_at FROM hashes WHERE key_id = ?2",
                        params![new_id, src_id],
                    )?;
                }
                t if t == KeyType::List as i32 => {
                    conn.execute(
                        "INSERT INTO lists (key_id, pos, value) SELECT ?1, pos, value FROM lists WHERE key_id = ?2",
                        params![new_id, src_id],
                    )?;
                }
                t if t == KeyType::Set as i32 => {
                    conn.execute(
                        "INSERT INTO sets (key_id, member) SELECT ?1, member FROM sets WHERE key_id = ?2",
                        params![new_id, src_id],
                    )?;
                }
                t if t == KeyType::ZSet as i32 => {
                    conn.execute(
                        "INSERT INTO zsets (key_id, member, score) SELECT ?1, member, score FROM zsets WHERE key_id = ?2",
                        params![new_id, src_id],
                    )?;
                }
                t if t == KeyType::Stream as i32 => {
                    // Copy stream entries
                    conn.execute(
                        "INSERT INTO streams (key_id, entry_ms, entry_seq, data) SELECT ?1, entry_ms, entry_seq, data FROM streams WHERE key_id = ?2",
                        params![new_id, src_id],
                    )?;
                    // Copy consumer groups
                    conn.execute(
                        "INSERT INTO stream_groups (key_id, name, last_ms, last_seq) SELECT ?1, name, last_ms, last_seq FROM stream_groups WHERE key_id = ?2",
                        params![new_id, src_id],
                    )?;
                    // Copy consumers (map old group_id → new group_id via group name)
                    conn.execute(
                        "INSERT INTO stream_consumers (group_id, name, seen_time) \
                         SELECT new_g.id, old_c.name, old_c.seen_time \
                         FROM stream_consumers old_c \
                         JOIN stream_groups old_g ON old_c.group_id = old_g.id AND old_g.key_id = ?2 \
                         JOIN stream_groups new_g ON new_g.key_id = ?1 AND new_g.name = old_g.name",
                        params![new_id, src_id],
                    )?;
                    // Copy pending entries (map group_id via name, entry_id via ms+seq)
                    conn.execute(
                        "INSERT INTO stream_pending (key_id, group_id, entry_id, consumer, delivered_at, delivery_count) \
                         SELECT ?1, new_g.id, new_s.id, old_p.consumer, old_p.delivered_at, old_p.delivery_count \
                         FROM stream_pending old_p \
                         JOIN stream_groups old_g ON old_p.group_id = old_g.id AND old_g.key_id = ?2 \
                         JOIN streams old_s ON old_p.entry_id = old_s.id \
                         JOIN stream_groups new_g ON new_g.key_id = ?1 AND new_g.name = old_g.name \
                         JOIN streams new_s ON new_s.key_id = ?1 AND new_s.entry_ms = old_s.entry_ms AND new_s.entry_seq = old_s.entry_seq",
                        params![new_id, src_id],
                    )?;
                }
                t if t == KeyType::Json as i32 => {
                    conn.execute(
                        "INSERT INTO json_docs (key_id, value) SELECT ?1, value FROM json_docs WHERE key_id = ?2",
                        params![new_id, src_id],
                    )?;
                }
                t if t == KeyType::Hll as i32 => {
                    conn.execute(
                        "INSERT INTO hll (key_id, registers) SELECT ?1, registers FROM hll WHERE key_id = ?2",
                        params![new_id, src_id],
                    )?;
                }
                t if t == KeyType::BloomFilter as i32 => {
                    conn.execute(
                        "INSERT INTO bloom_filters (key_id, data) SELECT ?1, data FROM bloom_filters WHERE key_id = ?2",
                        params![new_id, src_id],
                    )?;
                }
                t if t == KeyType::TimeSeries as i32 => {
                    conn.execute(
                        "INSERT INTO timeseries (key_id, timestamp, value) SELECT ?1, timestamp, value FROM timeseries WHERE key_id = ?2",
                        params![new_id, src_id],
                    )?;
                    conn.execute(
                        "INSERT INTO timeseries_meta (key_id, total_samples, first_timestamp, last_timestamp) SELECT ?1, total_samples, first_timestamp, last_timestamp FROM timeseries_meta WHERE key_id = ?2",
                        params![new_id, src_id],
                    )?;
                    // Copy compaction rules where source is the copied key
                    conn.execute(
                        "INSERT OR IGNORE INTO timeseries_rules (source_key_id, dest_key_id, aggregation, bucket_duration, alignment) \
                         SELECT ?1, dest_key_id, aggregation, bucket_duration, alignment \
                         FROM timeseries_rules WHERE source_key_id = ?2",
                        params![new_id, src_id],
                    )?;
                }
                _ => {
                    // Unknown or unsupported type - key entry was created but no data copied
                }
            }

            // Copy vector_sets rows (no-op if none exist for this key).
            #[cfg(feature = "vectors")]
            conn.execute(
                "INSERT INTO vector_sets (key_id, element, embedding, dimensions, quantization, distance_metric, attributes) \
                 SELECT ?1, element, embedding, dimensions, quantization, distance_metric, attributes FROM vector_sets WHERE key_id = ?2",
                params![new_id, src_id],
            )?;

            Ok(true)
        })();

        match result {
            Ok(copied) => {
                if copied {
                    conn.execute_batch("COMMIT")?;
                } else {
                    conn.execute_batch("ROLLBACK")?;
                }
                Ok(copied)
            }
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }

    /// EXISTS key [key ...] - count how many keys exist
    pub fn exists(&self, keys: &[&str]) -> Result<i64> {
        self.maybe_autovacuum();
        if keys.is_empty() {
            return Ok(0);
        }

        // Use read pool for concurrent reads (WAL mode)
        let conn_guard;
        let write_guard;
        let conn: &Connection = if let Some(idx) = self.get_read_conn_index() {
            conn_guard = self.core.read_pool[idx].lock();
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock();
            &*write_guard
        };

        let db = self.selected_db;
        let now = Self::now_ms();

        // Count each key individually (duplicates count separately per Redis semantics)
        let mut count: i64 = 0;
        for key in keys {
            let key_id: Option<i64> = conn
                .query_row(
                    "SELECT id FROM keys
                     WHERE db = ?1 AND key = ?2
                     AND (expire_at IS NULL OR expire_at > ?3)",
                    params![db, key, now],
                    |row| row.get(0),
                )
                .optional()?;
            if key_id.is_some() {
                count += 1;
            }
        }

        Ok(count)
    }

    /// TOUCH key [key ...] - update last_accessed timestamp, return count of existing keys
    pub fn touch(&self, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock();
        let db = self.selected_db;
        let now = Self::now_ms();

        let mut count: i64 = 0;
        for key in keys {
            let updated = conn.execute(
                "UPDATE keys SET last_accessed = ?1, access_count = COALESCE(access_count, 0) + 1
                 WHERE db = ?2 AND key = ?3
                 AND (expire_at IS NULL OR expire_at > ?1)",
                params![now, db, key],
            )?;
            if updated > 0 {
                count += 1;
            }
        }

        Ok(count)
    }

    /// Get the version number of a key for WATCH/UNWATCH optimistic locking.
    /// Returns the key's version from the keys table if it exists, otherwise
    /// falls back to the tombstone version (which survives DEL) so that
    /// WATCH can detect create+delete cycles on non-existent keys.
    pub fn get_version(&self, key: &str) -> Result<u64> {
        let conn = self.core.conn.lock();
        let db = self.selected_db;
        let now = Self::now_ms();

        // Get version of the key (return 0 if key doesn't exist or is expired)
        let version: u64 = conn
            .query_row(
                "SELECT version FROM keys
                 WHERE db = ?1 AND key = ?2
                 AND (expire_at IS NULL OR expire_at > ?3)",
                params![db, key, now],
                |row| row.get::<_, i64>(0).map(|v| v as u64),
            )
            .unwrap_or(0);

        if version > 0 {
            return Ok(version);
        }

        // Key doesn't exist in table — check tombstone for previous deletion version.
        // This allows WATCH to detect create+delete cycles on non-existent keys.
        let tombstone = self
            .core
            .tombstone_versions
            .get(&(db, key.to_string()))
            .map(|v| *v)
            .unwrap_or(0);
        Ok(tombstone)
    }

    /// Internal helper: set expire_at with optional NX/XX/GT/LT condition
    fn set_expire_at_with_condition(
        &self,
        key: &str,
        new_expire_at: i64,
        condition: ExpireCondition,
    ) -> Result<bool> {
        let conn = self.core.conn.lock();
        let db = self.selected_db;
        let now = Self::now_ms();

        // Build the SQL condition based on the flag
        let sql = match condition {
            ExpireCondition::None => {
                "UPDATE keys
                 SET expire_at = ?1, updated_at = ?2, version = version + 1
                 WHERE db = ?3 AND key = ?4
                 AND (expire_at IS NULL OR expire_at > ?2)"
                    .to_string()
            }
            ExpireCondition::NX => {
                "UPDATE keys
                 SET expire_at = ?1, updated_at = ?2, version = version + 1
                 WHERE db = ?3 AND key = ?4
                 AND (expire_at IS NULL OR expire_at > ?2)
                 AND expire_at IS NULL"
                    .to_string()
            }
            ExpireCondition::XX => {
                "UPDATE keys
                 SET expire_at = ?1, updated_at = ?2, version = version + 1
                 WHERE db = ?3 AND key = ?4
                 AND expire_at IS NOT NULL AND expire_at > ?2"
                    .to_string()
            }
            ExpireCondition::GT => {
                "UPDATE keys
                 SET expire_at = ?1, updated_at = ?2, version = version + 1
                 WHERE db = ?3 AND key = ?4
                 AND (expire_at IS NULL OR expire_at > ?2)
                 AND (expire_at IS NULL OR ?1 > expire_at)"
                    .to_string()
            }
            ExpireCondition::LT => {
                "UPDATE keys
                 SET expire_at = ?1, updated_at = ?2, version = version + 1
                 WHERE db = ?3 AND key = ?4
                 AND (expire_at IS NULL OR expire_at > ?2)
                 AND (expire_at IS NOT NULL AND ?1 < expire_at)"
                    .to_string()
            }
        };

        let count = conn.execute(&sql, params![new_expire_at, now, db, key])?;
        Ok(count > 0)
    }

    /// EXPIRE key seconds [NX|XX|GT|LT] - set TTL on key
    pub fn expire(&self, key: &str, seconds: i64) -> Result<bool> {
        self.expire_with_condition(key, seconds, ExpireCondition::None)
    }

    /// EXPIRE key seconds [NX|XX|GT|LT] - set TTL on key with condition
    pub fn expire_with_condition(
        &self,
        key: &str,
        seconds: i64,
        condition: ExpireCondition,
    ) -> Result<bool> {
        let now = Self::now_ms();
        let expire_at = now + (seconds * 1000);
        self.set_expire_at_with_condition(key, expire_at, condition)
    }

    /// KEYS pattern - return all keys matching glob pattern
    pub fn keys(&self, pattern: &str) -> Result<Vec<String>> {
        // Use read pool for concurrent reads (WAL mode)
        let conn_guard;
        let write_guard;
        let conn: &Connection = if let Some(idx) = self.get_read_conn_index() {
            conn_guard = self.core.read_pool[idx].lock();
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock();
            &*write_guard
        };
        let db = self.selected_db;
        let now = Self::now_ms();

        let mut stmt = conn.prepare(
            "SELECT key FROM keys
             WHERE db = ?1
             AND (expire_at IS NULL OR expire_at > ?2)
             AND key GLOB ?3",
        )?;

        let rows = stmt.query_map(params![db, now, pattern], |row| row.get(0))?;

        let mut keys = Vec::new();
        for row in rows {
            keys.push(row?);
        }

        Ok(keys)
    }

    /// RANDOMKEY - return a random key from the current database
    pub fn randomkey(&self) -> Result<Option<String>> {
        // Use read pool for concurrent reads (WAL mode)
        let conn_guard;
        let write_guard;
        let conn: &Connection = if let Some(idx) = self.get_read_conn_index() {
            conn_guard = self.core.read_pool[idx].lock();
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock();
            &*write_guard
        };
        let db = self.selected_db;
        let now = Self::now_ms();

        let key: Option<String> = conn
            .query_row(
                "SELECT key FROM keys WHERE db = ?1 AND (expire_at IS NULL OR expire_at > ?2) ORDER BY RANDOM() LIMIT 1",
                params![db, now],
                |row| row.get(0),
            )
            .optional()?;

        Ok(key)
    }

    /// SCAN cursor [MATCH pattern] [COUNT count] [TYPE type] - cursor-based iteration using rowid pagination
    /// Cursor is an integer string (rowid of last-seen key), or "0" to start from beginning.
    pub fn scan(
        &self,
        cursor: &str,
        pattern: Option<&str>,
        count: usize,
        key_type: Option<&str>,
    ) -> Result<(String, Vec<String>)> {
        // Use read pool for concurrent reads (WAL mode)
        let conn_guard;
        let write_guard;
        let conn: &Connection = if let Some(idx) = self.get_read_conn_index() {
            conn_guard = self.core.read_pool[idx].lock();
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock();
            &*write_guard
        };
        let db = self.selected_db;
        let now = Self::now_ms();

        // Decode cursor: "0" means start from beginning, otherwise integer rowid
        let last_id: i64 = if cursor == "0" || cursor.is_empty() {
            0
        } else {
            cursor
                .parse()
                .map_err(|_| KvError::Other("invalid cursor".to_string()))?
        };

        // Resolve optional TYPE filter to integer type code
        let type_code: Option<i32> = match key_type {
            Some(t) => {
                let code = match t.to_lowercase().as_str() {
                    "string" => Some(KeyType::String as i32),
                    "hash" => Some(KeyType::Hash as i32),
                    "list" => Some(KeyType::List as i32),
                    "set" => Some(KeyType::Set as i32),
                    "zset" => Some(KeyType::ZSet as i32),
                    "stream" => Some(KeyType::Stream as i32),
                    _ => None, // Unknown types match nothing
                };
                Some(code.unwrap_or(-1)) // -1 will match nothing
            }
            None => None,
        };

        // Build SQL dynamically based on which filters are active
        let mut sql = String::from(
            "SELECT id, key FROM keys WHERE db = ?1 AND (expire_at IS NULL OR expire_at > ?2) AND id > ?3",
        );
        if pattern.is_some() {
            sql.push_str(" AND key GLOB ?4");
        }
        if type_code.is_some() {
            let param_idx = if pattern.is_some() { 5 } else { 4 };
            sql.push_str(&format!(" AND type = ?{}", param_idx));
        }
        let limit_idx = match (pattern.is_some(), type_code.is_some()) {
            (true, true) => 6,
            (true, false) | (false, true) => 5,
            (false, false) => 4,
        };
        sql.push_str(&format!(" ORDER BY id LIMIT ?{}", limit_idx));

        let mut stmt = conn.prepare(&sql)?;

        // Build params dynamically
        let mut param_values: Vec<Box<dyn rusqlite::ToSql>> = vec![
            Box::new(db),
            Box::new(now),
            Box::new(last_id),
        ];
        if let Some(p) = pattern {
            param_values.push(Box::new(p.to_string()));
        }
        if let Some(tc) = type_code {
            param_values.push(Box::new(tc));
        }
        param_values.push(Box::new(count as i64));

        let params_refs: Vec<&dyn rusqlite::ToSql> =
            param_values.iter().map(|p| p.as_ref()).collect();

        let rows: Vec<(i64, String)> = stmt
            .query_map(params_refs.as_slice(), |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .filter_map(|r| r.ok())
            .collect();

        // Calculate next cursor: last rowid or "0" if done
        let next_cursor = if rows.len() < count {
            "0".to_string()
        } else if let Some((last_row_id, _)) = rows.last() {
            last_row_id.to_string()
        } else {
            "0".to_string()
        };

        let keys: Vec<String> = rows.into_iter().map(|(_, key)| key).collect();
        Ok((next_cursor, keys))
    }

    /// SSCAN key cursor [MATCH pattern] [COUNT count] - cursor-based iteration over set members
    /// Cursor is an integer string (rowid of last-seen member), or "0" to start from beginning.
    pub fn sscan(
        &self,
        key: &str,
        cursor: &str,
        pattern: Option<&str>,
        count: usize,
    ) -> Result<(String, Vec<Vec<u8>>)> {
        let conn = self.core.conn.lock();

        let key_id = match self.get_set_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(("0".to_string(), Vec::new())),
        };

        // Decode cursor: "0" means start from beginning, otherwise integer rowid
        let last_id: i64 = if cursor == "0" || cursor.is_empty() {
            0
        } else {
            cursor.parse().unwrap_or(0)
        };

        // For sets, pattern matching works on string representation of members
        let sql = match pattern {
            Some(_) => {
                "SELECT rowid, member FROM sets
                 WHERE key_id = ?1 AND rowid > ?2 AND CAST(member AS TEXT) GLOB ?3
                 ORDER BY rowid
                 LIMIT ?4"
            }
            None => {
                "SELECT rowid, member FROM sets
                 WHERE key_id = ?1 AND rowid > ?2
                 ORDER BY rowid
                 LIMIT ?3"
            }
        };

        let mut stmt = conn.prepare(sql)?;

        let rows: Vec<(i64, Vec<u8>)> = match pattern {
            Some(p) => {
                let iter = stmt.query_map(
                    params![key_id, last_id, p, count as i64],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                iter.filter_map(|r| r.ok()).collect()
            }
            None => {
                let iter = stmt.query_map(
                    params![key_id, last_id, count as i64],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                iter.filter_map(|r| r.ok()).collect()
            }
        };

        // Calculate next cursor: last rowid or "0" if done
        let next_cursor = if rows.len() < count {
            "0".to_string()
        } else if let Some((last_row_id, _)) = rows.last() {
            last_row_id.to_string()
        } else {
            "0".to_string()
        };

        let members: Vec<Vec<u8>> = rows.into_iter().map(|(_, member)| member).collect();
        Ok((next_cursor, members))
    }


    // --- Session 26: Additional String/Key Commands ---

    /// GETEX key [EX seconds | PX milliseconds | EXAT unix-time-seconds | PXAT unix-time-milliseconds | PERSIST]
    /// Get value and optionally set/clear expiration
    pub fn getex(&self, key: &str, ttl_option: Option<GetExOption>) -> Result<Option<Vec<u8>>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock();
        let db = self.selected_db;
        let now = Self::now_ms();

        // First check if the key exists and get its type
        let key_info: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match key_info {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration — delete inline within the same lock (no race)
                if let Some(exp) = expire_at {
                    if exp <= now {
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        return Ok(None);
                    }
                }

                // Check type - must be string
                if key_type != KeyType::String as i32 {
                    return Err(KvError::WrongType);
                }

                // Get the string value
                let result: std::result::Result<Vec<u8>, _> = conn.query_row(
                    "SELECT value FROM strings WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get(0),
                );

                // Apply TTL option if provided
                if let Some(opt) = ttl_option {
                    let new_expire: Option<i64> = match opt {
                        GetExOption::Ex(seconds) => {
                            if seconds <= 0 {
                                return Err(KvError::InvalidExpireTime);
                            }
                            Some(now + seconds * 1000)
                        }
                        GetExOption::Px(milliseconds) => {
                            if milliseconds <= 0 {
                                return Err(KvError::InvalidExpireTime);
                            }
                            Some(now + milliseconds)
                        }
                        GetExOption::ExAt(unix_seconds) => {
                            if unix_seconds <= 0 {
                                return Err(KvError::InvalidExpireTime);
                            }
                            Some(unix_seconds.checked_mul(1000).unwrap_or(i64::MAX))
                        }
                        GetExOption::PxAt(unix_milliseconds) => {
                            if unix_milliseconds <= 0 {
                                return Err(KvError::InvalidExpireTime);
                            }
                            Some(unix_milliseconds)
                        }
                        GetExOption::Persist => None,
                    };

                    conn.execute(
                        "UPDATE keys SET expire_at = ?1, updated_at = ?2, version = version + 1 WHERE id = ?3",
                        params![new_expire, now, key_id],
                    )?;
                }

                match result {
                    Ok(value) => Ok(Some(value)),
                    Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
                    Err(e) => Err(e.into()),
                }
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// GETDEL key - get value and delete key (atomic, single lock)
    pub fn getdel(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let conn = self.core.conn.lock();
        let db = self.selected_db;
        let now = Self::now_ms();

        // Get key info
        let key_info = match conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i32>(1)?, row.get::<_, Option<i64>>(2)?)),
        ) {
            Ok(info) => info,
            Err(rusqlite::Error::QueryReturnedNoRows) => return Ok(None),
            Err(e) => return Err(e.into()),
        };

        let (key_id, key_type, expire_at) = key_info;

        // Check expiration
        if expire_at.map_or(false, |e| e <= now) {
            return Ok(None);
        }

        // Must be string
        if key_type != KeyType::String as i32 {
            return Err(KvError::WrongType);
        }

        // Get value
        let value = conn
            .query_row(
                "SELECT value FROM strings WHERE key_id = ?1",
                params![key_id],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .ok();

        // Delete key (CASCADE cleans up strings table)
        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;

        Ok(value)
    }

    /// SETEX key seconds value - set key with expiration in seconds
    pub fn setex(&self, key: &str, seconds: i64, value: &[u8]) -> Result<()> {
        if seconds <= 0 {
            return Err(KvError::InvalidExpireTime);
        }
        self.set(key, value, Some(Duration::from_secs(seconds as u64)))
    }

    /// PSETEX key milliseconds value - set key with expiration in milliseconds
    pub fn psetex(&self, key: &str, milliseconds: i64, value: &[u8]) -> Result<()> {
        if milliseconds <= 0 {
            return Err(KvError::InvalidExpireTime);
        }
        self.set(key, value, Some(Duration::from_millis(milliseconds as u64)))
    }

    /// PERSIST key - remove expiration from key
    pub fn persist(&self, key: &str) -> Result<bool> {
        let conn = self.core.conn.lock();
        let db = self.selected_db;
        let now = Self::now_ms();

        let count = conn.execute(
            "UPDATE keys
             SET expire_at = NULL, updated_at = ?1, version = version + 1
             WHERE db = ?2 AND key = ?3
             AND expire_at IS NOT NULL AND expire_at > ?1",
            params![now, db, key],
        )?;

        Ok(count > 0)
    }

    /// PEXPIRE key milliseconds [NX|XX|GT|LT] - set TTL in milliseconds
    pub fn pexpire(&self, key: &str, milliseconds: i64) -> Result<bool> {
        self.pexpire_with_condition(key, milliseconds, ExpireCondition::None)
    }

    pub fn pexpire_with_condition(
        &self,
        key: &str,
        milliseconds: i64,
        condition: ExpireCondition,
    ) -> Result<bool> {
        let now = Self::now_ms();
        let expire_at = now + milliseconds;
        self.set_expire_at_with_condition(key, expire_at, condition)
    }

    /// EXPIREAT key unix-time-seconds [NX|XX|GT|LT] - set expiration at unix timestamp
    pub fn expireat(&self, key: &str, unix_seconds: i64) -> Result<bool> {
        self.expireat_with_condition(key, unix_seconds, ExpireCondition::None)
    }

    pub fn expireat_with_condition(
        &self,
        key: &str,
        unix_seconds: i64,
        condition: ExpireCondition,
    ) -> Result<bool> {
        let expire_at = unix_seconds * 1000; // Convert to milliseconds
        self.set_expire_at_with_condition(key, expire_at, condition)
    }

    /// PEXPIREAT key unix-time-milliseconds [NX|XX|GT|LT] - set expiration at unix timestamp in milliseconds
    pub fn pexpireat(&self, key: &str, unix_milliseconds: i64) -> Result<bool> {
        self.pexpireat_with_condition(key, unix_milliseconds, ExpireCondition::None)
    }

    pub fn pexpireat_with_condition(
        &self,
        key: &str,
        unix_milliseconds: i64,
        condition: ExpireCondition,
    ) -> Result<bool> {
        self.set_expire_at_with_condition(key, unix_milliseconds, condition)
    }

    /// RENAME key newkey - rename a key
    pub fn rename(&self, key: &str, newkey: &str) -> Result<()> {
        let conn = self.core.conn.lock();
        let db = self.selected_db;
        let now = Self::now_ms();

        // Check if source key exists
        let key_info: std::result::Result<(i64, Option<i64>), _> = conn.query_row(
            "SELECT id, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?)),
        );

        match key_info {
            Ok((key_id, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        drop(conn);
                        let _ = self.del(&[key]);
                        return Err(KvError::NoSuchKey);
                    }
                }

                // If renaming to the same key, just return success
                if key == newkey {
                    return Ok(());
                }

                // Check if destination key exists (for hooks/cleanup)
                let dest_info: Option<(i64, i32)> = conn
                    .query_row(
                        "SELECT id, type FROM keys WHERE db = ?1 AND key = ?2",
                        params![db, newkey],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()?;

                // Wrap mutating operations in a transaction for crash safety
                conn.execute_batch("BEGIN IMMEDIATE")?;
                let result = (|| -> Result<()> {
                    // Delete destination key if exists
                    if dest_info.is_some() {
                        conn.execute(
                            "DELETE FROM keys WHERE db = ?1 AND key = ?2",
                            params![db, newkey],
                        )?;
                    }

                    // Rename the key
                    conn.execute(
                        "UPDATE keys SET key = ?1, updated_at = ?2, version = version + 1 WHERE id = ?3",
                        params![newkey, now, key_id],
                    )?;

                    Ok(())
                })();

                match result {
                    Ok(()) => {
                        conn.execute_batch("COMMIT")?;
                    }
                    Err(e) => {
                        let _ = conn.execute_batch("ROLLBACK");
                        return Err(e);
                    }
                }

                drop(conn);

                // Record history and run hooks for overwritten destination
                if let Some((dest_id, dest_type)) = dest_info {
                    let _ = self.record_history(db, newkey, "DEL", None);
                    let _ = self.fts_deindex(newkey);
                    if dest_type == 2 {
                        // Type 2 = Hash
                        let _ = self.ft_unindex_document(newkey, dest_id);
                    }
                    self.call_on_del(newkey, true);
                }

                // Record history for the rename itself
                let _ = self.record_history(db, key, "RENAME", None);
                let _ = self.record_history(db, newkey, "RENAME", None);

                // Update vector caches: evict old key, re-key cache entry
                #[cfg(feature = "vectors")]
                {
                    let old_cache_key = (self.selected_db, key.to_string());
                    if let Some((_, cache_val)) = self.core.vector_cache.remove(&old_cache_key) {
                        let new_cache_key = (self.selected_db, newkey.to_string());
                        self.core.vector_cache.insert(new_cache_key, cache_val);
                    }
                }

                Ok(())
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Err(KvError::NoSuchKey),
            Err(e) => Err(e.into()),
        }
    }

    /// RENAMENX key newkey - rename key only if newkey doesn't exist
    pub fn renamenx(&self, key: &str, newkey: &str) -> Result<bool> {
        let conn = self.core.conn.lock();
        let db = self.selected_db;
        let now = Self::now_ms();

        // Check if source key exists
        let key_info: std::result::Result<(i64, Option<i64>), _> = conn.query_row(
            "SELECT id, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?)),
        );

        match key_info {
            Ok((key_id, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        drop(conn);
                        let _ = self.del(&[key]);
                        return Err(KvError::NoSuchKey);
                    }
                }

                // Wrap check + rename in a transaction for atomicity
                conn.execute_batch("BEGIN IMMEDIATE")?;
                let result = (|| -> Result<bool> {
                    // Check if destination key exists (inside transaction)
                    let dest_exists: bool = conn
                        .query_row(
                            "SELECT 1 FROM keys WHERE db = ?1 AND key = ?2 AND (expire_at IS NULL OR expire_at > ?3)",
                            params![db, newkey, now],
                            |_| Ok(true),
                        )
                        .unwrap_or(false);

                    if dest_exists {
                        return Ok(false);
                    }

                    // Rename the key
                    conn.execute(
                        "UPDATE keys SET key = ?1, updated_at = ?2, version = version + 1 WHERE id = ?3",
                        params![newkey, now, key_id],
                    )?;

                    Ok(true)
                })();

                match result {
                    Ok(renamed) => {
                        if renamed {
                            conn.execute_batch("COMMIT")?;
                        } else {
                            conn.execute_batch("ROLLBACK")?;
                        }
                        drop(conn);
                        if renamed {
                            let _ = self.record_history(db, key, "RENAME", None);
                            let _ = self.record_history(db, newkey, "RENAME", None);
                        }
                        Ok(renamed)
                    }
                    Err(e) => {
                        let _ = conn.execute_batch("ROLLBACK");
                        Err(e)
                    }
                }
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Err(KvError::NoSuchKey),
            Err(e) => Err(e.into()),
        }
    }

    // JSON operations moved to json.rs

    // List operations moved to lists.rs
    // Set operations moved to sets.rs
    // Sorted Set operations moved to sorted_sets.rs
    // --- Session 10: Server Operations ---

    /// DBSIZE - Return the number of keys in the currently selected database
    pub fn dbsize(&self) -> Result<i64> {
        let conn = self.core.conn.lock();
        let db = self.selected_db;
        let now = Self::now_ms();

        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM keys WHERE db = ?1 AND (expire_at IS NULL OR expire_at > ?2)",
            params![db, now],
            |row| row.get(0),
        )?;

        Ok(count)
    }

    /// FLUSHDB - Delete all keys in the currently selected database
    pub fn flushdb(&self) -> Result<()> {
        let conn = self.core.conn.lock();
        let db = self.selected_db;

        conn.execute("DELETE FROM keys WHERE db = ?1", params![db])?;

        // Clear vector caches for this db
        #[cfg(feature = "vectors")]
        self.core.vector_cache.retain(|k, _| k.0 != db);

        Ok(())
    }

    /// FLUSHALL - Delete all keys from ALL databases
    pub fn flushall(&self) -> Result<()> {
        let conn = self.core.conn.lock();
        conn.execute("DELETE FROM keys", [])?;

        // Clear all vector caches
        #[cfg(feature = "vectors")]
        self.vector_cache_clear();

        Ok(())
    }

    /// Begin a SQLite transaction (BEGIN IMMEDIATE for write-level isolation).
    /// Used by MULTI/EXEC to wrap all queued commands atomically.
    pub fn begin_transaction(&self) -> Result<()> {
        let conn = self.core.conn.lock();
        conn.execute_batch("BEGIN IMMEDIATE")?;
        Ok(())
    }

    /// Commit the current SQLite transaction.
    pub fn commit_transaction(&self) -> Result<()> {
        let conn = self.core.conn.lock();
        conn.execute_batch("COMMIT")?;
        Ok(())
    }

    /// Rollback the current SQLite transaction.
    pub fn rollback_transaction(&self) -> Result<()> {
        let conn = self.core.conn.lock();
        conn.execute_batch("ROLLBACK")?;
        Ok(())
    }

    // --- Session 11: Custom Commands ---

    /// Delete all expired keys across all databases without reclaiming disk space.
    /// Lightweight alternative to vacuum() for background cleanup tasks.
    /// Returns the number of expired keys that were deleted.
    pub fn delete_expired_keys(&self) -> Result<i64> {
        let conn = self.core.conn.lock();
        let now = Self::now_ms();

        // Clean expired hash fields
        conn.execute(
            "DELETE FROM hashes WHERE expire_at IS NOT NULL AND expire_at <= ?1",
            params![now],
        )?;

        // Clean up hash keys with no remaining non-expired fields
        conn.execute(
            "DELETE FROM keys WHERE type = 2 AND NOT EXISTS (SELECT 1 FROM hashes WHERE hashes.key_id = keys.id AND (hashes.expire_at IS NULL OR hashes.expire_at > ?1))",
            params![now],
        )?;

        let deleted = conn.execute(
            "DELETE FROM keys WHERE expire_at IS NOT NULL AND expire_at <= ?1",
            params![now],
        )? as i64;
        Ok(deleted)
    }

    /// VACUUM - Delete all expired keys across all databases and reclaim disk space.
    /// Returns the number of expired keys that were deleted.
    pub fn vacuum(&self) -> Result<i64> {
        let conn = self.core.conn.lock();
        let now = Self::now_ms();

        // Clean expired hash fields
        conn.execute(
            "DELETE FROM hashes WHERE expire_at IS NOT NULL AND expire_at <= ?1",
            params![now],
        )?;

        // Clean up hash keys with no remaining non-expired fields
        conn.execute(
            "DELETE FROM keys WHERE type = 2 AND NOT EXISTS (SELECT 1 FROM hashes WHERE hashes.key_id = keys.id AND (hashes.expire_at IS NULL OR hashes.expire_at > ?1))",
            params![now],
        )?;

        // Delete all expired keys (across all databases)
        let deleted = conn.execute(
            "DELETE FROM keys WHERE expire_at IS NOT NULL AND expire_at <= ?1",
            params![now],
        )? as i64;

        // Run SQLite VACUUM to reclaim disk space
        conn.execute_batch("VACUUM")?;

        Ok(deleted)
    }

    /// KEYINFO key - Get metadata about a key.
    /// Returns None if the key doesn't exist.
    pub fn keyinfo(&self, key: &str) -> Result<Option<KeyInfo>> {
        let conn = self.core.conn.lock();
        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<(i32, Option<i64>, i64, i64), _> = conn.query_row(
            "SELECT type, expire_at, created_at, updated_at
             FROM keys
             WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        );

        match result {
            Ok((type_int, expire_at, created_at, updated_at)) => {
                // Check if key is expired
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Key is expired - delete it and return None
                        drop(conn);
                        let _ = self.del(&[key]);
                        return Ok(None);
                    }
                }

                let key_type = KeyType::from_i32(type_int).ok_or(KvError::InvalidData)?;

                // Calculate TTL in seconds (-1 if no expiry)
                let ttl = match expire_at {
                    Some(exp) => ((exp - now) / 1000).max(0),
                    None => -1,
                };

                Ok(Some(KeyInfo {
                    key_type,
                    ttl,
                    created_at,
                    updated_at,
                }))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    // Stream operations moved to streams.rs
    /// Check if database is in server mode (has notifier attached)
    pub fn is_server_mode(&self) -> bool {
        self.core.notifier.read().unwrap_or_else(|e| e.into_inner()).is_some()
    }

    /// Send notification to all subscribers of a key
    pub async fn notify_key(&self, key: &str) -> Result<()> {
        if let Some(notifier) = self.core.notifier.read().unwrap_or_else(|e| e.into_inner()).as_ref() {
            let map = notifier.read().unwrap_or_else(|e| e.into_inner());
            if let Some(sender) = map.get(key) {
                let _ = sender.send(());
            }
        }
        Ok(())
    }

    /// Subscribe to notifications for a key
    pub async fn subscribe_key(&self, key: &str) -> broadcast::Receiver<()> {
        if let Some(notifier) = self.core.notifier.read().unwrap_or_else(|e| e.into_inner()).as_ref() {
            let notifier = Arc::clone(notifier);
            let mut map = notifier.write().unwrap_or_else(|e| e.into_inner());
            let sender = map
                .entry(key.to_string())
                .or_insert_with(|| {
                    let (tx, _) = broadcast::channel(128);
                    tx
                })
                .clone();
            sender.subscribe()
        } else {
            // For embedded mode - return a never-firing receiver
            let (tx, rx) = broadcast::channel(1);
            drop(tx); // Sender dropped, receiver will never fire
            rx
        }
    }

    /// Attach notifier to database for server mode
    pub fn with_notifier(&self, notifier: Arc<RwLock<HashMap<String, broadcast::Sender<()>>>>) {
        *self.core.notifier.write().unwrap_or_else(|e| e.into_inner()) = Some(notifier);
    }

    /// BLPOP key [key ...] timeout
    /// Block and pop from the left (head) of lists
    pub async fn blpop(&self, keys: &[&str], timeout: f64) -> Result<Option<(String, Vec<u8>)>> {
        // None = block forever (Redis behavior for timeout=0)
        let deadline = if timeout == 0.0 {
            None
        } else {
            Some(tokio::time::Instant::now() + Duration::from_secs_f64(timeout))
        };

        loop {
            // Try immediate pop on all keys (in order)
            for key in keys {
                // Propagate WRONGTYPE errors (matches Redis behavior)
                let values = self.lpop(key, Some(1))?;
                if !values.is_empty() {
                    return Ok(Some(((*key).to_string(), values[0].clone())));
                }
            }

            // Check timeout (only if we have a deadline)
            if let Some(dl) = deadline {
                if tokio::time::Instant::now() >= dl {
                    return Ok(None);
                }
            }

            // Subscribe to all keys and wait for any notification with short timeout
            let mut receivers = Vec::new();
            for key in keys {
                receivers.push(self.subscribe_key(key).await);
            }

            // Wait for the first notification or a short sleep (100ms)
            let wait_duration = match deadline {
                Some(dl) => std::cmp::min(dl.checked_duration_since(tokio::time::Instant::now()).unwrap_or(Duration::ZERO), Duration::from_millis(100)),
                None => Duration::from_millis(100),
            };

            // Set up the first few select branches (up to 5 keys)
            let mut rx_iter = receivers.iter_mut();

            if let Some(rx0) = rx_iter.next() {
                match rx_iter.next() {
                    Some(rx1) => match rx_iter.next() {
                        Some(rx2) => match rx_iter.next() {
                            Some(rx3) => match rx_iter.next() {
                                Some(rx4) => {
                                    tokio::select! {
                                        _ = rx0.recv() => {},
                                        _ = rx1.recv() => {},
                                        _ = rx2.recv() => {},
                                        _ = rx3.recv() => {},
                                        _ = rx4.recv() => {},
                                        _ = tokio::time::sleep(wait_duration) => {},
                                    }
                                }
                                None => {
                                    tokio::select! {
                                        _ = rx0.recv() => {},
                                        _ = rx1.recv() => {},
                                        _ = rx2.recv() => {},
                                        _ = rx3.recv() => {},
                                        _ = tokio::time::sleep(wait_duration) => {},
                                    }
                                }
                            },
                            None => {
                                tokio::select! {
                                    _ = rx0.recv() => {},
                                    _ = rx1.recv() => {},
                                    _ = rx2.recv() => {},
                                    _ = tokio::time::sleep(wait_duration) => {},
                                }
                            }
                        },
                        None => {
                            tokio::select! {
                                _ = rx0.recv() => {},
                                _ = rx1.recv() => {},
                                _ = tokio::time::sleep(wait_duration) => {},
                            }
                        }
                    },
                    None => {
                        tokio::select! {
                            _ = rx0.recv() => {},
                            _ = tokio::time::sleep(wait_duration) => {},
                        }
                    }
                }
            } else {
                // No keys provided (shouldn't happen, but handle it)
                tokio::time::sleep(wait_duration).await;
            }

            // Loop continues and retries
        }
    }

    /// BRPOP key [key ...] timeout
    /// Block and pop from the right (tail) of lists
    pub async fn brpop(&self, keys: &[&str], timeout: f64) -> Result<Option<(String, Vec<u8>)>> {
        // None = block forever (Redis behavior for timeout=0)
        let deadline = if timeout == 0.0 {
            None
        } else {
            Some(tokio::time::Instant::now() + Duration::from_secs_f64(timeout))
        };

        loop {
            // Try immediate pop on all keys (in order)
            for key in keys {
                // Propagate WRONGTYPE errors (matches Redis behavior)
                let values = self.rpop(key, Some(1))?;
                if !values.is_empty() {
                    return Ok(Some(((*key).to_string(), values[0].clone())));
                }
            }

            // Check timeout (only if we have a deadline)
            if let Some(dl) = deadline {
                if tokio::time::Instant::now() >= dl {
                    return Ok(None);
                }
            }

            // Subscribe to all keys and wait for any notification with short timeout
            let mut receivers = Vec::new();
            for key in keys {
                receivers.push(self.subscribe_key(key).await);
            }

            // Wait for the first notification or a short sleep (100ms)
            let wait_duration = match deadline {
                Some(dl) => std::cmp::min(dl.checked_duration_since(tokio::time::Instant::now()).unwrap_or(Duration::ZERO), Duration::from_millis(100)),
                None => Duration::from_millis(100),
            };

            // Set up the first few select branches (up to 5 keys)
            let mut rx_iter = receivers.iter_mut();

            if let Some(rx0) = rx_iter.next() {
                match rx_iter.next() {
                    Some(rx1) => match rx_iter.next() {
                        Some(rx2) => match rx_iter.next() {
                            Some(rx3) => match rx_iter.next() {
                                Some(rx4) => {
                                    tokio::select! {
                                        _ = rx0.recv() => {},
                                        _ = rx1.recv() => {},
                                        _ = rx2.recv() => {},
                                        _ = rx3.recv() => {},
                                        _ = rx4.recv() => {},
                                        _ = tokio::time::sleep(wait_duration) => {},
                                    }
                                }
                                None => {
                                    tokio::select! {
                                        _ = rx0.recv() => {},
                                        _ = rx1.recv() => {},
                                        _ = rx2.recv() => {},
                                        _ = rx3.recv() => {},
                                        _ = tokio::time::sleep(wait_duration) => {},
                                    }
                                }
                            },
                            None => {
                                tokio::select! {
                                    _ = rx0.recv() => {},
                                    _ = rx1.recv() => {},
                                    _ = rx2.recv() => {},
                                    _ = tokio::time::sleep(wait_duration) => {},
                                }
                            }
                        },
                        None => {
                            tokio::select! {
                                _ = rx0.recv() => {},
                                _ = rx1.recv() => {},
                                _ = tokio::time::sleep(wait_duration) => {},
                            }
                        }
                    },
                    None => {
                        tokio::select! {
                            _ = rx0.recv() => {},
                            _ = tokio::time::sleep(wait_duration) => {},
                        }
                    }
                }
            } else {
                // No keys provided (shouldn't happen, but handle it)
                tokio::time::sleep(wait_duration).await;
            }

            // Loop continues and retries
        }
    }

    /// BLPOP key [key ...] timeout (synchronous version)
    /// Block and pop from the left (head) of lists - for embedded mode without tokio
    /// Uses adaptive polling to check for data, enabling cross-process coordination.
    /// Configure polling intervals with `set_poll_config()`.
    pub fn blpop_sync(&self, keys: &[&str], timeout: f64) -> Result<Option<(String, Vec<u8>)>> {
        use std::time::Instant;

        // Get polling config
        let config = self.poll_config();

        // None = block forever (Redis behavior for timeout=0)
        let deadline = if timeout == 0.0 {
            None
        } else {
            Some(Instant::now() + Duration::from_secs_f64(timeout))
        };

        // Adaptive polling: start fast, slow down over time
        let mut poll_interval = config.initial_interval;

        loop {
            // Try immediate pop on all keys (in order)
            for key in keys {
                match self.lpop(key, Some(1)) {
                    Ok(values) if !values.is_empty() => {
                        return Ok(Some(((*key).to_string(), values[0].clone())));
                    }
                    Ok(_) => {} // empty, keep polling
                    Err(ref e) if Self::is_sqlite_locked(e) => break, // retry after sleep
                    Err(e) => return Err(e), // propagate real errors (e.g. WRONGTYPE)
                }
            }

            // Check timeout (only if we have a deadline)
            if let Some(dl) = deadline {
                if Instant::now() >= dl {
                    return Ok(None);
                }
            }

            // Sleep with adaptive polling - no notifications in sync mode
            // This works for cross-process because we re-poll the SQLite file
            std::thread::sleep(poll_interval);

            // Gradually increase poll interval to reduce CPU usage
            if poll_interval < config.max_interval {
                poll_interval = std::cmp::min(poll_interval + config.ramp_step, config.max_interval);
            }
        }
    }

    /// BRPOP key [key ...] timeout (synchronous version)
    /// Block and pop from the right (tail) of lists - for embedded mode without tokio
    /// Uses adaptive polling to check for data, enabling cross-process coordination.
    /// Configure polling intervals with `set_poll_config()`.
    pub fn brpop_sync(&self, keys: &[&str], timeout: f64) -> Result<Option<(String, Vec<u8>)>> {
        use std::time::Instant;

        // Get polling config
        let config = self.poll_config();

        // None = block forever (Redis behavior for timeout=0)
        let deadline = if timeout == 0.0 {
            None
        } else {
            Some(Instant::now() + Duration::from_secs_f64(timeout))
        };

        // Adaptive polling: start fast, slow down over time
        let mut poll_interval = config.initial_interval;

        loop {
            // Try immediate pop on all keys (in order)
            for key in keys {
                match self.rpop(key, Some(1)) {
                    Ok(values) if !values.is_empty() => {
                        return Ok(Some(((*key).to_string(), values[0].clone())));
                    }
                    Ok(_) => {} // empty, keep polling
                    Err(ref e) if Self::is_sqlite_locked(e) => break, // retry after sleep
                    Err(e) => return Err(e), // propagate real errors (e.g. WRONGTYPE)
                }
            }

            // Check timeout (only if we have a deadline)
            if let Some(dl) = deadline {
                if Instant::now() >= dl {
                    return Ok(None);
                }
            }

            // Sleep with adaptive polling - no notifications in sync mode
            // This works for cross-process because we re-poll the SQLite file
            std::thread::sleep(poll_interval);

            // Gradually increase poll interval to reduce CPU usage
            if poll_interval < config.max_interval {
                poll_interval = std::cmp::min(poll_interval + config.ramp_step, config.max_interval);
            }
        }
    }

    /// BZPOPMIN key [key ...] timeout
    /// Block and pop member with lowest score from sorted sets
    pub async fn bzpopmin(&self, keys: &[&str], timeout: f64) -> Result<Option<(String, Vec<u8>, f64)>> {
        let deadline = if timeout == 0.0 {
            None
        } else {
            Some(tokio::time::Instant::now() + Duration::from_secs_f64(timeout))
        };

        loop {
            for key in keys {
                let values = self.zpopmin(key, Some(1))?;
                if let Some((member, score)) = values.into_iter().next() {
                    return Ok(Some(((*key).to_string(), member, score)));
                }
            }

            if let Some(dl) = deadline {
                if tokio::time::Instant::now() >= dl {
                    return Ok(None);
                }
            }

            let mut receivers = Vec::new();
            for key in keys {
                receivers.push(self.subscribe_key(key).await);
            }

            let wait_duration = match deadline {
                Some(dl) => std::cmp::min(dl.checked_duration_since(tokio::time::Instant::now()).unwrap_or(Duration::ZERO), Duration::from_millis(100)),
                None => Duration::from_millis(100),
            };

            let mut rx_iter = receivers.iter_mut();
            if let Some(rx0) = rx_iter.next() {
                match rx_iter.next() {
                    Some(rx1) => match rx_iter.next() {
                        Some(rx2) => match rx_iter.next() {
                            Some(rx3) => match rx_iter.next() {
                                Some(rx4) => {
                                    tokio::select! { _ = rx0.recv() => {}, _ = rx1.recv() => {}, _ = rx2.recv() => {}, _ = rx3.recv() => {}, _ = rx4.recv() => {}, _ = tokio::time::sleep(wait_duration) => {} }
                                }
                                None => {
                                    tokio::select! { _ = rx0.recv() => {}, _ = rx1.recv() => {}, _ = rx2.recv() => {}, _ = rx3.recv() => {}, _ = tokio::time::sleep(wait_duration) => {} }
                                }
                            },
                            None => {
                                tokio::select! { _ = rx0.recv() => {}, _ = rx1.recv() => {}, _ = rx2.recv() => {}, _ = tokio::time::sleep(wait_duration) => {} }
                            }
                        },
                        None => {
                            tokio::select! { _ = rx0.recv() => {}, _ = rx1.recv() => {}, _ = tokio::time::sleep(wait_duration) => {} }
                        }
                    },
                    None => {
                        tokio::select! { _ = rx0.recv() => {}, _ = tokio::time::sleep(wait_duration) => {} }
                    }
                }
            } else {
                tokio::time::sleep(wait_duration).await;
            }
        }
    }

    /// BZPOPMAX key [key ...] timeout
    /// Block and pop member with highest score from sorted sets
    pub async fn bzpopmax(&self, keys: &[&str], timeout: f64) -> Result<Option<(String, Vec<u8>, f64)>> {
        let deadline = if timeout == 0.0 {
            None
        } else {
            Some(tokio::time::Instant::now() + Duration::from_secs_f64(timeout))
        };

        loop {
            for key in keys {
                let values = self.zpopmax(key, Some(1))?;
                if let Some((member, score)) = values.into_iter().next() {
                    return Ok(Some(((*key).to_string(), member, score)));
                }
            }

            if let Some(dl) = deadline {
                if tokio::time::Instant::now() >= dl {
                    return Ok(None);
                }
            }

            let mut receivers = Vec::new();
            for key in keys {
                receivers.push(self.subscribe_key(key).await);
            }

            let wait_duration = match deadline {
                Some(dl) => std::cmp::min(dl.checked_duration_since(tokio::time::Instant::now()).unwrap_or(Duration::ZERO), Duration::from_millis(100)),
                None => Duration::from_millis(100),
            };

            let mut rx_iter = receivers.iter_mut();
            if let Some(rx0) = rx_iter.next() {
                match rx_iter.next() {
                    Some(rx1) => match rx_iter.next() {
                        Some(rx2) => match rx_iter.next() {
                            Some(rx3) => match rx_iter.next() {
                                Some(rx4) => {
                                    tokio::select! { _ = rx0.recv() => {}, _ = rx1.recv() => {}, _ = rx2.recv() => {}, _ = rx3.recv() => {}, _ = rx4.recv() => {}, _ = tokio::time::sleep(wait_duration) => {} }
                                }
                                None => {
                                    tokio::select! { _ = rx0.recv() => {}, _ = rx1.recv() => {}, _ = rx2.recv() => {}, _ = rx3.recv() => {}, _ = tokio::time::sleep(wait_duration) => {} }
                                }
                            },
                            None => {
                                tokio::select! { _ = rx0.recv() => {}, _ = rx1.recv() => {}, _ = rx2.recv() => {}, _ = tokio::time::sleep(wait_duration) => {} }
                            }
                        },
                        None => {
                            tokio::select! { _ = rx0.recv() => {}, _ = rx1.recv() => {}, _ = tokio::time::sleep(wait_duration) => {} }
                        }
                    },
                    None => {
                        tokio::select! { _ = rx0.recv() => {}, _ = tokio::time::sleep(wait_duration) => {} }
                    }
                }
            } else {
                tokio::time::sleep(wait_duration).await;
            }
        }
    }

    /// BLMOVE source destination LEFT|RIGHT LEFT|RIGHT timeout
    /// Block and move element between lists
    pub async fn blmove(
        &self,
        source: &str,
        destination: &str,
        wherefrom: ListDirection,
        whereto: ListDirection,
        timeout: f64,
    ) -> Result<Option<Vec<u8>>> {
        let deadline = if timeout == 0.0 {
            None
        } else {
            Some(tokio::time::Instant::now() + Duration::from_secs_f64(timeout))
        };

        loop {
            let result = self.lmove(source, destination, wherefrom, whereto)?;
            if result.is_some() {
                return Ok(result);
            }

            if let Some(dl) = deadline {
                if tokio::time::Instant::now() >= dl {
                    return Ok(None);
                }
            }

            let mut rx = self.subscribe_key(source).await;

            let wait_duration = match deadline {
                Some(dl) => std::cmp::min(dl.checked_duration_since(tokio::time::Instant::now()).unwrap_or(Duration::ZERO), Duration::from_millis(100)),
                None => Duration::from_millis(100),
            };

            tokio::select! {
                _ = rx.recv() => {},
                _ = tokio::time::sleep(wait_duration) => {},
            }
        }
    }

    /// BZPOPMIN key [key ...] timeout (synchronous version)
    pub fn bzpopmin_sync(&self, keys: &[&str], timeout: f64) -> Result<Option<(String, Vec<u8>, f64)>> {
        use std::time::Instant;
        let config = self.poll_config();
        let deadline = if timeout == 0.0 { None } else { Some(Instant::now() + Duration::from_secs_f64(timeout)) };
        let mut poll_interval = config.initial_interval;

        loop {
            for key in keys {
                let values = self.zpopmin(key, Some(1))?;
                if let Some((member, score)) = values.into_iter().next() {
                    return Ok(Some(((*key).to_string(), member, score)));
                }
            }

            if let Some(dl) = deadline {
                if Instant::now() >= dl { return Ok(None); }
            }

            std::thread::sleep(poll_interval);
            if poll_interval < config.max_interval {
                poll_interval = std::cmp::min(poll_interval + config.ramp_step, config.max_interval);
            }
        }
    }

    /// BZPOPMAX key [key ...] timeout (synchronous version)
    pub fn bzpopmax_sync(&self, keys: &[&str], timeout: f64) -> Result<Option<(String, Vec<u8>, f64)>> {
        use std::time::Instant;
        let config = self.poll_config();
        let deadline = if timeout == 0.0 { None } else { Some(Instant::now() + Duration::from_secs_f64(timeout)) };
        let mut poll_interval = config.initial_interval;

        loop {
            for key in keys {
                let values = self.zpopmax(key, Some(1))?;
                if let Some((member, score)) = values.into_iter().next() {
                    return Ok(Some(((*key).to_string(), member, score)));
                }
            }

            if let Some(dl) = deadline {
                if Instant::now() >= dl { return Ok(None); }
            }

            std::thread::sleep(poll_interval);
            if poll_interval < config.max_interval {
                poll_interval = std::cmp::min(poll_interval + config.ramp_step, config.max_interval);
            }
        }
    }

    /// BLMOVE source destination LEFT|RIGHT LEFT|RIGHT timeout (synchronous version)
    pub fn blmove_sync(
        &self,
        source: &str,
        destination: &str,
        wherefrom: ListDirection,
        whereto: ListDirection,
        timeout: f64,
    ) -> Result<Option<Vec<u8>>> {
        use std::time::Instant;
        let config = self.poll_config();
        let deadline = if timeout == 0.0 { None } else { Some(Instant::now() + Duration::from_secs_f64(timeout)) };
        let mut poll_interval = config.initial_interval;

        loop {
            let result = self.lmove(source, destination, wherefrom, whereto)?;
            if result.is_some() {
                return Ok(result);
            }

            if let Some(dl) = deadline {
                if Instant::now() >= dl { return Ok(None); }
            }

            std::thread::sleep(poll_interval);
            if poll_interval < config.max_interval {
                poll_interval = std::cmp::min(poll_interval + config.ramp_step, config.max_interval);
            }
        }
    }

    /// XREAD BLOCK timeout [COUNT count] STREAMS key [key ...] id [id ...]
    /// Block and read from streams
    pub async fn xread_block(
        &self,
        keys: &[&str],
        ids: &[StreamId],
        count: Option<i64>,
        timeout_ms: i64,
    ) -> Result<Vec<(String, Vec<StreamEntry>)>> {
        let deadline = if timeout_ms == 0 {
            // 0 means block indefinitely (very far in future)
            tokio::time::Instant::now() + Duration::from_secs(u64::MAX / 2)
        } else {
            tokio::time::Instant::now() + Duration::from_millis(timeout_ms as u64)
        };

        loop {
            // Try immediate read - propagate real errors immediately
            match self.xread(keys, ids, count) {
                Ok(results) if !results.is_empty() => return Ok(results),
                Ok(_) => {} // empty, keep waiting
                Err(e) => return Err(e),
            }

            // Check timeout
            if tokio::time::Instant::now() >= deadline {
                return Ok(vec![]);
            }

            // Subscribe and wait for any key notification (or timeout)
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let wait_duration = std::cmp::min(remaining, Duration::from_millis(100));
            Self::wait_for_key_notifications(self, keys, wait_duration).await;
        }
    }

    /// XREADGROUP BLOCK timeout GROUP group consumer STREAMS key [key ...] id [id ...]
    /// Block and read from streams with consumer groups
    pub async fn xreadgroup_block(
        &self,
        group: &str,
        consumer: &str,
        keys: &[&str],
        ids: &[&str],
        count: Option<i64>,
        noack: bool,
        timeout_ms: i64,
    ) -> Result<Vec<(String, Vec<StreamEntry>)>> {
        let deadline = if timeout_ms == 0 {
            // 0 means block indefinitely (very far in future)
            tokio::time::Instant::now() + Duration::from_secs(u64::MAX / 2)
        } else {
            tokio::time::Instant::now() + Duration::from_millis(timeout_ms as u64)
        };

        loop {
            // Try immediate read - propagate real errors immediately
            match self.xreadgroup(group, consumer, keys, ids, count, noack) {
                Ok(results) if !results.is_empty() => return Ok(results),
                Ok(_) => {} // empty, keep waiting
                Err(e) => return Err(e),
            }

            // Check timeout
            if tokio::time::Instant::now() >= deadline {
                return Ok(vec![]);
            }

            // Subscribe and wait for any key notification (or timeout)
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let wait_duration = std::cmp::min(remaining, Duration::from_millis(100));
            Self::wait_for_key_notifications(self, keys, wait_duration).await;
        }
    }

    /// Subscribe to key notifications and wait for any to fire, or timeout.
    /// Supports an arbitrary number of keys.
    async fn wait_for_key_notifications(&self, keys: &[&str], wait_duration: Duration) {
        if keys.is_empty() {
            tokio::time::sleep(wait_duration).await;
            return;
        }

        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let tx = std::sync::Arc::new(std::sync::Mutex::new(Some(tx)));

        for key in keys {
            let mut receiver = self.subscribe_key(key).await;
            let tx = tx.clone();
            tokio::spawn(async move {
                let _ = receiver.recv().await;
                if let Ok(mut guard) = tx.lock() {
                    if let Some(sender) = guard.take() {
                        let _ = sender.send(());
                    }
                }
            });
        }

        tokio::select! {
            _ = rx => {},
            _ = tokio::time::sleep(wait_duration) => {},
        }
    }

    /// XREAD BLOCK timeout STREAMS key [key ...] id [id ...] (synchronous version)
    /// Block and read from streams - for embedded mode without tokio
    /// Uses adaptive polling to check for data, enabling cross-process coordination.
    /// Configure polling intervals with `set_poll_config()`.
    pub fn xread_block_sync(
        &self,
        keys: &[&str],
        ids: &[StreamId],
        count: Option<i64>,
        timeout_ms: i64,
    ) -> Result<Vec<(String, Vec<StreamEntry>)>> {
        use std::time::Instant;

        // Get polling config
        let config = self.poll_config();

        // None = block forever (Redis behavior for timeout=0)
        let deadline = if timeout_ms == 0 {
            None
        } else {
            Some(Instant::now() + Duration::from_millis(timeout_ms as u64))
        };

        // Adaptive polling: start fast, slow down over time
        let mut poll_interval = config.initial_interval;

        loop {
            // Try immediate read (SQLITE_LOCKED from shared-cache is transient, retry)
            match self.xread(keys, ids, count) {
                Ok(results) if !results.is_empty() => return Ok(results),
                Ok(_) => {}
                Err(ref e) if Self::is_sqlite_locked(e) => {}
                Err(e) => return Err(e),
            }

            // Check timeout (only if we have a deadline)
            if let Some(dl) = deadline {
                if Instant::now() >= dl {
                    return Ok(vec![]);
                }
            }

            // Sleep with adaptive polling
            std::thread::sleep(poll_interval);

            // Gradually increase poll interval to reduce CPU usage
            if poll_interval < config.max_interval {
                poll_interval = std::cmp::min(poll_interval + config.ramp_step, config.max_interval);
            }
        }
    }

    /// XREADGROUP BLOCK timeout GROUP group consumer STREAMS key [key ...] id [id ...] (synchronous version)
    /// Block and read from streams with consumer groups - for embedded mode without tokio
    /// Uses adaptive polling to check for data, enabling cross-process coordination.
    /// Configure polling intervals with `set_poll_config()`.
    pub fn xreadgroup_block_sync(
        &self,
        group: &str,
        consumer: &str,
        keys: &[&str],
        ids: &[&str],
        count: Option<i64>,
        noack: bool,
        timeout_ms: i64,
    ) -> Result<Vec<(String, Vec<StreamEntry>)>> {
        use std::time::Instant;

        // Get polling config
        let config = self.poll_config();

        // None = block forever (Redis behavior for timeout=0)
        let deadline = if timeout_ms == 0 {
            None
        } else {
            Some(Instant::now() + Duration::from_millis(timeout_ms as u64))
        };

        // Adaptive polling: start fast, slow down over time
        let mut poll_interval = config.initial_interval;

        loop {
            // Try immediate read (SQLITE_LOCKED from shared-cache is transient, retry)
            match self.xreadgroup(group, consumer, keys, ids, count, noack) {
                Ok(results) if !results.is_empty() => return Ok(results),
                Ok(_) => {}
                Err(ref e) if Self::is_sqlite_locked(e) => {}
                Err(e) => return Err(e),
            }

            // Check timeout (only if we have a deadline)
            if let Some(dl) = deadline {
                if Instant::now() >= dl {
                    return Ok(vec![]);
                }
            }

            // Sleep with adaptive polling
            std::thread::sleep(poll_interval);

            // Gradually increase poll interval to reduce CPU usage
            if poll_interval < config.max_interval {
                poll_interval = std::cmp::min(poll_interval + config.ramp_step, config.max_interval);
            }
        }
    }

    /// Save a Lua library and its functions to the database.
    #[cfg(feature = "lua")]
    pub fn save_lua_library(
        &self,
        name: &str,
        engine: &str,
        code: &str,
        functions: &[(&str, Option<&str>, &str)], // (name, description, flags_json)
    ) -> Result<()> {
        let conn = self.core.conn.lock();
        // Delete old library if exists (CASCADE deletes functions too)
        conn.execute("DELETE FROM lua_libraries WHERE name = ?1", [name])?;
        conn.execute(
            "INSERT INTO lua_libraries (name, engine, code) VALUES (?1, ?2, ?3)",
            rusqlite::params![name, engine, code],
        )?;
        let mut stmt = conn.prepare(
            "INSERT INTO lua_functions (name, library_name, description, flags) VALUES (?1, ?2, ?3, ?4)",
        )?;
        for (func_name, desc, flags) in functions {
            stmt.execute(rusqlite::params![func_name, name, desc, flags])?;
        }
        Ok(())
    }

    /// Delete a Lua library and its functions from the database.
    #[cfg(feature = "lua")]
    pub fn delete_lua_library(&self, name: &str) -> Result<bool> {
        let conn = self.core.conn.lock();
        let count = conn.execute("DELETE FROM lua_libraries WHERE name = ?1", [name])?;
        Ok(count > 0)
    }

    /// Flush all Lua libraries and functions from the database.
    #[cfg(feature = "lua")]
    pub fn flush_lua_libraries(&self) -> Result<()> {
        let conn = self.core.conn.lock();
        conn.execute("DELETE FROM lua_functions", [])?;
        conn.execute("DELETE FROM lua_libraries", [])?;
        Ok(())
    }

    /// List all Lua libraries with their functions.
    /// Returns Vec of (name, engine, code, Vec<(func_name, description, flags_json)>)
    #[cfg(feature = "lua")]
    pub fn list_lua_libraries(&self) -> Result<Vec<(String, String, String, Vec<(String, Option<String>, String)>)>> {
        let conn = self.core.conn.lock();
        let mut libs = Vec::new();
        {
            let mut stmt = conn.prepare(
                "SELECT name, engine, code FROM lua_libraries ORDER BY created_at"
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?;
            for row in rows {
                let (name, engine, code) = row?;
                libs.push((name, engine, code, Vec::new()));
            }
        }

        // Load functions for each library
        {
            let mut stmt = conn.prepare(
                "SELECT name, library_name, description, flags FROM lua_functions ORDER BY name"
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, String>(3).unwrap_or_default(),
                ))
            })?;
            for row in rows {
                let (func_name, lib_name, desc, flags) = row?;
                if let Some(lib) = libs.iter_mut().find(|(n, _, _, _)| *n == lib_name) {
                    lib.3.push((func_name, desc, flags));
                }
            }
        }

        Ok(libs)
    }
}
