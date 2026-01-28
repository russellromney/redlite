use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use serde_json::Value as JsonValue;
use serde_json_path::JsonPath;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;

use crate::error::{KvError, Result};
use crate::types::{
    ConsumerGroupInfo, ConsumerInfo, FtsLevel, FtsResult, FtsStats, GetExOption, HistoryEntry,
    HistoryStats, KeyInfo, KeyType, ListDirection, PendingEntry, PendingSummary, PollConfig,
    RetentionType, SetOptions, StreamEntry, StreamId, StreamInfo, ZMember,
};
#[cfg(feature = "vectors")]
use crate::types::{VectorInput, VectorQuantization, VectorSetInfo, VectorSimResult};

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

struct DbCore {
    /// Write connection (serialized)
    conn: Mutex<Connection>,
    /// Read-only connection pool for concurrent reads (WAL mode)
    read_pool: Vec<Mutex<Connection>>,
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
    /// Optional notifier for server mode (None for embedded mode)
    /// Maps key name to broadcast sender for notifications
    /// Uses RwLock to allow updating after creation (for server mode attachment)
    notifier: RwLock<Option<Arc<RwLock<HashMap<String, broadcast::Sender<()>>>>>>,
    /// Polling configuration for sync blocking operations (blpop_sync, xreadgroup_block_sync, etc.)
    poll_config: RwLock<PollConfig>,
    /// Optional hooks for lifecycle events (pre/post set/get/del)
    hooks: RwLock<Option<Arc<dyn DbHooks>>>,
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
                    if pattern_bytes[pattern_idx] == text_bytes[text_idx] {
                        matched = true;
                    }
                    pattern_idx += 1;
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
    fn create_read_pool(path: &str, mmap_bytes: i64, pool_size: usize) -> Vec<Mutex<Connection>> {
        let mut pool = Vec::with_capacity(pool_size);
        // Read-only + shared cache flags - readers share the writer's page cache
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_SHARED_CACHE;
        for _ in 0..pool_size {
            if let Ok(conn) = Connection::open_with_flags(path, flags) {
                // Configure read connection - cache_size shared with writer via SHARED_CACHE
                // mmap needs to match writer for consistent memory-mapped access
                let _ = conn.execute_batch(&format!(
                    "PRAGMA journal_mode = WAL;
                     PRAGMA synchronous = NORMAL;
                     PRAGMA foreign_keys = ON;
                     PRAGMA busy_timeout = 5000;
                     PRAGMA mmap_size = {};
                     PRAGMA temp_store = MEMORY;",
                    mmap_bytes
                ));
                pool.push(Mutex::new(conn));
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
    fn now_ms() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
    }

    /// Open or create a database at the given path
    pub fn open(path: &str) -> Result<Self> {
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

        // Enable WAL mode and optimize pragmas for performance
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;
             PRAGMA cache_size = -64000;
             PRAGMA mmap_size = 268435456;
             PRAGMA temp_store = MEMORY;",
        )?;

        // Create read-only connection pool for file-based databases
        // Note: :memory: databases can't share connections, so skip pooling
        // Read pool uses shared cache (shares page cache with writer) + same mmap
        let mmap_bytes: i64 = 268435456; // 256MB, matches the PRAGMA above
        let read_pool = if is_memory_db {
            Vec::new()
        } else {
            Self::create_read_pool(path, mmap_bytes, DEFAULT_READ_POOL_SIZE)
        };

        // sqlite-vec is registered globally via auto_extension in lib.rs init

        let core = Arc::new(DbCore {
            conn: Mutex::new(conn),
            read_pool,
            read_pool_index: AtomicUsize::new(0),
            db_path: path.to_string(),
            autovacuum_enabled: AtomicBool::new(true),
            last_cleanup: AtomicI64::new(0),
            autovacuum_interval_ms: AtomicI64::new(DEFAULT_AUTOVACUUM_INTERVAL_MS),
            notifier: RwLock::new(None),
            poll_config: RwLock::new(PollConfig::default()),
            hooks: RwLock::new(None),
        });

        let db = Self {
            core,
            selected_db: 0,
        };

        db.migrate()?;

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
    /// - `mmap_mb`: Memory-mapped I/O size in MB. Recommended: 50% of DB size.
    /// - `pool_size`: Number of read-only connections for concurrent reads (WAL mode).
    ///
    /// Multi-tenant strategy: 50% mmap (virtual), 20% page cache (committed).
    /// For single-tenant: use 100%+ of DB size for maximum read performance.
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
    /// - **mmap**: 50% of database file size (virtual memory, cheap)
    /// - **page cache**: 20% of database file size (committed memory)
    /// - **read pool**: Uses provided pool_size for concurrent readers
    ///
    /// This is the recommended way to open databases for multi-tenant workloads
    /// where you want reasonable performance without over-committing memory.
    ///
    /// # Example
    /// ```
    /// use redlite::Db;
    ///
    /// // Auto-tune based on file size with 8 reader connections
    /// let db = Db::open_file_auto("mydata.db", 8).unwrap();
    /// ```
    pub fn open_file_auto(path: &str, pool_size: usize) -> Result<Self> {
        // Get file size for auto-tuning
        let file_size_bytes = std::fs::metadata(path)
            .map(|m| m.len())
            .unwrap_or(0);
        let file_size_mb = (file_size_bytes as f64 / 1_048_576.0).ceil() as i64;

        // Auto-tune: 50% mmap, 20% page cache
        let mmap_mb = (file_size_mb / 2).max(1);
        let cache_mb = (file_size_mb / 5).max(1);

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
            conn: Mutex::new(conn),
            read_pool,
            read_pool_index: AtomicUsize::new(0),
            db_path: path.to_string(),
            autovacuum_enabled: AtomicBool::new(true),
            last_cleanup: AtomicI64::new(0),
            autovacuum_interval_ms: AtomicI64::new(DEFAULT_AUTOVACUUM_INTERVAL_MS),
            notifier: RwLock::new(None),
            poll_config: RwLock::new(PollConfig::default()),
            hooks: RwLock::new(None),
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

        let conn = Connection::open_with_flags_and_vfs(
            db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_CREATE,
            "compressed",
        )?;

        // Enable WAL mode and optimize pragmas for performance
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;
             PRAGMA cache_size = -64000;
             PRAGMA mmap_size = 268435456;
             PRAGMA temp_store = MEMORY;",
        )?;

        let core = Arc::new(DbCore {
            conn: Mutex::new(conn),
            read_pool: Vec::new(), // Compressed VFS doesn't support shared cache
            read_pool_index: AtomicUsize::new(0),
            db_path: path.to_string(),
            autovacuum_enabled: AtomicBool::new(true),
            last_cleanup: AtomicI64::new(0),
            autovacuum_interval_ms: AtomicI64::new(DEFAULT_AUTOVACUUM_INTERVAL_MS),
            notifier: RwLock::new(None),
            poll_config: RwLock::new(PollConfig::default()),
            hooks: RwLock::new(None),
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

        // Enable WAL mode and optimize pragmas for performance
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;
             PRAGMA cache_size = -64000;
             PRAGMA mmap_size = 268435456;
             PRAGMA temp_store = MEMORY;",
        )?;

        let is_memory_db = path == ":memory:";

        // Create read pool for file-based databases
        let mmap_bytes: i64 = 268435456; // 256MB, matches the PRAGMA above
        let read_pool = if is_memory_db {
            Vec::new()
        } else {
            Self::create_read_pool(path, mmap_bytes, DEFAULT_READ_POOL_SIZE)
        };

        let core = Arc::new(DbCore {
            conn: Mutex::new(conn),
            read_pool,
            read_pool_index: AtomicUsize::new(0),
            db_path: path.to_string(),
            autovacuum_enabled: AtomicBool::new(true),
            last_cleanup: AtomicI64::new(0),
            autovacuum_interval_ms: AtomicI64::new(DEFAULT_AUTOVACUUM_INTERVAL_MS),
            notifier: RwLock::new(None),
            poll_config: RwLock::new(PollConfig::default()),
            hooks: RwLock::new(None),
        });

        let db = Self {
            core,
            selected_db: 0,
        };

        db.migrate()?;
        Ok(db)
    }

    /// Set the cache size in MB at runtime.
    ///
    /// Larger cache = more reads served from RAM = faster.
    ///
    /// # Example
    /// ```
    /// use redlite::Db;
    ///
    /// let db = Db::open("mydata.db").unwrap();
    /// db.set_cache_mb(1024); // Use 1GB cache
    /// ```
    pub fn set_cache_mb(&self, cache_mb: i64) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let cache_kb = cache_mb * 1000;
        conn.execute_batch(&format!("PRAGMA cache_size = -{};", cache_kb))?;
        let mmap_bytes = cache_mb * 4 * 1024 * 1024;
        conn.execute_batch(&format!("PRAGMA mmap_size = {};", mmap_bytes))?;
        Ok(())
    }

    /// Get current cache size in MB.
    pub fn cache_mb(&self) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute_batch(include_str!("../schema.sql"))?;
        conn.execute_batch(include_str!("../schema_history.sql"))?;
        conn.execute_batch(include_str!("../schema_fts.sql"))?;
        conn.execute_batch(include_str!("../schema_ft.sql"))?; // RediSearch-compatible indexes
        #[cfg(feature = "vectors")]
        conn.execute_batch(include_str!("../schema_vectors.sql"))?;
        #[cfg(feature = "geo")]
        conn.execute_batch(include_str!("../schema_geo.sql"))?;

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
            .store(enabled, Ordering::Relaxed);
    }

    /// Check if autovacuum is enabled
    pub fn autovacuum_enabled(&self) -> bool {
        self.core.autovacuum_enabled.load(Ordering::Relaxed)
    }

    /// Set autovacuum interval in milliseconds (default: 60000 = 60s)
    pub fn set_autovacuum_interval(&self, interval_ms: i64) {
        self.core
            .autovacuum_interval_ms
            .store(interval_ms.max(1000), Ordering::Relaxed); // Min 1 second
    }

    /// Get current autovacuum interval in milliseconds
    pub fn autovacuum_interval(&self) -> i64 {
        self.core.autovacuum_interval_ms.load(Ordering::Relaxed)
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
        if !self.core.autovacuum_enabled.load(Ordering::Relaxed) {
            return;
        }

        let now = Self::now_ms();
        let last = self.core.last_cleanup.load(Ordering::Relaxed);
        let interval = self.core.autovacuum_interval_ms.load(Ordering::Relaxed);

        if now - last < interval {
            return;
        }

        // Try to claim cleanup duty (only one connection wins)
        if self
            .core
            .last_cleanup
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            // We won - delete all expired keys (across all dbs, no SQLite VACUUM)
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            let _ = conn.execute(
                "DELETE FROM keys WHERE expire_at IS NOT NULL AND expire_at <= ?1",
                params![now],
            );
        }
    }


    /// Get key_id for a given key name
    pub fn get_key_id(&self, key: &str) -> Result<Option<i64>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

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
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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
            conn_guard = self.core.read_pool[idx].lock().unwrap_or_else(|e| e.into_inner());
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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

    /// SET with options, returns whether the key was set
    pub fn set_opts(&self, key: &str, value: &[u8], opts: SetOptions) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        let expire_at: Option<i64> = opts.ttl.map(|d| now + d.as_millis() as i64);

        // Check NX/XX conditions
        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM keys WHERE db = ?1 AND key = ?2
                 AND (expire_at IS NULL OR expire_at > ?3)",
                params![db, key, now],
                |_| Ok(true),
            )
            .unwrap_or(false);

        if opts.nx && exists {
            return Ok(false);
        }
        if opts.xx && !exists {
            return Ok(false);
        }

        // Upsert key (increment version on every write for WATCH/UNWATCH support)
        conn.execute(
            "INSERT INTO keys (db, key, type, expire_at, updated_at, version)
             VALUES (?1, ?2, ?3, ?4, ?5, 1)
             ON CONFLICT(db, key) DO UPDATE SET
                 type = excluded.type,
                 expire_at = excluded.expire_at,
                 updated_at = excluded.updated_at,
                 version = version + 1",
            params![db, key, KeyType::String as i32, expire_at, now],
        )?;

        // Get key_id
        let key_id: i64 = conn.query_row(
            "SELECT id FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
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

        Ok(true)
    }

    /// DEL key [key ...]
    pub fn del(&self, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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

        // Release statement and connection before recording history
        drop(delete_stmt);
        drop(conn);

        // Record history and deindex for each deleted key
        for key in keys {
            let _ = self.record_history(db, key, "DEL", None);
            let _ = self.fts_deindex(key);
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
        }

        Ok(count as i64)
    }

    /// TYPE key - returns key type or None if not found
    pub fn key_type(&self, key: &str) -> Result<Option<KeyType>> {
        // Use read pool for concurrent reads (WAL mode)
        let conn_guard;
        let write_guard;
        let conn: &Connection = if let Some(idx) = self.get_read_conn_index() {
            conn_guard = self.core.read_pool[idx].lock().unwrap_or_else(|e| e.into_inner());
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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
            conn_guard = self.core.read_pool[idx].lock().unwrap_or_else(|e| e.into_inner());
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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
            conn_guard = self.core.read_pool[idx].lock().unwrap_or_else(|e| e.into_inner());
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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
            conn_guard = self.core.read_pool[idx].lock().unwrap_or_else(|e| e.into_inner());
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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

    /// Get the version number of a key for WATCH/UNWATCH optimistic locking.
    /// Returns 0 if the key doesn't exist (watching a non-existent key).
    pub fn get_version(&self, key: &str) -> Result<u64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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

        Ok(version)
    }

    /// EXPIRE key seconds - set TTL on key
    pub fn expire(&self, key: &str, seconds: i64) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();
        let expire_at = now + (seconds * 1000);

        let count = conn.execute(
            "UPDATE keys
             SET expire_at = ?1, updated_at = ?2
             WHERE db = ?3 AND key = ?4
             AND (expire_at IS NULL OR expire_at > ?2)",
            params![expire_at, now, db, key],
        )?;

        Ok(count > 0)
    }

    /// KEYS pattern - return all keys matching glob pattern
    pub fn keys(&self, pattern: &str) -> Result<Vec<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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

    /// SCAN cursor [MATCH pattern] [COUNT count] - cursor-based iteration using keyset pagination
    /// Cursor is a base64-encoded string of the last-seen key, or "0" to start from beginning.
    pub fn scan(
        &self,
        cursor: &str,
        pattern: Option<&str>,
        count: usize,
    ) -> Result<(String, Vec<String>)> {
        use base64::{engine::general_purpose::STANDARD, Engine};

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        // Decode cursor: "0" means start from beginning, otherwise base64(last_key)
        let last_key = if cursor == "0" || cursor.is_empty() {
            String::new()
        } else {
            match STANDARD.decode(cursor) {
                Ok(bytes) => String::from_utf8(bytes).unwrap_or_default(),
                Err(_) => String::new(),
            }
        };

        let sql = match pattern {
            Some(_) => {
                "SELECT key FROM keys
                 WHERE db = ?1
                 AND (expire_at IS NULL OR expire_at > ?2)
                 AND key > ?3
                 AND key GLOB ?4
                 ORDER BY key
                 LIMIT ?5"
            }
            None => {
                "SELECT key FROM keys
                 WHERE db = ?1
                 AND (expire_at IS NULL OR expire_at > ?2)
                 AND key > ?3
                 ORDER BY key
                 LIMIT ?4"
            }
        };

        let mut stmt = conn.prepare(sql)?;

        let rows: Vec<String> = match pattern {
            Some(p) => {
                let iter = stmt
                    .query_map(params![db, now, last_key, p, count as i64], |row| {
                        row.get(0)
                    })?;
                iter.filter_map(|r| r.ok()).collect()
            }
            None => {
                let iter = stmt
                    .query_map(params![db, now, last_key, count as i64], |row| {
                        row.get(0)
                    })?;
                iter.filter_map(|r| r.ok()).collect()
            }
        };

        // Calculate next cursor: encode last key or "0" if done
        let next_cursor = if rows.len() < count {
            "0".to_string() // Done iterating
        } else if let Some(last) = rows.last() {
            STANDARD.encode(last.as_bytes())
        } else {
            "0".to_string()
        };

        Ok((next_cursor, rows))
    }

    /// HSCAN key cursor [MATCH pattern] [COUNT count] - cursor-based iteration over hash fields
    /// Cursor is a base64-encoded string of the last-seen field, or "0" to start from beginning.
    pub fn hscan(
        &self,
        key: &str,
        cursor: &str,
        pattern: Option<&str>,
        count: usize,
    ) -> Result<(String, Vec<(String, Vec<u8>)>)> {
        use base64::{engine::general_purpose::STANDARD, Engine};

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(("0".to_string(), Vec::new())),
        };

        // Decode cursor: "0" means start from beginning, otherwise base64(last_field)
        let last_field = if cursor == "0" || cursor.is_empty() {
            String::new()
        } else {
            match STANDARD.decode(cursor) {
                Ok(bytes) => String::from_utf8(bytes).unwrap_or_default(),
                Err(_) => String::new(),
            }
        };

        let sql = match pattern {
            Some(_) => {
                "SELECT field, value FROM hashes
                 WHERE key_id = ?1 AND field > ?2 AND field GLOB ?3
                 ORDER BY field
                 LIMIT ?4"
            }
            None => {
                "SELECT field, value FROM hashes
                 WHERE key_id = ?1 AND field > ?2
                 ORDER BY field
                 LIMIT ?3"
            }
        };

        let mut stmt = conn.prepare(sql)?;

        let rows: Vec<(String, Vec<u8>)> = match pattern {
            Some(p) => {
                let iter = stmt.query_map(
                    params![key_id, last_field, p, count as i64],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                iter.filter_map(|r| r.ok()).collect()
            }
            None => {
                let iter = stmt.query_map(
                    params![key_id, last_field, count as i64],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                iter.filter_map(|r| r.ok()).collect()
            }
        };

        // Calculate next cursor: encode last field or "0" if done
        let next_cursor = if rows.len() < count {
            "0".to_string()
        } else if let Some((last, _)) = rows.last() {
            STANDARD.encode(last.as_bytes())
        } else {
            "0".to_string()
        };

        Ok((next_cursor, rows))
    }

    /// SSCAN key cursor [MATCH pattern] [COUNT count] - cursor-based iteration over set members
    /// Cursor is a base64-encoded string of the last-seen member BLOB, or "0" to start from beginning.
    pub fn sscan(
        &self,
        key: &str,
        cursor: &str,
        pattern: Option<&str>,
        count: usize,
    ) -> Result<(String, Vec<Vec<u8>>)> {
        use base64::{engine::general_purpose::STANDARD, Engine};

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_set_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(("0".to_string(), Vec::new())),
        };

        // Decode cursor: "0" means start from beginning, otherwise base64(last_member)
        let last_member: Vec<u8> = if cursor == "0" || cursor.is_empty() {
            Vec::new()
        } else {
            STANDARD.decode(cursor).unwrap_or_default()
        };

        // For sets, pattern matching works on string representation of members
        let sql = match pattern {
            Some(_) => {
                "SELECT member FROM sets
                 WHERE key_id = ?1 AND member > ?2 AND CAST(member AS TEXT) GLOB ?3
                 ORDER BY member
                 LIMIT ?4"
            }
            None => {
                "SELECT member FROM sets
                 WHERE key_id = ?1 AND member > ?2
                 ORDER BY member
                 LIMIT ?3"
            }
        };

        let mut stmt = conn.prepare(sql)?;

        let rows: Vec<Vec<u8>> = match pattern {
            Some(p) => {
                let iter = stmt.query_map(
                    params![key_id, last_member, p, count as i64],
                    |row| row.get(0),
                )?;
                iter.filter_map(|r| r.ok()).collect()
            }
            None => {
                let iter = stmt.query_map(
                    params![key_id, last_member, count as i64],
                    |row| row.get(0),
                )?;
                iter.filter_map(|r| r.ok()).collect()
            }
        };

        // Calculate next cursor: encode last member or "0" if done
        let next_cursor = if rows.len() < count {
            "0".to_string()
        } else if let Some(last) = rows.last() {
            STANDARD.encode(last)
        } else {
            "0".to_string()
        };

        Ok((next_cursor, rows))
    }

    /// ZSCAN key cursor [MATCH pattern] [COUNT count] - cursor-based iteration over sorted set members
    /// Cursor is a base64-encoded JSON object with score and member, or "0" to start from beginning.
    /// Format: base64({"s":<score>,"m":"<base64_member>"})
    pub fn zscan(
        &self,
        key: &str,
        cursor: &str,
        pattern: Option<&str>,
        count: usize,
    ) -> Result<(String, Vec<(Vec<u8>, f64)>)> {
        use base64::{engine::general_purpose::STANDARD, Engine};

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(("0".to_string(), Vec::new())),
        };

        // Decode cursor: "0" means start from beginning, otherwise base64(json{s:score,m:base64(member)})
        let (last_score, last_member): (f64, Vec<u8>) = if cursor == "0" || cursor.is_empty() {
            (f64::NEG_INFINITY, Vec::new())
        } else {
            match STANDARD.decode(cursor) {
                Ok(bytes) => {
                    // Parse JSON: {"s":<score>,"m":"<base64_member>"}
                    if let Ok(json_str) = String::from_utf8(bytes) {
                        // Simple JSON parsing for {"s":1.5,"m":"base64..."}
                        let score = json_str
                            .find("\"s\":")
                            .and_then(|i| {
                                let start = i + 4;
                                let rest = &json_str[start..];
                                let end = rest.find(|c| c == ',' || c == '}').unwrap_or(rest.len());
                                rest[..end].trim().parse::<f64>().ok()
                            })
                            .unwrap_or(f64::NEG_INFINITY);
                        let member = json_str
                            .find("\"m\":\"")
                            .and_then(|i| {
                                let start = i + 5;
                                let rest = &json_str[start..];
                                rest.find('"').and_then(|end| {
                                    STANDARD.decode(&rest[..end]).ok()
                                })
                            })
                            .unwrap_or_default();
                        (score, member)
                    } else {
                        (f64::NEG_INFINITY, Vec::new())
                    }
                }
                Err(_) => (f64::NEG_INFINITY, Vec::new()),
            }
        };

        // Use compound comparison: (score > last_score) OR (score = last_score AND member > last_member)
        let sql = match pattern {
            Some(_) => {
                "SELECT member, score FROM zsets
                 WHERE key_id = ?1
                 AND (score > ?2 OR (score = ?2 AND member > ?3))
                 AND CAST(member AS TEXT) GLOB ?4
                 ORDER BY score, member
                 LIMIT ?5"
            }
            None => {
                "SELECT member, score FROM zsets
                 WHERE key_id = ?1
                 AND (score > ?2 OR (score = ?2 AND member > ?3))
                 ORDER BY score, member
                 LIMIT ?4"
            }
        };

        let mut stmt = conn.prepare(sql)?;

        let rows: Vec<(Vec<u8>, f64)> = match pattern {
            Some(p) => {
                let iter = stmt.query_map(
                    params![key_id, last_score, last_member, p, count as i64],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                iter.filter_map(|r| r.ok()).collect()
            }
            None => {
                let iter = stmt.query_map(
                    params![key_id, last_score, last_member, count as i64],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                iter.filter_map(|r| r.ok()).collect()
            }
        };

        // Calculate next cursor: encode (score, member) or "0" if done
        let next_cursor = if rows.len() < count {
            "0".to_string()
        } else if let Some((member, score)) = rows.last() {
            // Encode as JSON: {"s":<score>,"m":"<base64_member>"}
            let member_b64 = STANDARD.encode(member);
            let json = format!("{{\"s\":{},\"m\":\"{}\"}}", score, member_b64);
            STANDARD.encode(json.as_bytes())
        } else {
            "0".to_string()
        };

        Ok((next_cursor, rows))
    }

    // --- Bitmap Operations ---

    /// SETBIT key offset value - Set or clear bit at offset, returns previous value
    pub fn setbit(&self, key: &str, offset: u64, value: bool) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        let byte_index = (offset / 8) as usize;
        let bit_index = 7 - (offset % 8) as u8; // Redis counts from MSB

        // Get existing value or create empty
        let key_info: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        let (key_id, data) = match key_info {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Key expired - delete inline (atomic, no lock release)
                        conn.execute("DELETE FROM strings WHERE key_id = ?1", params![key_id])?;
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        // Create fresh key while still holding lock
                        let new_key_id = self.create_string_key(&conn, key, now)?;
                        return self.setbit_inner(&conn, new_key_id, byte_index, bit_index, value, vec![]);
                    }
                }
                // Check type
                if key_type != KeyType::String as i32 {
                    return Err(KvError::WrongType);
                }
                // Get current value
                let data: Vec<u8> = conn
                    .query_row(
                        "SELECT value FROM strings WHERE key_id = ?1",
                        params![key_id],
                        |row| row.get(0),
                    )
                    .unwrap_or_default();
                (key_id, data)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                // Create new key
                let key_id = self.create_string_key(&conn, key, now)?;
                (key_id, vec![])
            }
            Err(e) => return Err(e.into()),
        };

        self.setbit_inner(&conn, key_id, byte_index, bit_index, value, data)
    }

    fn create_string_key(&self, conn: &Connection, key: &str, now: i64) -> Result<i64> {
        let db = self.selected_db;
        conn.execute(
            "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1)",
            params![db, key, KeyType::String as i32, now],
        )?;
        let key_id: i64 = conn.query_row(
            "SELECT id FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| row.get(0),
        )?;
        conn.execute(
            "INSERT INTO strings (key_id, value) VALUES (?1, ?2)",
            params![key_id, &[] as &[u8]],
        )?;
        Ok(key_id)
    }

    fn setbit_inner(
        &self,
        conn: &Connection,
        key_id: i64,
        byte_index: usize,
        bit_index: u8,
        value: bool,
        mut data: Vec<u8>,
    ) -> Result<i64> {
        // Expand if needed
        if byte_index >= data.len() {
            data.resize(byte_index + 1, 0);
        }

        // Get old bit value
        let old_bit = (data[byte_index] >> bit_index) & 1;

        // Set new bit value
        if value {
            data[byte_index] |= 1 << bit_index;
        } else {
            data[byte_index] &= !(1 << bit_index);
        }

        // Save updated value
        conn.execute(
            "UPDATE strings SET value = ?1 WHERE key_id = ?2",
            params![data, key_id],
        )?;

        // Update timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(old_bit as i64)
    }

    /// GETBIT key offset - Get bit value at offset
    pub fn getbit(&self, key: &str, offset: u64) -> Result<i64> {
        // Use read pool for concurrent reads (WAL mode)
        let conn_guard;
        let write_guard;
        let conn: &Connection = if let Some(idx) = self.get_read_conn_index() {
            conn_guard = self.core.read_pool[idx].lock().unwrap_or_else(|e| e.into_inner());
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            &*write_guard
        };

        let db = self.selected_db;
        let now = Self::now_ms();

        let byte_index = (offset / 8) as usize;
        let bit_index = 7 - (offset % 8) as u8;

        let key_info: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match key_info {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        return Ok(0);
                    }
                }
                // Check type
                if key_type != KeyType::String as i32 {
                    return Err(KvError::WrongType);
                }
                // Get value
                let data: Vec<u8> = conn
                    .query_row(
                        "SELECT value FROM strings WHERE key_id = ?1",
                        params![key_id],
                        |row| row.get(0),
                    )
                    .unwrap_or_default();

                if byte_index >= data.len() {
                    return Ok(0);
                }

                Ok(((data[byte_index] >> bit_index) & 1) as i64)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(0),
            Err(e) => Err(e.into()),
        }
    }

    /// BITCOUNT key [start end] - Count set bits in string
    pub fn bitcount(&self, key: &str, start: Option<i64>, end: Option<i64>) -> Result<i64> {
        // Use read pool for concurrent reads (WAL mode)
        let conn_guard;
        let write_guard;
        let conn: &Connection = if let Some(idx) = self.get_read_conn_index() {
            conn_guard = self.core.read_pool[idx].lock().unwrap_or_else(|e| e.into_inner());
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            &*write_guard
        };

        let db = self.selected_db;
        let now = Self::now_ms();

        let key_info: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match key_info {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        return Ok(0);
                    }
                }
                // Check type
                if key_type != KeyType::String as i32 {
                    return Err(KvError::WrongType);
                }
                // Get value
                let data: Vec<u8> = conn
                    .query_row(
                        "SELECT value FROM strings WHERE key_id = ?1",
                        params![key_id],
                        |row| row.get(0),
                    )
                    .unwrap_or_default();

                if data.is_empty() {
                    return Ok(0);
                }

                let len = data.len() as i64;
                let (start_idx, end_idx) = match (start, end) {
                    (Some(s), Some(e)) => {
                        let s = if s < 0 { (len + s).max(0) } else { s.min(len) };
                        let e = if e < 0 { (len + e).max(-1) } else { e.min(len - 1) };
                        (s as usize, (e + 1) as usize)
                    }
                    _ => (0, data.len()),
                };

                if start_idx >= end_idx || start_idx >= data.len() {
                    return Ok(0);
                }

                let count: i64 = data[start_idx..end_idx.min(data.len())]
                    .iter()
                    .map(|b| b.count_ones() as i64)
                    .sum();

                Ok(count)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(0),
            Err(e) => Err(e.into()),
        }
    }

    /// BITOP operation destkey key [key ...] - Perform bitwise operation
    pub fn bitop(&self, op: &str, destkey: &str, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Err(KvError::InvalidArgument("BITOP requires at least one source key".into()));
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        // Get all source values
        let mut values: Vec<Vec<u8>> = Vec::with_capacity(keys.len());
        let mut max_len = 0usize;

        for key in keys {
            let key_info: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
                "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
                params![db, key],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            );

            let data = match key_info {
                Ok((key_id, key_type, expire_at)) => {
                    if let Some(exp) = expire_at {
                        if exp <= now {
                            vec![]
                        } else if key_type != KeyType::String as i32 {
                            return Err(KvError::WrongType);
                        } else {
                            conn.query_row(
                                "SELECT value FROM strings WHERE key_id = ?1",
                                params![key_id],
                                |row| row.get(0),
                            )
                            .unwrap_or_default()
                        }
                    } else if key_type != KeyType::String as i32 {
                        return Err(KvError::WrongType);
                    } else {
                        conn.query_row(
                            "SELECT value FROM strings WHERE key_id = ?1",
                            params![key_id],
                            |row| row.get(0),
                        )
                        .unwrap_or_default()
                    }
                }
                Err(rusqlite::Error::QueryReturnedNoRows) => vec![],
                Err(e) => return Err(e.into()),
            };
            max_len = max_len.max(data.len());
            values.push(data);
        }

        // NOT operation only takes one key
        let op_upper = op.to_uppercase();
        if op_upper == "NOT" && keys.len() != 1 {
            return Err(KvError::InvalidArgument(
                "BITOP NOT requires exactly one source key".into(),
            ));
        }

        // Perform operation
        let result: Vec<u8> = match op_upper.as_str() {
            "AND" => {
                let mut result = vec![0xFFu8; max_len];
                for val in &values {
                    for (i, byte) in result.iter_mut().enumerate() {
                        *byte &= val.get(i).copied().unwrap_or(0);
                    }
                }
                result
            }
            "OR" => {
                let mut result = vec![0u8; max_len];
                for val in &values {
                    for (i, byte) in result.iter_mut().enumerate() {
                        *byte |= val.get(i).copied().unwrap_or(0);
                    }
                }
                result
            }
            "XOR" => {
                let mut result = vec![0u8; max_len];
                for val in &values {
                    for (i, byte) in result.iter_mut().enumerate() {
                        *byte ^= val.get(i).copied().unwrap_or(0);
                    }
                }
                result
            }
            "NOT" => values[0].iter().map(|b| !b).collect(),
            _ => {
                return Err(KvError::InvalidArgument(format!(
                    "Unknown BITOP operation: {}",
                    op
                )))
            }
        };

        let result_len = result.len() as i64;

        // Store result
        drop(conn);
        self.set(destkey, &result, None)?;

        Ok(result_len)
    }

    // --- Session 3: String Operations ---

    /// INCR key - increment by 1, creates key with value 0 if not exists
    pub fn incr(&self, key: &str) -> Result<i64> {
        self.incrby(key, 1)
    }

    /// DECR key - decrement by 1
    pub fn decr(&self, key: &str) -> Result<i64> {
        self.incrby(key, -1)
    }

    /// INCRBY key increment - increment by integer amount
    pub fn incrby(&self, key: &str, increment: i64) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        // First check if the key exists and get its type
        let key_info: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        let (current_val, preserve_ttl): (i64, Option<i64>) = match key_info {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Expired - treat as new key
                        (0, None)
                    } else {
                        // Check type - must be string
                        if key_type != KeyType::String as i32 {
                            return Err(KvError::WrongType);
                        }
                        // Get the current value
                        let value: Vec<u8> = conn
                            .query_row(
                                "SELECT value FROM strings WHERE key_id = ?1",
                                params![key_id],
                                |row| row.get(0),
                            )
                            .unwrap_or_default();
                        let s = std::str::from_utf8(&value).map_err(|_| KvError::NotInteger)?;
                        let val = s.parse().map_err(|_| KvError::NotInteger)?;
                        (val, Some(exp))
                    }
                } else {
                    // Check type - must be string
                    if key_type != KeyType::String as i32 {
                        return Err(KvError::WrongType);
                    }
                    // Get the current value
                    let value: Vec<u8> = conn
                        .query_row(
                            "SELECT value FROM strings WHERE key_id = ?1",
                            params![key_id],
                            |row| row.get(0),
                        )
                        .unwrap_or_default();
                    let s = std::str::from_utf8(&value).map_err(|_| KvError::NotInteger)?;
                    let val = s.parse().map_err(|_| KvError::NotInteger)?;
                    (val, None)
                }
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => (0, None),
            Err(e) => return Err(e.into()),
        };

        let new_val = current_val + increment;
        let new_val_bytes = new_val.to_string().into_bytes();

        // Upsert key and get key_id in one statement (RETURNING eliminates extra SELECT)
        let key_id: i64 = conn.query_row(
            "INSERT INTO keys (db, key, type, expire_at, updated_at, version)
             VALUES (?1, ?2, ?3, ?4, ?5, 1)
             ON CONFLICT(db, key) DO UPDATE SET
                 type = excluded.type,
                 expire_at = excluded.expire_at,
                 updated_at = excluded.updated_at,
                 version = version + 1
             RETURNING id",
            params![db, key, KeyType::String as i32, preserve_ttl, now],
            |row| row.get(0),
        )?;

        // Upsert value
        conn.execute(
            "INSERT INTO strings (key_id, value) VALUES (?1, ?2)
             ON CONFLICT(key_id) DO UPDATE SET value = excluded.value",
            params![key_id, new_val_bytes],
        )?;

        Ok(new_val)
    }

    /// DECRBY key decrement - decrement by integer amount
    pub fn decrby(&self, key: &str, decrement: i64) -> Result<i64> {
        self.incrby(key, -decrement)
    }

    /// INCRBYFLOAT key increment - increment by float amount
    pub fn incrbyfloat(&self, key: &str, increment: f64) -> Result<String> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        // First check if the key exists and get its type
        let key_info: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        let (current_val, preserve_ttl): (f64, Option<i64>) = match key_info {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Expired - delete the old key first, then treat as non-existent
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        (0.0, None)
                    } else {
                        // Check type - must be string
                        if key_type != KeyType::String as i32 {
                            return Err(KvError::WrongType);
                        }
                        // Get the current value
                        let value: Vec<u8> = conn
                            .query_row(
                                "SELECT value FROM strings WHERE key_id = ?1",
                                params![key_id],
                                |row| row.get(0),
                            )
                            .unwrap_or_default();
                        let s = std::str::from_utf8(&value).map_err(|_| KvError::NotFloat)?;
                        let val = s.parse().map_err(|_| KvError::NotFloat)?;
                        (val, Some(exp))
                    }
                } else {
                    // Check type - must be string
                    if key_type != KeyType::String as i32 {
                        return Err(KvError::WrongType);
                    }
                    // Get the current value
                    let value: Vec<u8> = conn
                        .query_row(
                            "SELECT value FROM strings WHERE key_id = ?1",
                            params![key_id],
                            |row| row.get(0),
                        )
                        .unwrap_or_default();
                    let s = std::str::from_utf8(&value).map_err(|_| KvError::NotFloat)?;
                    let val = s.parse().map_err(|_| KvError::NotFloat)?;
                    (val, None)
                }
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => (0.0, None),
            Err(e) => return Err(e.into()),
        };

        let new_val = current_val + increment;

        // Format like Redis: remove trailing zeros, ensure decimal point for integers
        let formatted = if new_val.fract() == 0.0 {
            format!("{:.0}", new_val)
        } else {
            // Trim trailing zeros but keep at least one decimal place
            let s = format!("{}", new_val);
            s.trim_end_matches('0').trim_end_matches('.').to_string()
        };

        let new_val_bytes = formatted.as_bytes();

        // Upsert key and get key_id in one statement
        let key_id: i64 = conn.query_row(
            "INSERT INTO keys (db, key, type, expire_at, updated_at, version)
             VALUES (?1, ?2, ?3, ?4, ?5, 1)
             ON CONFLICT(db, key) DO UPDATE SET
                 type = excluded.type,
                 expire_at = excluded.expire_at,
                 updated_at = excluded.updated_at,
                 version = version + 1
             RETURNING id",
            params![db, key, KeyType::String as i32, preserve_ttl, now],
            |row| row.get(0),
        )?;

        // Upsert value
        conn.execute(
            "INSERT INTO strings (key_id, value) VALUES (?1, ?2)
             ON CONFLICT(key_id) DO UPDATE SET value = excluded.value",
            params![key_id, new_val_bytes],
        )?;

        Ok(formatted)
    }

    /// MGET key [key ...] - get multiple keys (batch optimized)
    pub fn mget(&self, keys: &[&str]) -> Vec<Option<Vec<u8>>> {
        if keys.is_empty() {
            return Vec::new();
        }

        self.maybe_autovacuum();
        let db = self.selected_db;
        let now = Self::now_ms();

        // Build placeholders for IN clause: (?2, ?3, ?4, ...)
        let placeholders: Vec<String> = (0..keys.len()).map(|i| format!("?{}", i + 2)).collect();
        let in_clause = placeholders.join(", ");

        // Single batch query joining keys and strings
        let sql = format!(
            "SELECT k.key, s.value, k.id, k.type, k.expire_at
             FROM keys k
             LEFT JOIN strings s ON k.id = s.key_id
             WHERE k.db = ?1 AND k.key IN ({})
             AND k.type = {}",
            in_clause,
            KeyType::String as i32
        );

        // Build params: [db, key1, key2, ...]
        let mut params_vec: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(keys.len() + 1);
        params_vec.push(Box::new(db));
        for key in keys {
            params_vec.push(Box::new(key.to_string()));
        }
        let params_refs: Vec<&dyn rusqlite::ToSql> = params_vec.iter().map(|b| b.as_ref()).collect();

        // Execute query and collect results into a map
        // Use read pool if available, otherwise write connection

        // Helper closure to execute query and collect results
        let execute_query = |conn: &Connection| -> std::collections::HashMap<String, (Option<Vec<u8>>, i64, Option<i64>)> {
            let mut map = std::collections::HashMap::new();
            if let Ok(mut stmt) = conn.prepare(&sql) {
                if let Ok(rows) = stmt.query_map(params_refs.as_slice(), |row| {
                    let key: String = row.get(0)?;
                    let value: Option<Vec<u8>> = row.get(1)?;
                    let key_id: i64 = row.get(2)?;
                    let expire_at: Option<i64> = row.get(4)?;
                    Ok((key, value, key_id, expire_at))
                }) {
                    for row_result in rows {
                        if let Ok((key, value, key_id, expire_at)) = row_result {
                            map.insert(key, (value, key_id, expire_at));
                        }
                    }
                }
            }
            map
        };

        let results_map = if let Some(pool_idx) = self.get_read_conn_index() {
            // Use read connection from pool
            let conn = self.core.read_pool[pool_idx].lock().unwrap_or_else(|e| e.into_inner());
            execute_query(&conn)
        } else {
            // Fallback to write connection for :memory: databases
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            execute_query(&conn)
        };

        // Handle expiration, build result in original key order
        let mut expired_keys: Vec<String> = Vec::new();

        let results: Vec<Option<Vec<u8>>> = keys
            .iter()
            .map(|key| {
                if let Some((value, _key_id, expire_at)) = results_map.get(*key) {
                    // Check expiration
                    if let Some(exp) = expire_at {
                        if *exp <= now {
                            expired_keys.push(key.to_string());
                            return None;
                        }
                    }
                    value.clone()
                } else {
                    None
                }
            })
            .collect();

        // Lazy delete expired keys (uses write connection)
        if !expired_keys.is_empty() {
            let expired_refs: Vec<&str> = expired_keys.iter().map(|s| s.as_str()).collect();
            let _ = self.del(&expired_refs);
        }

        results
    }

    /// MSET key value [key value ...] - set multiple key-value pairs atomically
    pub fn mset(&self, pairs: &[(&str, &[u8])]) -> Result<()> {
        if pairs.is_empty() {
            return Ok(());
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        // Use a transaction for atomicity
        conn.execute("BEGIN IMMEDIATE", [])?;

        let result = (|| -> Result<()> {
            for (key, value) in pairs {
                // Upsert key and get key_id in one query using RETURNING
                // This eliminates the N+1 pattern (was 3 queries per key, now 2)
                let key_id: i64 = conn.query_row(
                    "INSERT INTO keys (db, key, type, expire_at, updated_at, version)
                     VALUES (?1, ?2, ?3, NULL, ?4, 1)
                     ON CONFLICT(db, key) DO UPDATE SET
                         type = excluded.type,
                         expire_at = excluded.expire_at,
                         updated_at = excluded.updated_at,
                         version = version + 1
                     RETURNING id",
                    params![db, key, KeyType::String as i32, now],
                    |row| row.get(0),
                )?;

                // Upsert value
                conn.execute(
                    "INSERT INTO strings (key_id, value) VALUES (?1, ?2)
                     ON CONFLICT(key_id) DO UPDATE SET value = excluded.value",
                    params![key_id, *value],
                )?;
            }
            Ok(())
        })();

        match result {
            Ok(()) => {
                conn.execute("COMMIT", [])?;
                Ok(())
            }
            Err(e) => {
                let _ = conn.execute("ROLLBACK", []);
                Err(e)
            }
        }
    }

    /// APPEND key value - append to string, create if not exists
    pub fn append(&self, key: &str, value: &[u8]) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Expired - create new key
                        drop(conn);
                        self.set(key, value, None)?;
                        return Ok(value.len() as i64);
                    }
                }

                // Check type - must be string
                if key_type != KeyType::String as i32 {
                    return Err(KvError::WrongType);
                }

                // Get the current string value
                let current_value: Vec<u8> = conn
                    .query_row(
                        "SELECT value FROM strings WHERE key_id = ?1",
                        params![key_id],
                        |row| row.get(0),
                    )
                    .unwrap_or_default();

                let mut new_value = current_value;
                new_value.extend_from_slice(value);
                let new_len = new_value.len() as i64;

                // Update value (preserve existing TTL - Redis behavior)
                conn.execute(
                    "INSERT INTO strings (key_id, value) VALUES (?1, ?2)
                     ON CONFLICT(key_id) DO UPDATE SET value = excluded.value",
                    params![key_id, new_value],
                )?;

                // Update timestamp but preserve expiration
                conn.execute(
                    "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                    params![now, key_id],
                )?;

                Ok(new_len)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                // Create new key
                drop(conn);
                self.set(key, value, None)?;
                Ok(value.len() as i64)
            }
            Err(e) => Err(e.into()),
        }
    }

    /// STRLEN key - get string length (0 if not exists)
    pub fn strlen(&self, key: &str) -> Result<i64> {
        match self.get(key)? {
            Some(value) => Ok(value.len() as i64),
            None => Ok(0),
        }
    }

    /// GETRANGE key start end - get substring (supports negative indices)
    pub fn getrange(&self, key: &str, start: i64, end: i64) -> Result<Vec<u8>> {
        let value = match self.get(key)? {
            Some(v) => v,
            None => return Ok(Vec::new()),
        };

        let len = value.len() as i64;
        if len == 0 {
            return Ok(Vec::new());
        }

        // Convert negative indices
        let start = if start < 0 {
            (len + start).max(0)
        } else {
            start.min(len)
        };

        let end = if end < 0 {
            (len + end).max(0)
        } else {
            end.min(len - 1)
        };

        // Check valid range
        if start > end || start >= len {
            return Ok(Vec::new());
        }

        Ok(value[start as usize..=end as usize].to_vec())
    }

    /// SETRANGE key offset value - overwrite part of string at offset
    pub fn setrange(&self, key: &str, offset: i64, value: &[u8]) -> Result<i64> {
        if offset < 0 {
            return Err(KvError::OutOfRange);
        }

        let offset = offset as usize;
        let current = self.get(key)?.unwrap_or_default();

        // Pad with zeros if needed
        let mut new_value = if current.len() < offset {
            let mut v = current;
            v.resize(offset, 0);
            v
        } else {
            current
        };

        // Extend if value goes beyond current length
        let end = offset + value.len();
        if new_value.len() < end {
            new_value.resize(end, 0);
        }

        // Copy value at offset
        new_value[offset..end].copy_from_slice(value);

        let new_len = new_value.len() as i64;
        self.set(key, &new_value, None)?;

        Ok(new_len)
    }

    // --- Session 26: Additional String/Key Commands ---

    /// GETEX key [EX seconds | PX milliseconds | EXAT unix-time-seconds | PXAT unix-time-milliseconds | PERSIST]
    /// Get value and optionally set/clear expiration
    pub fn getex(&self, key: &str, ttl_option: Option<GetExOption>) -> Result<Option<Vec<u8>>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Lazy delete - drop lock first
                        drop(conn);
                        let _ = self.del(&[key]);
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
                        GetExOption::Ex(seconds) => Some(now + seconds * 1000),
                        GetExOption::Px(milliseconds) => Some(now + milliseconds),
                        GetExOption::ExAt(unix_seconds) => Some(unix_seconds * 1000),
                        GetExOption::PxAt(unix_milliseconds) => Some(unix_milliseconds),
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

    /// GETDEL key - get value and delete key
    pub fn getdel(&self, key: &str) -> Result<Option<Vec<u8>>> {
        // Get the value first
        let value = self.get(key)?;
        // Delete the key if it existed
        if value.is_some() {
            let _ = self.del(&[key]);
        }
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
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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

    /// PEXPIRE key milliseconds - set TTL in milliseconds
    pub fn pexpire(&self, key: &str, milliseconds: i64) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();
        let expire_at = now + milliseconds;

        let count = conn.execute(
            "UPDATE keys
             SET expire_at = ?1, updated_at = ?2, version = version + 1
             WHERE db = ?3 AND key = ?4
             AND (expire_at IS NULL OR expire_at > ?2)",
            params![expire_at, now, db, key],
        )?;

        Ok(count > 0)
    }

    /// EXPIREAT key unix-time-seconds - set expiration at unix timestamp
    pub fn expireat(&self, key: &str, unix_seconds: i64) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();
        let expire_at = unix_seconds * 1000; // Convert to milliseconds

        let count = conn.execute(
            "UPDATE keys
             SET expire_at = ?1, updated_at = ?2, version = version + 1
             WHERE db = ?3 AND key = ?4
             AND (expire_at IS NULL OR expire_at > ?2)",
            params![expire_at, now, db, key],
        )?;

        Ok(count > 0)
    }

    /// PEXPIREAT key unix-time-milliseconds - set expiration at unix timestamp in milliseconds
    pub fn pexpireat(&self, key: &str, unix_milliseconds: i64) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        let count = conn.execute(
            "UPDATE keys
             SET expire_at = ?1, updated_at = ?2, version = version + 1
             WHERE db = ?3 AND key = ?4
             AND (expire_at IS NULL OR expire_at > ?2)",
            params![unix_milliseconds, now, db, key],
        )?;

        Ok(count > 0)
    }

    /// RENAME key newkey - rename a key
    pub fn rename(&self, key: &str, newkey: &str) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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

                // Delete destination key if exists
                conn.execute(
                    "DELETE FROM keys WHERE db = ?1 AND key = ?2",
                    params![db, newkey],
                )?;

                // Rename the key
                conn.execute(
                    "UPDATE keys SET key = ?1, updated_at = ?2, version = version + 1 WHERE id = ?3",
                    params![newkey, now, key_id],
                )?;

                drop(conn);
                // Record history
                let _ = self.record_history(db, key, "RENAME", None);
                let _ = self.record_history(db, newkey, "RENAME", None);

                Ok(())
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Err(KvError::NoSuchKey),
            Err(e) => Err(e.into()),
        }
    }

    /// RENAMENX key newkey - rename key only if newkey doesn't exist
    pub fn renamenx(&self, key: &str, newkey: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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

                // Check if destination key exists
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

                drop(conn);
                // Record history
                let _ = self.record_history(db, key, "RENAME", None);
                let _ = self.record_history(db, newkey, "RENAME", None);

                Ok(true)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Err(KvError::NoSuchKey),
            Err(e) => Err(e.into()),
        }
    }

    // --- Session 6: Hash Operations ---

    /// Helper to get or create a hash key, returns key_id
    fn get_or_create_hash_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        // Check if key exists and is correct type
        let existing: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match existing {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Expired - delete and create new
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        return self.create_hash_key(conn, key);
                    }
                }
                // Check type
                if key_type != KeyType::Hash as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(key_id)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => self.create_hash_key(conn, key),
            Err(e) => Err(e.into()),
        }
    }

    fn create_hash_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        conn.execute(
            "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1)",
            params![db, key, KeyType::Hash as i32, now],
        )?;

        Ok(conn.last_insert_rowid())
    }

    /// Helper to get hash key_id if it exists and is not expired
    fn get_hash_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        return Ok(None);
                    }
                }
                // Check type
                if key_type != KeyType::Hash as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    // ========================================================================
    // JSON Helpers (Session 51)
    // ========================================================================

    /// Normalize a path to JSONPath format.
    /// Supports: "$", ".", "$.foo.bar", ".foo.bar"
    fn normalize_json_path(path: &str) -> String {
        let path = path.trim();
        if path.is_empty() || path == "$" || path == "." {
            return "$".to_string();
        }
        if path.starts_with("$.") {
            return path.to_string();
        }
        if path.starts_with('.') {
            return format!("${}", path);
        }
        // Assume it's a field name without prefix
        format!("$.{}", path)
    }

    /// Parse a JSONPath string, returning an error if invalid
    fn parse_json_path(path: &str) -> Result<JsonPath> {
        let normalized = Self::normalize_json_path(path);
        JsonPath::parse(&normalized).map_err(|_| KvError::SyntaxError)
    }

    fn create_json_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        conn.execute(
            "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1)",
            params![db, key, KeyType::Json as i32, now],
        )?;

        Ok(conn.last_insert_rowid())
    }

    fn get_or_create_json_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        // Check if key exists and is correct type
        let existing: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match existing {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Expired - delete and create new
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        return self.create_json_key(conn, key);
                    }
                }
                // Check type
                if key_type != KeyType::Json as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(key_id)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => self.create_json_key(conn, key),
            Err(e) => Err(e.into()),
        }
    }

    /// Helper to get JSON key_id if it exists and is not expired
    fn get_json_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        return Ok(None);
                    }
                }
                // Check type
                if key_type != KeyType::Json as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    // ========================================================================
    // JSON Commands (Session 51)
    // ========================================================================

    /// JSON.SET key path value [NX|XX] - set JSON value at path
    /// Returns Ok(true) if set, Ok(false) if NX/XX condition not met
    pub fn json_set(&self, key: &str, path: &str, value: &str, nx: bool, xx: bool) -> Result<bool> {
        // Parse the value as JSON
        let new_value: JsonValue = serde_json::from_str(value)
            .map_err(|_| KvError::SyntaxError)?;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();
        let normalized_path = Self::normalize_json_path(path);

        // Check if key exists
        let existing_key_id = self.get_json_key_id(&conn, key)?;

        // Handle NX/XX conditions
        if nx && existing_key_id.is_some() && normalized_path == "$" {
            // NX: only set if key doesn't exist (for root path)
            // For root, check if doc exists
            if let Some(kid) = existing_key_id {
                let doc_exists: bool = conn
                    .query_row(
                        "SELECT 1 FROM json_docs WHERE key_id = ?1",
                        params![kid],
                        |_| Ok(true),
                    )
                    .unwrap_or(false);
                if doc_exists {
                    return Ok(false);
                }
            }
        }

        if xx && existing_key_id.is_none() {
            // XX: only set if key exists
            return Ok(false);
        }

        if normalized_path == "$" {
            // Setting root - replace entire document
            let key_id = self.get_or_create_json_key(&conn, key)?;
            let json_bytes = serde_json::to_vec(&new_value).map_err(|_| KvError::SyntaxError)?;

            conn.execute(
                "INSERT INTO json_docs (key_id, value) VALUES (?1, ?2)
                 ON CONFLICT(key_id) DO UPDATE SET value = excluded.value",
                params![key_id, json_bytes],
            )?;

            // Update timestamp
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;

            // Release connection and auto-index for FTS
            drop(conn);
            let _ = self.ft_index_document(key, key_id);

            return Ok(true);
        }

        // Setting nested path - need to get existing doc and modify it
        let key_id = match existing_key_id {
            Some(kid) => kid,
            None => {
                if xx {
                    return Ok(false);
                }
                // Create new key with empty object if setting nested path
                let kid = self.create_json_key(&conn, key)?;
                let empty_obj = serde_json::to_vec(&serde_json::json!({}))
                    .map_err(|_| KvError::SyntaxError)?;
                conn.execute(
                    "INSERT INTO json_docs (key_id, value) VALUES (?1, ?2)",
                    params![kid, empty_obj],
                )?;
                kid
            }
        };

        // Get existing document
        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .unwrap_or_else(|_| b"{}".to_vec());

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        // Set value at path
        // For now, support simple dot-notation paths like $.foo.bar
        if !Self::set_value_at_path(&mut doc, &normalized_path, new_value, nx)? {
            return Ok(false);
        }

        // Save updated document
        let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
        conn.execute(
            "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
            params![updated_bytes, key_id],
        )?;

        // Update timestamp
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release connection and auto-index for FTS
        drop(conn);
        let _ = self.ft_index_document(key, key_id);

        Ok(true)
    }

    /// Helper to set a value at a JSONPath
    fn set_value_at_path(doc: &mut JsonValue, path: &str, value: JsonValue, nx: bool) -> Result<bool> {
        if path == "$" {
            *doc = value;
            return Ok(true);
        }

        // Parse path like $.foo.bar or $.foo[0].bar
        let parts: Vec<&str> = path
            .trim_start_matches("$.")
            .split('.')
            .collect();

        let mut current = doc;
        for (i, part) in parts.iter().enumerate() {
            let is_last = i == parts.len() - 1;

            // Handle array index like foo[0]
            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .entry(field_name)
                        .or_insert(JsonValue::Array(vec![]));
                }

                let arr = current.as_array_mut().ok_or(KvError::WrongType)?;

                // Extend array if needed
                while arr.len() <= index {
                    arr.push(JsonValue::Null);
                }

                if is_last {
                    if nx && arr[index] != JsonValue::Null {
                        return Ok(false);
                    }
                    arr[index] = value;
                    return Ok(true);
                } else {
                    current = &mut arr[index];
                }
            } else {
                // Regular field
                if is_last {
                    let obj = current.as_object_mut().ok_or(KvError::WrongType)?;
                    if nx && obj.contains_key(*part) {
                        return Ok(false);
                    }
                    obj.insert(part.to_string(), value);
                    return Ok(true);
                } else {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .entry(*part)
                        .or_insert(JsonValue::Object(serde_json::Map::new()));
                }
            }
        }

        Ok(true)
    }

    /// JSON.GET key [path [path ...]] - get JSON value(s) at path(s)
    /// Returns the JSON value as a string, or None if key doesn't exist
    pub fn json_get(&self, key: &str, paths: &[&str]) -> Result<Option<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Ok(None),
        };

        // Get the document
        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;


        // If no paths specified, return entire document
        if paths.is_empty() {
            return Ok(Some(serde_json::to_string(&doc).map_err(|_| KvError::SyntaxError)?));
        }

        // Single path - return value directly
        if paths.len() == 1 {
            let normalized = Self::normalize_json_path(paths[0]);
            if normalized == "$" {
                return Ok(Some(serde_json::to_string(&doc).map_err(|_| KvError::SyntaxError)?));
            }

            let json_path = Self::parse_json_path(paths[0])?;
            let results = json_path.query(&doc);

            if results.is_empty() {
                return Ok(None);
            }

            // Return array of matches (JSONPath can match multiple values)
            if results.len() == 1 {
                if let Some(first) = results.iter().next() {
                    return Ok(Some(serde_json::to_string(first).map_err(|_| KvError::SyntaxError)?));
                }
            }

            let arr: Vec<JsonValue> = results.iter().map(|v| (*v).clone()).collect();
            return Ok(Some(serde_json::to_string(&arr).map_err(|_| KvError::SyntaxError)?));
        }

        // Multiple paths - return object with path -> value mapping
        let mut result = serde_json::Map::new();
        for path in paths {
            let normalized = Self::normalize_json_path(path);
            if normalized == "$" {
                result.insert(normalized, doc.clone());
            } else {
                let json_path = Self::parse_json_path(path)?;
                let matches = json_path.query(&doc);
                if !matches.is_empty() {
                    let arr: Vec<JsonValue> = matches.iter().map(|v| (*v).clone()).collect();
                    result.insert(normalized, JsonValue::Array(arr));
                }
            }
        }

        Ok(Some(serde_json::to_string(&JsonValue::Object(result)).map_err(|_| KvError::SyntaxError)?))
    }

    /// JSON.DEL key [path] - delete value at path (or entire key if no path)
    /// Returns the number of paths deleted
    pub fn json_del(&self, key: &str, path: Option<&str>) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Ok(0),
        };

        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());

        if normalized == "$" || path.is_none() {
            // Delete entire key
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
            return Ok(1);
        }

        // Get existing document
        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        // Delete at path
        let deleted = Self::delete_at_path(&mut doc, &normalized)?;

        if deleted > 0 {
            // Save updated document
            let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
            conn.execute(
                "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
                params![updated_bytes, key_id],
            )?;

            // Update timestamp
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(deleted)
    }

    /// Helper to delete value at a JSONPath, returns count of deleted items
    fn delete_at_path(doc: &mut JsonValue, path: &str) -> Result<i64> {
        if path == "$" {
            return Ok(0); // Can't delete root with this helper
        }

        let parts: Vec<&str> = path
            .trim_start_matches("$.")
            .split('.')
            .collect();

        if parts.is_empty() {
            return Ok(0);
        }

        // Navigate to parent
        let mut current = doc;
        for part in &parts[..parts.len() - 1] {
            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(field_name)
                        .ok_or(KvError::NotFound)?;
                }

                current = current
                    .as_array_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(index)
                    .ok_or(KvError::NotFound)?;
            } else {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(*part)
                    .ok_or(KvError::NotFound)?;
            }
        }

        // Delete the last part
        // Safety: parts.is_empty() check above ensures this won't be None
        let Some(last_part) = parts.last() else {
            return Ok(0);
        };
        if let Some(bracket_pos) = last_part.find('[') {
            let field_name = &last_part[..bracket_pos];
            let index_str = &last_part[bracket_pos + 1..last_part.len() - 1];
            let index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

            if !field_name.is_empty() {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(field_name)
                    .ok_or(KvError::NotFound)?;
            }

            let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
            if index < arr.len() {
                arr.remove(index);
                return Ok(1);
            }
        } else {
            let obj = current.as_object_mut().ok_or(KvError::WrongType)?;
            if obj.remove(*last_part).is_some() {
                return Ok(1);
            }
        }

        Ok(0)
    }

    /// JSON.TYPE key [path] - return the type of JSON value at path
    pub fn json_type(&self, key: &str, path: Option<&str>) -> Result<Option<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Ok(None),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());

        if normalized == "$" {
            return Ok(Some(Self::json_value_type(&doc)));
        }

        let json_path = Self::parse_json_path(&normalized)?;
        let results = json_path.query(&doc);

        if results.is_empty() {
            return Ok(None);
        }

        if let Some(first) = results.iter().next() {
            Ok(Some(Self::json_value_type(first)))
        } else {
            Ok(None)
        }
    }

    /// Get the JSON type name for a value
    fn json_value_type(value: &JsonValue) -> String {
        match value {
            JsonValue::Null => "null".to_string(),
            JsonValue::Bool(_) => "boolean".to_string(),
            JsonValue::Number(n) => {
                if n.is_i64() || n.is_u64() {
                    "integer".to_string()
                } else {
                    "number".to_string()
                }
            }
            JsonValue::String(_) => "string".to_string(),
            JsonValue::Array(_) => "array".to_string(),
            JsonValue::Object(_) => "object".to_string(),
        }
    }

    /// JSON.MGET key [key ...] path - get same path from multiple keys
    /// Returns array of values (null for missing keys/paths)
    pub fn json_mget(&self, keys: &[&str], path: &str) -> Result<Vec<Option<String>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let normalized = Self::normalize_json_path(path);

        let mut results = Vec::with_capacity(keys.len());

        for key in keys {
            let key_id = match self.get_json_key_id(&conn, key)? {
                Some(kid) => kid,
                None => {
                    results.push(None);
                    continue;
                }
            };

            // Get the document
            let doc_bytes: Option<Vec<u8>> = conn
                .query_row(
                    "SELECT value FROM json_docs WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get(0),
                )
                .optional()?;

            let doc_bytes = match doc_bytes {
                Some(bytes) => bytes,
                None => {
                    results.push(None);
                    continue;
                }
            };

            let doc: JsonValue = match serde_json::from_slice(&doc_bytes) {
                Ok(v) => v,
                Err(_) => {
                    results.push(None);
                    continue;
                }
            };

    
            // Get value at path
            if normalized == "$" {
                results.push(Some(serde_json::to_string(&doc).unwrap_or_else(|_| "null".to_string())));
            } else {
                let json_path = match Self::parse_json_path(&normalized) {
                    Ok(jp) => jp,
                    Err(_) => {
                        results.push(None);
                        continue;
                    }
                };
                let matches = json_path.query(&doc);

                if matches.is_empty() {
                    results.push(None);
                } else if matches.len() == 1 {
                    if let Some(first) = matches.iter().next() {
                        results.push(Some(serde_json::to_string(first).unwrap_or_else(|_| "null".to_string())));
                    } else {
                        results.push(None);
                    }
                } else {
                    // Multiple matches - return as array
                    let arr: Vec<JsonValue> = matches.iter().map(|v| (*v).clone()).collect();
                    results.push(Some(serde_json::to_string(&arr).unwrap_or_else(|_| "null".to_string())));
                }
            }
        }

        Ok(results)
    }

    /// JSON.MSET key path value [key path value ...] - set multiple key/path/value triplets
    /// Returns Ok(()) on success
    pub fn json_mset(&self, triplets: &[(&str, &str, &str)]) -> Result<()> {
        if triplets.is_empty() {
            return Ok(());
        }

        // Use json_set for each triplet - it handles all the logic
        for (key, path, value) in triplets {
            self.json_set(key, path, value, false, false)?;
        }

        Ok(())
    }

    /// JSON.MERGE key path value - RFC 7386 JSON Merge Patch
    /// Merges a JSON value into the document at the specified path
    /// Returns Ok(true) on success
    pub fn json_merge(&self, key: &str, path: &str, value: &str) -> Result<bool> {
        let patch: JsonValue = serde_json::from_str(value)
            .map_err(|_| KvError::SyntaxError)?;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();
        let normalized = Self::normalize_json_path(path);

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        // Get existing document
        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        if normalized == "$" {
            // Merge at root
            Self::merge_json(&mut doc, patch);
        } else {
            // Get value at path and merge
            let json_path = Self::parse_json_path(&normalized)?;
            let targets = json_path.query(&doc);

            if targets.is_empty() {
                return Err(KvError::NotFound);
            }

            // For merge, we need to modify in place - use set_value_at_path approach
            // Get the current value, merge with patch, then set it back
            if let Some(target) = targets.iter().next() {
                let mut merged = (*target).clone();
                Self::merge_json(&mut merged, patch);
                Self::set_value_at_path(&mut doc, &normalized, merged, false)?;
            }
        }

        // Save updated document
        let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
        conn.execute(
            "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
            params![updated_bytes, key_id],
        )?;

        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release connection and auto-index for FTS
        drop(conn);
        let _ = self.ft_index_document(key, key_id);

        Ok(true)
    }

    /// RFC 7386 JSON Merge Patch implementation
    fn merge_json(target: &mut JsonValue, patch: JsonValue) {
        match patch {
            JsonValue::Object(patch_obj) => {
                if !target.is_object() {
                    *target = JsonValue::Object(serde_json::Map::new());
                }
                // Safety: we just ensured target is an object above
                let Some(target_obj) = target.as_object_mut() else {
                    return;
                };
                for (key, value) in patch_obj {
                    if value.is_null() {
                        target_obj.remove(&key);
                    } else {
                        let entry = target_obj.entry(key).or_insert(JsonValue::Null);
                        Self::merge_json(entry, value);
                    }
                }
            }
            _ => {
                *target = patch;
            }
        }
    }

    /// JSON.CLEAR key [path] - clear container at path
    /// Clears arrays to [] and objects to {}
    /// Returns the number of values cleared
    pub fn json_clear(&self, key: &str, path: Option<&str>) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Ok(0),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());
        let cleared = Self::clear_at_path(&mut doc, &normalized)?;

        if cleared > 0 {
            let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
            conn.execute(
                "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
                params![updated_bytes, key_id],
            )?;

            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;

            // Release connection and auto-index for FTS
            drop(conn);
            let _ = self.ft_index_document(key, key_id);
        }

        Ok(cleared)
    }

    /// Helper to clear value at path
    fn clear_at_path(doc: &mut JsonValue, path: &str) -> Result<i64> {
        if path == "$" {
            match doc {
                JsonValue::Array(arr) => {
                    if arr.is_empty() {
                        return Ok(0);
                    }
                    arr.clear();
                    Ok(1)
                }
                JsonValue::Object(obj) => {
                    if obj.is_empty() {
                        return Ok(0);
                    }
                    obj.clear();
                    Ok(1)
                }
                _ => Ok(0), // Non-containers can't be cleared
            }
        } else {
            // Navigate to the value and clear it
            let parts: Vec<&str> = path.trim_start_matches("$.").split('.').collect();
            let mut current = doc;

            for (i, part) in parts.iter().enumerate() {
                let is_last = i == parts.len() - 1;

                if let Some(bracket_pos) = part.find('[') {
                    let field_name = &part[..bracket_pos];
                    let index_str = &part[bracket_pos + 1..part.len() - 1];
                    let index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                    if !field_name.is_empty() {
                        current = current
                            .as_object_mut()
                            .ok_or(KvError::WrongType)?
                            .get_mut(field_name)
                            .ok_or(KvError::NotFound)?;
                    }

                    let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
                    current = arr.get_mut(index).ok_or(KvError::NotFound)?;

                    if is_last {
                        return Self::clear_at_path(current, "$");
                    }
                } else {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(*part)
                        .ok_or(KvError::NotFound)?;

                    if is_last {
                        return Self::clear_at_path(current, "$");
                    }
                }
            }
            Ok(0)
        }
    }

    /// JSON.TOGGLE key path - toggle boolean value at path
    /// Returns the new boolean values as JSON array
    pub fn json_toggle(&self, key: &str, path: &str) -> Result<Vec<bool>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = Self::normalize_json_path(path);
        let toggled = Self::toggle_at_path(&mut doc, &normalized)?;

        if !toggled.is_empty() {
            let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
            conn.execute(
                "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
                params![updated_bytes, key_id],
            )?;

            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;

            // Release connection and auto-index for FTS
            drop(conn);
            let _ = self.ft_index_document(key, key_id);
        }

        Ok(toggled)
    }

    /// Helper to toggle boolean at path
    fn toggle_at_path(doc: &mut JsonValue, path: &str) -> Result<Vec<bool>> {
        if path == "$" {
            if let JsonValue::Bool(b) = doc {
                *b = !*b;
                return Ok(vec![*b]);
            }
            return Err(KvError::WrongType);
        }

        let parts: Vec<&str> = path.trim_start_matches("$.").split('.').collect();
        let mut current = doc;

        for (i, part) in parts.iter().enumerate() {
            let is_last = i == parts.len() - 1;

            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(field_name)
                        .ok_or(KvError::NotFound)?;
                }

                let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
                current = arr.get_mut(index).ok_or(KvError::NotFound)?;

                if is_last {
                    if let JsonValue::Bool(b) = current {
                        *b = !*b;
                        return Ok(vec![*b]);
                    }
                    return Err(KvError::WrongType);
                }
            } else {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(*part)
                    .ok_or(KvError::NotFound)?;

                if is_last {
                    if let JsonValue::Bool(b) = current {
                        *b = !*b;
                        return Ok(vec![*b]);
                    }
                    return Err(KvError::WrongType);
                }
            }
        }

        Err(KvError::NotFound)
    }

    /// JSON.NUMINCRBY key path value - increment number at path
    /// Returns the new value as a string
    pub fn json_numincrby(&self, key: &str, path: &str, increment: f64) -> Result<String> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = Self::normalize_json_path(path);
        let new_value = Self::numincrby_at_path(&mut doc, &normalized, increment)?;

        let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
        conn.execute(
            "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
            params![updated_bytes, key_id],
        )?;

        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release connection and auto-index for FTS
        drop(conn);
        let _ = self.ft_index_document(key, key_id);

        Ok(new_value)
    }

    /// Helper to increment number at path
    fn numincrby_at_path(doc: &mut JsonValue, path: &str, increment: f64) -> Result<String> {
        if path == "$" {
            if let JsonValue::Number(n) = doc {
                let current = n.as_f64().unwrap_or(0.0);
                let new_val = current + increment;
                // Try to keep as integer if possible
                if new_val.fract() == 0.0 && new_val >= i64::MIN as f64 && new_val <= i64::MAX as f64 {
                    *doc = JsonValue::Number(serde_json::Number::from(new_val as i64));
                    return Ok((new_val as i64).to_string());
                } else {
                    *doc = JsonValue::Number(
                        serde_json::Number::from_f64(new_val).ok_or(KvError::SyntaxError)?
                    );
                    return Ok(new_val.to_string());
                }
            }
            return Err(KvError::WrongType);
        }

        let parts: Vec<&str> = path.trim_start_matches("$.").split('.').collect();
        let mut current = doc;

        for (i, part) in parts.iter().enumerate() {
            let is_last = i == parts.len() - 1;

            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(field_name)
                        .ok_or(KvError::NotFound)?;
                }

                let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
                current = arr.get_mut(index).ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::numincrby_at_path(current, "$", increment);
                }
            } else {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(*part)
                    .ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::numincrby_at_path(current, "$", increment);
                }
            }
        }

        Err(KvError::NotFound)
    }

    /// JSON.STRAPPEND key [path] value - append string to JSON string at path
    /// Returns the new length of the string
    pub fn json_strappend(&self, key: &str, path: Option<&str>, value: &str) -> Result<i64> {
        // Value must be a JSON string (with quotes)
        let append_str: String = serde_json::from_str(value)
            .map_err(|_| KvError::SyntaxError)?;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());
        let new_len = Self::strappend_at_path(&mut doc, &normalized, &append_str)?;

        let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
        conn.execute(
            "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
            params![updated_bytes, key_id],
        )?;

        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release connection and auto-index for FTS
        drop(conn);
        let _ = self.ft_index_document(key, key_id);

        Ok(new_len)
    }

    /// Helper to append string at path
    fn strappend_at_path(doc: &mut JsonValue, path: &str, append: &str) -> Result<i64> {
        if path == "$" {
            if let JsonValue::String(s) = doc {
                s.push_str(append);
                return Ok(s.len() as i64);
            }
            return Err(KvError::WrongType);
        }

        let parts: Vec<&str> = path.trim_start_matches("$.").split('.').collect();
        let mut current = doc;

        for (i, part) in parts.iter().enumerate() {
            let is_last = i == parts.len() - 1;

            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(field_name)
                        .ok_or(KvError::NotFound)?;
                }

                let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
                current = arr.get_mut(index).ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::strappend_at_path(current, "$", append);
                }
            } else {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(*part)
                    .ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::strappend_at_path(current, "$", append);
                }
            }
        }

        Err(KvError::NotFound)
    }

    /// JSON.STRLEN key [path] - get length of JSON string at path
    /// Returns the string length, or None if key/path doesn't exist
    pub fn json_strlen(&self, key: &str, path: Option<&str>) -> Result<Option<i64>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Ok(None),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;


        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());

        if normalized == "$" {
            if let JsonValue::String(s) = &doc {
                return Ok(Some(s.len() as i64));
            }
            return Err(KvError::WrongType);
        }

        let json_path = Self::parse_json_path(&normalized)?;
        let results = json_path.query(&doc);

        if results.is_empty() {
            return Ok(None);
        }

        if let Some(first) = results.iter().next() {
            if let JsonValue::String(s) = first {
                return Ok(Some(s.len() as i64));
            }
            return Err(KvError::WrongType);
        }

        Ok(None)
    }

    /// JSON.ARRAPPEND key path value [value ...] - append values to array at path
    /// Returns the new length of the array
    pub fn json_arrappend(&self, key: &str, path: &str, values: &[&str]) -> Result<i64> {
        if values.is_empty() {
            return Err(KvError::SyntaxError);
        }

        // Parse all values as JSON first
        let parsed_values: Vec<JsonValue> = values
            .iter()
            .map(|v| serde_json::from_str(v).map_err(|_| KvError::SyntaxError))
            .collect::<Result<Vec<_>>>()?;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = Self::normalize_json_path(path);
        let new_len = Self::arrappend_at_path(&mut doc, &normalized, &parsed_values)?;

        let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
        conn.execute(
            "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
            params![updated_bytes, key_id],
        )?;

        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release connection and auto-index for FTS
        drop(conn);
        let _ = self.ft_index_document(key, key_id);

        Ok(new_len)
    }

    /// Helper to append values to array at path
    fn arrappend_at_path(doc: &mut JsonValue, path: &str, values: &[JsonValue]) -> Result<i64> {
        if path == "$" {
            if let JsonValue::Array(arr) = doc {
                arr.extend(values.iter().cloned());
                return Ok(arr.len() as i64);
            }
            return Err(KvError::WrongType);
        }

        let parts: Vec<&str> = path.trim_start_matches("$.").split('.').collect();
        let mut current = doc;

        for (i, part) in parts.iter().enumerate() {
            let is_last = i == parts.len() - 1;

            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(field_name)
                        .ok_or(KvError::NotFound)?;
                }

                let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
                current = arr.get_mut(index).ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::arrappend_at_path(current, "$", values);
                }
            } else {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(*part)
                    .ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::arrappend_at_path(current, "$", values);
                }
            }
        }

        Err(KvError::NotFound)
    }

    /// JSON.ARRINDEX key path value [start [stop]] - find index of value in array
    /// Returns the index of the first occurrence, or -1 if not found
    pub fn json_arrindex(
        &self,
        key: &str,
        path: &str,
        value: &str,
        start: Option<i64>,
        stop: Option<i64>,
    ) -> Result<i64> {
        let search_value: JsonValue = serde_json::from_str(value)
            .map_err(|_| KvError::SyntaxError)?;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;


        let normalized = Self::normalize_json_path(path);

        if normalized == "$" {
            if let JsonValue::Array(arr) = &doc {
                return Ok(Self::find_in_array(arr, &search_value, start, stop));
            }
            return Err(KvError::WrongType);
        }

        let json_path = Self::parse_json_path(&normalized)?;
        let results = json_path.query(&doc);

        if results.is_empty() {
            return Err(KvError::NotFound);
        }

        if let Some(first) = results.iter().next() {
            if let JsonValue::Array(arr) = first {
                return Ok(Self::find_in_array(arr, &search_value, start, stop));
            }
            return Err(KvError::WrongType);
        }

        Err(KvError::NotFound)
    }

    /// Helper to find value in array with start/stop bounds
    fn find_in_array(arr: &[JsonValue], value: &JsonValue, start: Option<i64>, stop: Option<i64>) -> i64 {
        let len = arr.len() as i64;
        if len == 0 {
            return -1;
        }

        // Normalize start index (negative means from end)
        let start_idx = match start {
            Some(s) if s < 0 => (len + s).max(0) as usize,
            Some(s) => s.min(len) as usize,
            None => 0,
        };

        // Normalize stop index (exclusive, 0 or negative means to end)
        let stop_idx = match stop {
            Some(s) if s <= 0 => len as usize,
            Some(s) => s.min(len) as usize,
            None => len as usize,
        };

        if start_idx >= stop_idx || start_idx >= arr.len() {
            return -1;
        }

        for (i, item) in arr[start_idx..stop_idx].iter().enumerate() {
            if item == value {
                return (start_idx + i) as i64;
            }
        }

        -1
    }

    /// JSON.ARRINSERT key path index value [value ...] - insert values at index
    /// Returns the new length of the array
    pub fn json_arrinsert(&self, key: &str, path: &str, index: i64, values: &[&str]) -> Result<i64> {
        if values.is_empty() {
            return Err(KvError::SyntaxError);
        }

        // Parse all values as JSON first
        let parsed_values: Vec<JsonValue> = values
            .iter()
            .map(|v| serde_json::from_str(v).map_err(|_| KvError::SyntaxError))
            .collect::<Result<Vec<_>>>()?;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = Self::normalize_json_path(path);
        let new_len = Self::arrinsert_at_path(&mut doc, &normalized, index, &parsed_values)?;

        let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
        conn.execute(
            "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
            params![updated_bytes, key_id],
        )?;

        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release connection and auto-index for FTS
        drop(conn);
        let _ = self.ft_index_document(key, key_id);

        Ok(new_len)
    }

    /// Helper to insert values at index in array
    fn arrinsert_at_path(doc: &mut JsonValue, path: &str, index: i64, values: &[JsonValue]) -> Result<i64> {
        if path == "$" {
            if let JsonValue::Array(arr) = doc {
                let len = arr.len() as i64;
                // Normalize index (negative means from end, -1 = before last element)
                let insert_idx = if index < 0 {
                    (len + index).max(0) as usize
                } else {
                    index.min(len) as usize
                };

                // Insert in reverse order to maintain order
                for (i, val) in values.iter().enumerate() {
                    arr.insert(insert_idx + i, val.clone());
                }
                return Ok(arr.len() as i64);
            }
            return Err(KvError::WrongType);
        }

        let parts: Vec<&str> = path.trim_start_matches("$.").split('.').collect();
        let mut current = doc;

        for (i, part) in parts.iter().enumerate() {
            let is_last = i == parts.len() - 1;

            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let arr_index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(field_name)
                        .ok_or(KvError::NotFound)?;
                }

                let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
                current = arr.get_mut(arr_index).ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::arrinsert_at_path(current, "$", index, values);
                }
            } else {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(*part)
                    .ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::arrinsert_at_path(current, "$", index, values);
                }
            }
        }

        Err(KvError::NotFound)
    }

    /// JSON.ARRLEN key [path] - get array length
    /// Returns the array length, or None if key/path doesn't exist
    pub fn json_arrlen(&self, key: &str, path: Option<&str>) -> Result<Option<i64>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Ok(None),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;


        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());

        if normalized == "$" {
            if let JsonValue::Array(arr) = &doc {
                return Ok(Some(arr.len() as i64));
            }
            return Err(KvError::WrongType);
        }

        let json_path = Self::parse_json_path(&normalized)?;
        let results = json_path.query(&doc);

        if results.is_empty() {
            return Ok(None);
        }

        if let Some(first) = results.iter().next() {
            if let JsonValue::Array(arr) = first {
                return Ok(Some(arr.len() as i64));
            }
            return Err(KvError::WrongType);
        }

        Ok(None)
    }

    /// JSON.ARRPOP key [path [index]] - pop element from array
    /// Returns the popped element as JSON string, or None if empty/not found
    pub fn json_arrpop(&self, key: &str, path: Option<&str>, index: Option<i64>) -> Result<Option<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());
        let pop_idx = index.unwrap_or(-1); // Default to last element

        let popped = Self::arrpop_at_path(&mut doc, &normalized, pop_idx)?;

        if popped.is_some() {
            let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
            conn.execute(
                "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
                params![updated_bytes, key_id],
            )?;

            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;

            // Release connection and auto-index for FTS
            drop(conn);
            let _ = self.ft_index_document(key, key_id);
        }

        Ok(popped)
    }

    /// Helper to pop element from array at path
    fn arrpop_at_path(doc: &mut JsonValue, path: &str, index: i64) -> Result<Option<String>> {
        if path == "$" {
            if let JsonValue::Array(arr) = doc {
                if arr.is_empty() {
                    return Ok(None);
                }
                let len = arr.len() as i64;
                // Normalize index (negative means from end)
                let pop_idx = if index < 0 {
                    (len + index).max(0) as usize
                } else {
                    index.min(len - 1) as usize
                };

                if pop_idx >= arr.len() {
                    return Ok(None);
                }

                let removed = arr.remove(pop_idx);
                return Ok(Some(serde_json::to_string(&removed).unwrap_or_default()));
            }
            return Err(KvError::WrongType);
        }

        let parts: Vec<&str> = path.trim_start_matches("$.").split('.').collect();
        let mut current = doc;

        for (i, part) in parts.iter().enumerate() {
            let is_last = i == parts.len() - 1;

            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let arr_index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(field_name)
                        .ok_or(KvError::NotFound)?;
                }

                let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
                current = arr.get_mut(arr_index).ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::arrpop_at_path(current, "$", index);
                }
            } else {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(*part)
                    .ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::arrpop_at_path(current, "$", index);
                }
            }
        }

        Err(KvError::NotFound)
    }

    /// JSON.ARRTRIM key path start stop - trim array to [start, stop] range (inclusive)
    /// Returns the new length of the array
    pub fn json_arrtrim(&self, key: &str, path: &str, start: i64, stop: i64) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Err(KvError::NotFound),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let mut doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;

        let normalized = Self::normalize_json_path(path);
        let new_len = Self::arrtrim_at_path(&mut doc, &normalized, start, stop)?;

        let updated_bytes = serde_json::to_vec(&doc).map_err(|_| KvError::SyntaxError)?;
        conn.execute(
            "UPDATE json_docs SET value = ?1 WHERE key_id = ?2",
            params![updated_bytes, key_id],
        )?;

        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release connection and auto-index for FTS
        drop(conn);
        let _ = self.ft_index_document(key, key_id);

        Ok(new_len)
    }

    /// Helper to trim array at path
    fn arrtrim_at_path(doc: &mut JsonValue, path: &str, start: i64, stop: i64) -> Result<i64> {
        if path == "$" {
            if let JsonValue::Array(arr) = doc {
                let len = arr.len() as i64;
                if len == 0 {
                    return Ok(0);
                }

                // Normalize indices (negative means from end)
                let start_idx = if start < 0 {
                    (len + start).max(0) as usize
                } else {
                    start.min(len) as usize
                };

                let stop_idx = if stop < 0 {
                    (len + stop + 1).max(0) as usize
                } else {
                    (stop + 1).min(len) as usize
                };

                // If start > stop or out of bounds, empty the array
                if start_idx >= stop_idx || start_idx >= arr.len() {
                    arr.clear();
                    return Ok(0);
                }

                // Keep only elements in range [start_idx, stop_idx)
                let kept: Vec<JsonValue> = arr.drain(start_idx..stop_idx).collect();
                arr.clear();
                arr.extend(kept);

                return Ok(arr.len() as i64);
            }
            return Err(KvError::WrongType);
        }

        let parts: Vec<&str> = path.trim_start_matches("$.").split('.').collect();
        let mut current = doc;

        for (i, part) in parts.iter().enumerate() {
            let is_last = i == parts.len() - 1;

            if let Some(bracket_pos) = part.find('[') {
                let field_name = &part[..bracket_pos];
                let index_str = &part[bracket_pos + 1..part.len() - 1];
                let arr_index: usize = index_str.parse().map_err(|_| KvError::SyntaxError)?;

                if !field_name.is_empty() {
                    current = current
                        .as_object_mut()
                        .ok_or(KvError::WrongType)?
                        .get_mut(field_name)
                        .ok_or(KvError::NotFound)?;
                }

                let arr = current.as_array_mut().ok_or(KvError::WrongType)?;
                current = arr.get_mut(arr_index).ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::arrtrim_at_path(current, "$", start, stop);
                }
            } else {
                current = current
                    .as_object_mut()
                    .ok_or(KvError::WrongType)?
                    .get_mut(*part)
                    .ok_or(KvError::NotFound)?;

                if is_last {
                    return Self::arrtrim_at_path(current, "$", start, stop);
                }
            }
        }

        Err(KvError::NotFound)
    }

    /// JSON.OBJKEYS key [path] - get all keys of a JSON object
    /// Returns a list of keys, or None if key/path doesn't exist
    pub fn json_objkeys(&self, key: &str, path: Option<&str>) -> Result<Option<Vec<String>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Ok(None),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;


        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());

        if normalized == "$" {
            if let JsonValue::Object(obj) = &doc {
                return Ok(Some(obj.keys().cloned().collect()));
            }
            return Err(KvError::WrongType);
        }

        let json_path = Self::parse_json_path(&normalized)?;
        let results = json_path.query(&doc);

        if results.is_empty() {
            return Ok(None);
        }

        if let Some(first) = results.iter().next() {
            if let JsonValue::Object(obj) = first {
                return Ok(Some(obj.keys().cloned().collect()));
            }
            return Err(KvError::WrongType);
        }

        Ok(None)
    }

    /// JSON.OBJLEN key [path] - get the number of keys in a JSON object
    /// Returns the count, or None if key/path doesn't exist
    pub fn json_objlen(&self, key: &str, path: Option<&str>) -> Result<Option<i64>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_json_key_id(&conn, key)? {
            Some(kid) => kid,
            None => return Ok(None),
        };

        let doc_bytes: Vec<u8> = conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(KvError::NotFound)?;

        let doc: JsonValue = serde_json::from_slice(&doc_bytes)
            .map_err(|_| KvError::SyntaxError)?;


        let normalized = path.map(Self::normalize_json_path).unwrap_or_else(|| "$".to_string());

        if normalized == "$" {
            if let JsonValue::Object(obj) = &doc {
                return Ok(Some(obj.len() as i64));
            }
            return Err(KvError::WrongType);
        }

        let json_path = Self::parse_json_path(&normalized)?;
        let results = json_path.query(&doc);

        if results.is_empty() {
            return Ok(None);
        }

        if let Some(first) = results.iter().next() {
            if let JsonValue::Object(obj) = first {
                return Ok(Some(obj.len() as i64));
            }
            return Err(KvError::WrongType);
        }

        Ok(None)
    }

    /// HSET key field value [field value ...] - set hash field(s), returns number of new fields
    pub fn hset(&self, key: &str, pairs: &[(&str, &[u8])]) -> Result<i64> {
        if pairs.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_hash_key(&conn, key)?;

        // Batch optimization: count existing fields first, then batch insert
        // This reduces 2n queries to 2 queries for n fields

        // Build IN clause for existing field count
        let placeholders: Vec<String> = (0..pairs.len()).map(|i| format!("?{}", i + 2)).collect();
        let in_clause = placeholders.join(", ");

        let count_sql = format!(
            "SELECT COUNT(*) FROM hashes WHERE key_id = ?1 AND field IN ({})",
            in_clause
        );

        // Build params: [key_id, field1, field2, ...]
        let mut count_params: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(pairs.len() + 1);
        count_params.push(Box::new(key_id));
        for (field, _) in pairs {
            count_params.push(Box::new(field.to_string()));
        }
        let count_refs: Vec<&dyn rusqlite::ToSql> = count_params.iter().map(|b| b.as_ref()).collect();

        let existing_count: i64 = conn
            .query_row(&count_sql, count_refs.as_slice(), |row| row.get(0))
            .unwrap_or(0);

        // Batch insert/update all fields using prepared statement
        {
            let mut stmt = conn.prepare_cached(
                "INSERT INTO hashes (key_id, field, value) VALUES (?1, ?2, ?3)
                 ON CONFLICT(key_id, field) DO UPDATE SET value = excluded.value",
            )?;

            for (field, value) in pairs {
                stmt.execute(params![key_id, field, value])?;
            }
        } // stmt dropped here

        let new_fields = pairs.len() as i64 - existing_count;

        // Update key timestamp and version
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release connection before auto-indexing and history recording
        drop(conn);

        // Auto-index into FTS5 tables for any matching indexes
        let _ = self.ft_index_document(key, key_id);

        // Record history for HSET operation
        let _ = self.record_history(self.selected_db, key, "HSET", None);


        Ok(new_fields)
    }

    /// HGET key field - get hash field value
    pub fn hget(&self, key: &str, field: &str) -> Result<Option<Vec<u8>>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };


        let result: std::result::Result<Vec<u8>, _> = conn.query_row(
            "SELECT value FROM hashes WHERE key_id = ?1 AND field = ?2",
            params![key_id, field],
            |row| row.get(0),
        );

        match result {
            Ok(value) => Ok(Some(value)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// HMGET key field [field ...] - get multiple hash field values (batch optimized)
    pub fn hmget(&self, key: &str, fields: &[&str]) -> Result<Vec<Option<Vec<u8>>>> {
        if fields.is_empty() {
            return Ok(Vec::new());
        }

        // Batch optimization: single query with IN clause instead of per-field queries
        let placeholders: Vec<String> = (0..fields.len()).map(|i| format!("?{}", i + 2)).collect();
        let in_clause = placeholders.join(", ");

        let sql = format!(
            "SELECT field, value FROM hashes WHERE key_id = ?1 AND field IN ({})",
            in_clause
        );

        // Use write connection (read pool optimization deferred for HMGET due to complexity)
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![None; fields.len()]),
        };


        // Build params: [key_id, field1, field2, ...]
        let mut params_vec: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(fields.len() + 1);
        params_vec.push(Box::new(key_id));
        for field in fields {
            params_vec.push(Box::new(field.to_string()));
        }
        let params_refs: Vec<&dyn rusqlite::ToSql> = params_vec.iter().map(|b| b.as_ref()).collect();

        // Execute query and collect results into a map
        let mut results_map: std::collections::HashMap<String, Vec<u8>> =
            std::collections::HashMap::new();

        if let Ok(mut stmt) = conn.prepare(&sql) {
            if let Ok(rows) = stmt.query_map(params_refs.as_slice(), |row| {
                let field: String = row.get(0)?;
                let value: Vec<u8> = row.get(1)?;
                Ok((field, value))
            }) {
                for row_result in rows {
                    if let Ok((field, value)) = row_result {
                        results_map.insert(field, value);
                    }
                }
            }
        }

        // Build result in original field order
        let results: Vec<Option<Vec<u8>>> = fields
            .iter()
            .map(|field| results_map.remove(*field))
            .collect();

        Ok(results)
    }

    /// HGETALL key - get all field-value pairs
    pub fn hgetall(&self, key: &str) -> Result<Vec<(String, Vec<u8>)>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(Vec::new()),
        };


        let mut stmt = conn.prepare("SELECT field, value FROM hashes WHERE key_id = ?1")?;
        let rows = stmt.query_map(params![key_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }

        Ok(results)
    }

    /// HDEL key field [field ...] - delete hash fields, returns count deleted
    pub fn hdel(&self, key: &str, fields: &[&str]) -> Result<i64> {
        if fields.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let placeholders: String = (0..fields.len())
            .map(|i| format!("?{}", i + 2))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "DELETE FROM hashes WHERE key_id = ?1 AND field IN ({})",
            placeholders
        );

        let mut stmt = conn.prepare(&sql)?;

        let mut params_vec: Vec<&dyn rusqlite::ToSql> = vec![&key_id];
        for field in fields {
            params_vec.push(field);
        }

        let count = stmt.execute(params_vec.as_slice())?;

        // Check if hash is now empty and delete key if so
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM hashes WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if remaining == 0 {
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
        }

        Ok(count as i64)
    }

    /// HEXISTS key field - check if field exists in hash
    pub fn hexists(&self, key: &str, field: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(false),
        };

        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM hashes WHERE key_id = ?1 AND field = ?2",
                params![key_id, field],
                |_| Ok(true),
            )
            .unwrap_or(false);

        Ok(exists)
    }

    /// HKEYS key - get all field names
    pub fn hkeys(&self, key: &str) -> Result<Vec<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(Vec::new()),
        };

        let mut stmt = conn.prepare("SELECT field FROM hashes WHERE key_id = ?1")?;
        let rows = stmt.query_map(params![key_id], |row| row.get(0))?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }

        Ok(results)
    }

    /// HVALS key - get all values
    pub fn hvals(&self, key: &str) -> Result<Vec<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(Vec::new()),
        };

        let mut stmt = conn.prepare("SELECT value FROM hashes WHERE key_id = ?1")?;
        let rows = stmt.query_map(params![key_id], |row| row.get(0))?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }

        Ok(results)
    }

    /// HLEN key - get number of fields in hash
    pub fn hlen(&self, key: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM hashes WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        Ok(count)
    }

    /// HINCRBY key field increment - increment hash field by integer
    pub fn hincrby(&self, key: &str, field: &str, increment: i64) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_hash_key(&conn, key)?;

        // Get current value
        let result: std::result::Result<Vec<u8>, _> = conn.query_row(
            "SELECT value FROM hashes WHERE key_id = ?1 AND field = ?2",
            params![key_id, field],
            |row| row.get(0),
        );

        let current_val: i64 = match result {
            Ok(value) => {
                let s = std::str::from_utf8(&value).map_err(|_| KvError::NotInteger)?;
                s.parse().map_err(|_| KvError::NotInteger)?
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => 0,
            Err(e) => return Err(e.into()),
        };

        let new_val = current_val + increment;
        let new_val_bytes = new_val.to_string().into_bytes();

        // Upsert field
        conn.execute(
            "INSERT INTO hashes (key_id, field, value) VALUES (?1, ?2, ?3)
             ON CONFLICT(key_id, field) DO UPDATE SET value = excluded.value",
            params![key_id, field, new_val_bytes],
        )?;

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(new_val)
    }

    /// HINCRBYFLOAT key field increment - increment hash field by float
    pub fn hincrbyfloat(&self, key: &str, field: &str, increment: f64) -> Result<String> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_hash_key(&conn, key)?;

        // Get current value
        let result: std::result::Result<Vec<u8>, _> = conn.query_row(
            "SELECT value FROM hashes WHERE key_id = ?1 AND field = ?2",
            params![key_id, field],
            |row| row.get(0),
        );

        let current_val: f64 = match result {
            Ok(value) => {
                let s = std::str::from_utf8(&value).map_err(|_| KvError::NotFloat)?;
                s.parse().map_err(|_| KvError::NotFloat)?
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => 0.0,
            Err(e) => return Err(e.into()),
        };

        let new_val = current_val + increment;

        // Format like Redis
        let formatted = if new_val.fract() == 0.0 {
            format!("{:.0}", new_val)
        } else {
            let s = format!("{}", new_val);
            s.trim_end_matches('0').trim_end_matches('.').to_string()
        };

        let new_val_bytes = formatted.as_bytes();

        // Upsert field
        conn.execute(
            "INSERT INTO hashes (key_id, field, value) VALUES (?1, ?2, ?3)
             ON CONFLICT(key_id, field) DO UPDATE SET value = excluded.value",
            params![key_id, field, new_val_bytes],
        )?;

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(formatted)
    }

    /// HSETNX key field value - set field only if it doesn't exist
    pub fn hsetnx(&self, key: &str, field: &str, value: &[u8]) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_hash_key(&conn, key)?;

        // Check if field exists
        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM hashes WHERE key_id = ?1 AND field = ?2",
                params![key_id, field],
                |_| Ok(true),
            )
            .unwrap_or(false);

        if exists {
            return Ok(false);
        }

        // Insert field
        conn.execute(
            "INSERT INTO hashes (key_id, field, value) VALUES (?1, ?2, ?3)",
            params![key_id, field, value],
        )?;

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(true)
    }

    // --- Session 7: List Operations ---

    /// Gap size for list positioning (allows efficient inserts without reindexing)
    const LIST_GAP: i64 = 1_000_000;

    /// Threshold for triggering rebalance (90% of i64 range)
    const LIST_POS_MIN_THRESHOLD: i64 = i64::MIN / 10 * 9; // -8_301_034_833_169_298_227
    const LIST_POS_MAX_THRESHOLD: i64 = i64::MAX / 10 * 9; // 8_301_034_833_169_298_227

    /// Rebalance list positions to prevent overflow
    /// Reassigns all positions starting from 0 with fresh gaps
    fn rebalance_list(&self, conn: &Connection, key_id: i64) -> Result<()> {
        // Get all values in order
        let mut stmt =
            conn.prepare("SELECT pos, value FROM lists WHERE key_id = ?1 ORDER BY pos ASC")?;
        let rows = stmt.query_map(params![key_id], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?;

        let items: Vec<(i64, Vec<u8>)> = rows.filter_map(|r| r.ok()).collect();

        if items.is_empty() {
            return Ok(());
        }

        // Delete all existing entries
        conn.execute("DELETE FROM lists WHERE key_id = ?1", params![key_id])?;

        // Reinsert with fresh positions starting from LIST_GAP
        for (i, (_, value)) in items.iter().enumerate() {
            let new_pos = ((i as i64) + 1) * Self::LIST_GAP;
            conn.execute(
                "INSERT INTO lists (key_id, pos, value) VALUES (?1, ?2, ?3)",
                params![key_id, new_pos, value],
            )?;
        }

        Ok(())
    }

    /// Helper to get or create a list key, returns key_id
    fn get_or_create_list_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let existing: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match existing {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Expired - delete and create new
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        return self.create_list_key(conn, key);
                    }
                }
                // Check type
                if key_type != KeyType::List as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(key_id)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => self.create_list_key(conn, key),
            Err(e) => Err(e.into()),
        }
    }

    fn create_list_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        conn.execute(
            "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1)",
            params![db, key, KeyType::List as i32, now],
        )?;

        Ok(conn.last_insert_rowid())
    }

    /// Helper to get list key_id if it exists and is not expired
    fn get_list_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        return Ok(None);
                    }
                }
                // Check type
                if key_type != KeyType::List as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// LPUSH key element [element ...] - prepend elements to list, returns length
    pub fn lpush(&self, key: &str, values: &[&[u8]]) -> Result<i64> {
        if values.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_list_key(&conn, key)?;

        // Get current min position (or start at LIST_GAP if empty)
        let mut min_pos: i64 = conn
            .query_row(
                "SELECT MIN(pos) FROM lists WHERE key_id = ?1",
                params![key_id],
                |row| row.get::<_, Option<i64>>(0),
            )
            .unwrap_or(None)
            .unwrap_or(Self::LIST_GAP);

        // Check if we would overflow - rebalance if needed
        let new_min = min_pos.saturating_sub((values.len() as i64) * Self::LIST_GAP);
        if new_min < Self::LIST_POS_MIN_THRESHOLD {
            self.rebalance_list(&conn, key_id)?;
            // Get fresh min position after rebalance
            min_pos = conn
                .query_row(
                    "SELECT MIN(pos) FROM lists WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .unwrap_or(None)
                .unwrap_or(Self::LIST_GAP);
        }

        // Insert values in reverse order (so first value ends up at head)
        for (i, value) in values.iter().enumerate() {
            let pos = min_pos - ((i as i64 + 1) * Self::LIST_GAP);
            conn.execute(
                "INSERT INTO lists (key_id, pos, value) VALUES (?1, ?2, ?3)",
                params![key_id, pos, value],
            )?;
        }

        // Get and return new length
        let length: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release lock before async notification
        drop(conn);

        // Record history for LPUSH operation
        let _ = self.record_history(self.selected_db, key, "LPUSH", None);

        // Notify waiting readers in server mode
        if self.is_server_mode() {
            let key = key.to_string();
            let db = self.clone();
            tokio::spawn(async move {
                let _ = db.notify_key(&key).await;
            });
        }


        Ok(length)
    }

    /// RPUSH key element [element ...] - append elements to list, returns length
    pub fn rpush(&self, key: &str, values: &[&[u8]]) -> Result<i64> {
        if values.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_list_key(&conn, key)?;

        // Get current max position (or start at 0 if empty)
        let mut max_pos: i64 = conn
            .query_row(
                "SELECT MAX(pos) FROM lists WHERE key_id = ?1",
                params![key_id],
                |row| row.get::<_, Option<i64>>(0),
            )
            .unwrap_or(None)
            .unwrap_or(0);

        // Check if we would overflow - rebalance if needed
        let new_max = max_pos.saturating_add((values.len() as i64) * Self::LIST_GAP);
        if new_max > Self::LIST_POS_MAX_THRESHOLD {
            self.rebalance_list(&conn, key_id)?;
            // Get fresh max position after rebalance
            max_pos = conn
                .query_row(
                    "SELECT MAX(pos) FROM lists WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .unwrap_or(None)
                .unwrap_or(0);
        }

        // Insert values in order
        for (i, value) in values.iter().enumerate() {
            let pos = max_pos + ((i as i64 + 1) * Self::LIST_GAP);
            conn.execute(
                "INSERT INTO lists (key_id, pos, value) VALUES (?1, ?2, ?3)",
                params![key_id, pos, value],
            )?;
        }

        // Get and return new length
        let length: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release lock before async notification
        drop(conn);

        // Record history for RPUSH operation
        let _ = self.record_history(self.selected_db, key, "RPUSH", None);

        // Notify waiting readers in server mode
        if self.is_server_mode() {
            let key = key.to_string();
            let db = self.clone();
            tokio::spawn(async move {
                let _ = db.notify_key(&key).await;
            });
        }


        Ok(length)
    }

    /// LPUSHX key element [element ...] - prepend elements only if list exists
    pub fn lpushx(&self, key: &str, values: &[&[u8]]) -> Result<i64> {
        if values.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Only proceed if list exists
        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        // Get current min position (or start at LIST_GAP if empty)
        let mut min_pos: i64 = conn
            .query_row(
                "SELECT MIN(pos) FROM lists WHERE key_id = ?1",
                params![key_id],
                |row| row.get::<_, Option<i64>>(0),
            )
            .unwrap_or(None)
            .unwrap_or(Self::LIST_GAP);

        // Check if we would overflow - rebalance if needed
        let new_min = min_pos.saturating_sub((values.len() as i64) * Self::LIST_GAP);
        if new_min < Self::LIST_POS_MIN_THRESHOLD {
            self.rebalance_list(&conn, key_id)?;
            min_pos = conn
                .query_row(
                    "SELECT MIN(pos) FROM lists WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .unwrap_or(None)
                .unwrap_or(Self::LIST_GAP);
        }

        // Insert values in reverse order
        for (i, value) in values.iter().enumerate() {
            let pos = min_pos - ((i as i64 + 1) * Self::LIST_GAP);
            conn.execute(
                "INSERT INTO lists (key_id, pos, value) VALUES (?1, ?2, ?3)",
                params![key_id, pos, value],
            )?;
        }

        // Get and return new length
        let length: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        drop(conn);
        let _ = self.record_history(self.selected_db, key, "LPUSHX", None);

        if self.is_server_mode() {
            let key = key.to_string();
            let db = self.clone();
            tokio::spawn(async move {
                let _ = db.notify_key(&key).await;
            });
        }

        Ok(length)
    }

    /// RPUSHX key element [element ...] - append elements only if list exists
    pub fn rpushx(&self, key: &str, values: &[&[u8]]) -> Result<i64> {
        if values.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Only proceed if list exists
        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        // Get current max position (or start at 0 if empty)
        let mut max_pos: i64 = conn
            .query_row(
                "SELECT MAX(pos) FROM lists WHERE key_id = ?1",
                params![key_id],
                |row| row.get::<_, Option<i64>>(0),
            )
            .unwrap_or(None)
            .unwrap_or(0);

        // Check if we would overflow - rebalance if needed
        let new_max = max_pos.saturating_add((values.len() as i64) * Self::LIST_GAP);
        if new_max > Self::LIST_POS_MAX_THRESHOLD {
            self.rebalance_list(&conn, key_id)?;
            max_pos = conn
                .query_row(
                    "SELECT MAX(pos) FROM lists WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .unwrap_or(None)
                .unwrap_or(0);
        }

        // Insert values in order
        for (i, value) in values.iter().enumerate() {
            let pos = max_pos + ((i as i64 + 1) * Self::LIST_GAP);
            conn.execute(
                "INSERT INTO lists (key_id, pos, value) VALUES (?1, ?2, ?3)",
                params![key_id, pos, value],
            )?;
        }

        // Get and return new length
        let length: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        drop(conn);
        let _ = self.record_history(self.selected_db, key, "RPUSHX", None);

        if self.is_server_mode() {
            let key = key.to_string();
            let db = self.clone();
            tokio::spawn(async move {
                let _ = db.notify_key(&key).await;
            });
        }

        Ok(length)
    }

    /// LPOS key element [RANK rank] [COUNT count] [MAXLEN maxlen]
    /// Find position of element in list. Returns first matching index, or None if not found.
    pub fn lpos(
        &self,
        key: &str,
        element: &[u8],
        rank: Option<i64>,
        count: Option<usize>,
        maxlen: Option<usize>,
    ) -> Result<Vec<i64>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let rank = rank.unwrap_or(1);
        let count = count.unwrap_or(1);

        // Determine scan direction and starting point
        let (order, skip_count) = if rank > 0 {
            ("ASC", (rank - 1) as usize)
        } else {
            ("DESC", (-rank - 1) as usize)
        };

        // Build query with optional maxlen limit
        let sql = if let Some(max) = maxlen {
            format!(
                "SELECT pos, value, (ROW_NUMBER() OVER (ORDER BY pos {})) - 1 as idx
                 FROM lists WHERE key_id = ?1 ORDER BY pos {} LIMIT ?2",
                order, order
            )
        } else {
            format!(
                "SELECT pos, value, (ROW_NUMBER() OVER (ORDER BY pos {})) - 1 as idx
                 FROM lists WHERE key_id = ?1 ORDER BY pos {}",
                order, order
            )
        };

        let process_rows = |stmt: &mut rusqlite::Statement| -> Result<Vec<i64>> {
            let mut rows = if let Some(max) = maxlen {
                stmt.query(params![key_id, max as i64])?
            } else {
                stmt.query(params![key_id])?
            };

            let mut results = Vec::new();
            let mut found = 0;
            let mut skipped = 0;

            while let Some(row) = rows.next()? {
                let value: Vec<u8> = row.get(1)?;
                let idx: i64 = row.get(2)?;

                if value == element {
                    if skipped < skip_count {
                        skipped += 1;
                    } else {
                        // For negative rank, we need the absolute index from the start
                        let actual_idx = if rank < 0 {
                            // We scanned from end, but idx is the offset from end
                            // Need to get actual count and compute
                            idx
                        } else {
                            idx
                        };
                        results.push(actual_idx);
                        found += 1;
                        // count == 0 means return ALL matches (Redis behavior)
                        if count > 0 && found >= count {
                            break;
                        }
                    }
                }
            }
            Ok(results)
        };

        let mut stmt = conn.prepare(&sql)?;
        let indices = process_rows(&mut stmt)?;

        // If we scanned from end (negative rank), we need to convert indices
        if rank < 0 && !indices.is_empty() {
            let total: i64 = conn.query_row(
                "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )?;
            return Ok(indices.into_iter().map(|i| total - 1 - i).collect());
        }

        Ok(indices)
    }

    /// LMOVE source destination LEFT|RIGHT LEFT|RIGHT
    /// Atomically pop from source and push to destination
    pub fn lmove(
        &self,
        source: &str,
        destination: &str,
        wherefrom: ListDirection,
        whereto: ListDirection,
    ) -> Result<Option<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get source key_id
        let src_key_id = match self.get_list_key_id(&conn, source)? {
            Some(id) => id,
            None => return Ok(None),
        };

        // Pop element from source
        let element = match wherefrom {
            ListDirection::Left => {
                // Get leftmost element
                let result: std::result::Result<(i64, Vec<u8>), _> = conn.query_row(
                    "SELECT pos, value FROM lists WHERE key_id = ?1 ORDER BY pos ASC LIMIT 1",
                    params![src_key_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                );
                match result {
                    Ok((pos, value)) => {
                        conn.execute(
                            "DELETE FROM lists WHERE key_id = ?1 AND pos = ?2",
                            params![src_key_id, pos],
                        )?;
                        Some(value)
                    }
                    Err(rusqlite::Error::QueryReturnedNoRows) => None,
                    Err(e) => return Err(e.into()),
                }
            }
            ListDirection::Right => {
                // Get rightmost element
                let result: std::result::Result<(i64, Vec<u8>), _> = conn.query_row(
                    "SELECT pos, value FROM lists WHERE key_id = ?1 ORDER BY pos DESC LIMIT 1",
                    params![src_key_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                );
                match result {
                    Ok((pos, value)) => {
                        conn.execute(
                            "DELETE FROM lists WHERE key_id = ?1 AND pos = ?2",
                            params![src_key_id, pos],
                        )?;
                        Some(value)
                    }
                    Err(rusqlite::Error::QueryReturnedNoRows) => None,
                    Err(e) => return Err(e.into()),
                }
            }
        };

        let element = match element {
            Some(e) => e,
            None => return Ok(None),
        };

        // Check if source is now empty and delete key if so
        let src_count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![src_key_id],
            |row| row.get(0),
        )?;
        if src_count == 0 {
            conn.execute("DELETE FROM keys WHERE id = ?1", params![src_key_id])?;
        } else {
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, src_key_id],
            )?;
        }

        // Get or create destination key
        // Release and reacquire lock to avoid deadlock
        let dest_key_id = if source == destination && src_count > 0 {
            drop(conn); // Must drop before reacquiring below
            src_key_id
        } else {
            // Need to release conn for get_or_create_list_key
            drop(conn);
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            self.get_or_create_list_key(&conn, destination)?
        };

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Push to destination
        match whereto {
            ListDirection::Left => {
                let min_pos: i64 = conn
                    .query_row(
                        "SELECT MIN(pos) FROM lists WHERE key_id = ?1",
                        params![dest_key_id],
                        |row| row.get::<_, Option<i64>>(0),
                    )
                    .unwrap_or(None)
                    .unwrap_or(Self::LIST_GAP);
                let pos = min_pos - Self::LIST_GAP;
                conn.execute(
                    "INSERT INTO lists (key_id, pos, value) VALUES (?1, ?2, ?3)",
                    params![dest_key_id, pos, element],
                )?;
            }
            ListDirection::Right => {
                let max_pos: i64 = conn
                    .query_row(
                        "SELECT MAX(pos) FROM lists WHERE key_id = ?1",
                        params![dest_key_id],
                        |row| row.get::<_, Option<i64>>(0),
                    )
                    .unwrap_or(None)
                    .unwrap_or(0);
                let pos = max_pos + Self::LIST_GAP;
                conn.execute(
                    "INSERT INTO lists (key_id, pos, value) VALUES (?1, ?2, ?3)",
                    params![dest_key_id, pos, element],
                )?;
            }
        }

        // Update destination timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, dest_key_id],
        )?;

        drop(conn);
        let _ = self.record_history(self.selected_db, source, "LMOVE", None);
        let _ = self.record_history(self.selected_db, destination, "LMOVE", None);

        Ok(Some(element))
    }

    /// LPOP key [count] - remove and return elements from head
    pub fn lpop(&self, key: &str, count: Option<usize>) -> Result<Vec<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };


        let count = count.unwrap_or(1);

        // Get elements from head (lowest positions)
        let mut stmt = conn
            .prepare("SELECT pos, value FROM lists WHERE key_id = ?1 ORDER BY pos ASC LIMIT ?2")?;
        let rows = stmt.query_map(params![key_id, count as i64], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?;

        let mut results = Vec::new();
        let mut positions = Vec::new();
        for row in rows {
            let (pos, value) = row?;
            positions.push(pos);
            results.push(value);
        }

        // Delete popped elements
        for pos in &positions {
            conn.execute(
                "DELETE FROM lists WHERE key_id = ?1 AND pos = ?2",
                params![key_id, pos],
            )?;
        }

        // Clean up empty list
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if remaining == 0 {
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
        } else {
            // Update timestamp
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(results)
    }

    /// RPOP key [count] - remove and return elements from tail
    pub fn rpop(&self, key: &str, count: Option<usize>) -> Result<Vec<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };


        let count = count.unwrap_or(1);

        // Get elements from tail (highest positions)
        let mut stmt = conn
            .prepare("SELECT pos, value FROM lists WHERE key_id = ?1 ORDER BY pos DESC LIMIT ?2")?;
        let rows = stmt.query_map(params![key_id, count as i64], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?;

        let mut results = Vec::new();
        let mut positions = Vec::new();
        for row in rows {
            let (pos, value) = row?;
            positions.push(pos);
            results.push(value);
        }

        // Delete popped elements
        for pos in &positions {
            conn.execute(
                "DELETE FROM lists WHERE key_id = ?1 AND pos = ?2",
                params![key_id, pos],
            )?;
        }

        // Clean up empty list
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if remaining == 0 {
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
        } else {
            // Update timestamp
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(results)
    }

    /// LLEN key - get list length
    pub fn llen(&self, key: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        Ok(count)
    }

    /// LRANGE key start stop - get range of elements
    pub fn lrange(&self, key: &str, start: i64, stop: i64) -> Result<Vec<Vec<u8>>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };


        // Only query COUNT if we have negative indices (optimization)
        let len: i64 = if start < 0 || stop < 0 {
            conn.query_row(
                "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )?
        } else {
            // For positive indices, we can skip the COUNT and rely on LIMIT/OFFSET
            -1i64 // sentinel value indicating COUNT was not needed
        };

        // Convert negative indices to positive (only if len was queried)
        let (start, stop, needs_bounds) = if len >= 0 {
            if len == 0 {
                return Ok(vec![]);
            }

            let start = if start < 0 {
                (len + start).max(0)
            } else {
                start.min(len - 1)
            };

            let stop = if stop < 0 {
                (len + stop).max(0)
            } else {
                stop.min(len - 1)
            };

            (start, stop, true)
        } else {
            // For positive indices, don't apply bounds yet
            (start, stop, false)
        };

        // For positive indices, start > stop means empty range
        if start > stop {
            return Ok(vec![]);
        }

        let count = stop - start + 1;

        // Get elements by logical index (ordered by position)
        let mut stmt = conn.prepare(
            "SELECT value FROM lists WHERE key_id = ?1 ORDER BY pos ASC LIMIT ?2 OFFSET ?3",
        )?;
        let rows = stmt.query_map(params![key_id, count, start], |row| {
            row.get::<_, Vec<u8>>(0)
        })?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }

        Ok(results)
    }

    /// LINDEX key index - get element by index
    pub fn lindex(&self, key: &str, index: i64) -> Result<Option<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };


        // Only query list length if we have negative index (optimization)
        let index = if index < 0 {
            // Need to query length for negative index conversion
            let len: i64 = conn.query_row(
                "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )?;

            if len == 0 {
                return Ok(None);
            }

            len + index
        } else {
            // For non-negative indices, use as-is
            index
        };

        if index < 0 {
            return Ok(None);
        }

        // Get element at logical index
        let result: std::result::Result<Vec<u8>, _> = conn.query_row(
            "SELECT value FROM lists WHERE key_id = ?1 ORDER BY pos ASC LIMIT 1 OFFSET ?2",
            params![key_id, index],
            |row| row.get(0),
        );

        match result {
            Ok(value) => Ok(Some(value)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// LSET key index element - set element at index
    pub fn lset(&self, key: &str, index: i64, value: &[u8]) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Err(KvError::NoSuchKey),
        };

        // Get list length
        let len: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if len == 0 {
            return Err(KvError::OutOfRange);
        }

        // Convert negative index
        let index = if index < 0 { len + index } else { index };

        if index < 0 || index >= len {
            return Err(KvError::OutOfRange);
        }

        // Get position at logical index
        let pos: i64 = conn.query_row(
            "SELECT pos FROM lists WHERE key_id = ?1 ORDER BY pos ASC LIMIT 1 OFFSET ?2",
            params![key_id, index],
            |row| row.get(0),
        )?;

        // Update value
        conn.execute(
            "UPDATE lists SET value = ?1 WHERE key_id = ?2 AND pos = ?3",
            params![value, key_id, pos],
        )?;

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(())
    }

    /// LTRIM key start stop - trim list to specified range
    pub fn ltrim(&self, key: &str, start: i64, stop: i64) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(()), // Non-existent key is OK for LTRIM
        };

        // Get list length
        let len: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if len == 0 {
            return Ok(());
        }

        // Convert negative indices
        let start = if start < 0 {
            (len + start).max(0)
        } else {
            start
        };

        let stop = if stop < 0 {
            len + stop
        } else {
            stop.min(len - 1)
        };

        // If range is invalid or empty, delete all elements
        if start > stop || start >= len {
            conn.execute("DELETE FROM lists WHERE key_id = ?1", params![key_id])?;
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
            return Ok(());
        }

        // Get positions to keep
        let mut stmt = conn.prepare("SELECT pos FROM lists WHERE key_id = ?1 ORDER BY pos ASC")?;
        let rows = stmt.query_map(params![key_id], |row| row.get::<_, i64>(0))?;

        let positions: Vec<i64> = rows.filter_map(|r| r.ok()).collect();

        // Collect positions to delete (outside the keep range)
        let mut to_delete = Vec::new();
        for (i, &pos) in positions.iter().enumerate() {
            let idx = i as i64;
            if idx < start || idx > stop {
                to_delete.push(pos);
            }
        }

        // Delete positions outside range
        for pos in &to_delete {
            conn.execute(
                "DELETE FROM lists WHERE key_id = ?1 AND pos = ?2",
                params![key_id, pos],
            )?;
        }

        // Check if list is now empty
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if remaining == 0 {
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
        } else {
            // Update timestamp
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(())
    }

    /// LREM key count element - remove elements equal to element, returns count removed
    /// count > 0: remove first count occurrences from head to tail
    /// count < 0: remove first |count| occurrences from tail to head
    /// count = 0: remove all occurrences
    pub fn lrem(&self, key: &str, count: i64, element: &[u8]) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0), // Non-existent key returns 0
        };

        // Get all list entries to find matching positions
        let all_positions: Vec<i64> = {
            let mut stmt = conn.prepare("SELECT pos FROM lists WHERE key_id = ?1 ORDER BY pos ASC")?;
            let rows = stmt.query_map(params![key_id], |row| row.get::<_, i64>(0))?;
            rows.filter_map(|r| r.ok()).collect()
        };

        if all_positions.is_empty() {
            return Ok(0);
        }

        // Find indices of matching values
        let mut matching_indices: Vec<usize> = Vec::new();
        for (idx, pos) in all_positions.iter().enumerate() {
            let value: Vec<u8> = conn.query_row(
                "SELECT value FROM lists WHERE key_id = ?1 AND pos = ?2",
                params![key_id, pos],
                |row| row.get(0),
            )?;
            if value == element {
                matching_indices.push(idx);
            }
        }

        if matching_indices.is_empty() {
            return Ok(0);
        }

        // Determine which indices to delete based on count
        let indices_to_delete: Vec<usize> = if count == 0 {
            // Delete all matches
            matching_indices
        } else if count > 0 {
            // Delete first count matches from head (take from start)
            matching_indices.into_iter().take(count as usize).collect()
        } else {
            // Delete first |count| matches from tail (take from end)
            let abs_count = (-count) as usize;
            let len = matching_indices.len();
            if abs_count >= len {
                matching_indices
            } else {
                matching_indices.into_iter().skip(len - abs_count).collect()
            }
        };

        let removed_count = indices_to_delete.len() as i64;

        // Sort indices in reverse order for safe deletion
        let mut sorted_indices = indices_to_delete;
        sorted_indices.sort_by(|a, b| b.cmp(a));

        // Delete in reverse order to maintain correct indices
        for idx in sorted_indices {
            let pos = all_positions[idx];
            conn.execute(
                "DELETE FROM lists WHERE key_id = ?1 AND pos = ?2",
                params![key_id, pos],
            )?;
        }

        // Check if list is now empty
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if remaining == 0 {
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
        } else {
            // Update timestamp
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;

            // Drop lock before calling record_history to avoid deadlock
            drop(conn);

            // Record history for LREM operation
            let _ = self.record_history(self.selected_db, key, "LREM", None);

            // Notify watchers
            if self.is_server_mode() {
                let key = key.to_string();
                let db = self.clone();
                tokio::spawn(async move {
                    let _ = db.notify_key(&key).await;
                });
            }
        }

        Ok(removed_count)
    }

    /// LINSERT key BEFORE|AFTER pivot element - insert element before or after pivot
    /// Returns: length of list after insert, 0 if key doesn't exist, -1 if pivot not found
    pub fn linsert(&self, key: &str, before: bool, pivot: &[u8], element: &[u8]) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0), // Key doesn't exist
        };

        // Find the position of the pivot element
        let positions: Vec<i64> = {
            let mut stmt = conn.prepare("SELECT pos FROM lists WHERE key_id = ?1 ORDER BY pos ASC")?;
            let rows = stmt.query_map(params![key_id], |row| row.get::<_, i64>(0))?;
            rows.filter_map(|r| r.ok()).collect()
        };
        let mut pivot_pos: Option<i64> = None;

        for pos in &positions {
            let value: Vec<u8> = conn.query_row(
                "SELECT value FROM lists WHERE key_id = ?1 AND pos = ?2",
                params![key_id, pos],
                |row| row.get(0),
            )?;
            if value == pivot {
                pivot_pos = Some(*pos);
                break;
            }
        }

        let pivot_pos = match pivot_pos {
            Some(p) => p,
            None => return Ok(-1), // Pivot not found
        };

        // Find the next and previous positions to insert between
        let target_pos = if before {
            // Insert before pivot: use position between previous and pivot
            let prev_idx = positions.iter().position(|&p| p == pivot_pos).unwrap_or(0);
            if prev_idx == 0 {
                // Insert at head: use position less than pivot
                pivot_pos - Self::LIST_GAP
            } else {
                // Insert between previous and pivot
                let prev_pos = positions[prev_idx - 1];
                let next_pos = pivot_pos;
                if prev_pos < next_pos - 1 {
                    (prev_pos + next_pos) / 2
                } else {
                    // Need to rebalance
                    self.rebalance_list(&conn, key_id)?;
                    // Re-find pivot and positions after rebalancing
                    let mut stmt =
                        conn.prepare("SELECT pos FROM lists WHERE key_id = ?1 ORDER BY pos ASC")?;
                    let rows = stmt.query_map(params![key_id], |row| row.get::<_, i64>(0))?;
                    let new_positions: Vec<i64> = rows.filter_map(|r| r.ok()).collect();
                    let prev_idx = new_positions
                        .iter()
                        .position(|&p| {
                            let v: std::result::Result<Vec<u8>, _> = conn.query_row(
                                "SELECT value FROM lists WHERE key_id = ?1 AND pos = ?2",
                                params![key_id, p],
                                |row| row.get(0),
                            );
                            v.ok().as_ref() == Some(&pivot.to_vec())
                        })
                        .unwrap_or(0);
                    if prev_idx == 0 {
                        new_positions[0] - Self::LIST_GAP
                    } else {
                        let prev = new_positions[prev_idx - 1];
                        let curr = new_positions[prev_idx];
                        (prev + curr) / 2
                    }
                }
            }
        } else {
            // Insert after pivot: use position between pivot and next
            let pivot_idx = positions.iter().position(|&p| p == pivot_pos).unwrap_or(0);
            if pivot_idx == positions.len() - 1 {
                // Insert at tail: use position greater than pivot
                pivot_pos + Self::LIST_GAP
            } else {
                // Insert between pivot and next
                let curr_pos = pivot_pos;
                let next_pos = positions[pivot_idx + 1];
                if curr_pos < next_pos - 1 {
                    (curr_pos + next_pos) / 2
                } else {
                    // Need to rebalance
                    self.rebalance_list(&conn, key_id)?;
                    // Re-find pivot and positions after rebalancing
                    let mut stmt =
                        conn.prepare("SELECT pos FROM lists WHERE key_id = ?1 ORDER BY pos ASC")?;
                    let rows = stmt.query_map(params![key_id], |row| row.get::<_, i64>(0))?;
                    let new_positions: Vec<i64> = rows.filter_map(|r| r.ok()).collect();
                    let pivot_idx = new_positions
                        .iter()
                        .position(|&p| {
                            let v: std::result::Result<Vec<u8>, _> = conn.query_row(
                                "SELECT value FROM lists WHERE key_id = ?1 AND pos = ?2",
                                params![key_id, p],
                                |row| row.get(0),
                            );
                            v.ok().as_ref() == Some(&pivot.to_vec())
                        })
                        .unwrap_or(0);
                    if pivot_idx == new_positions.len() - 1 {
                        new_positions[pivot_idx] + Self::LIST_GAP
                    } else {
                        let curr = new_positions[pivot_idx];
                        let next = new_positions[pivot_idx + 1];
                        (curr + next) / 2
                    }
                }
            }
        };

        // Insert the element
        conn.execute(
            "INSERT INTO lists (key_id, pos, value) VALUES (?1, ?2, ?3)",
            params![key_id, target_pos, element],
        )?;

        // Get new list length
        let length: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Drop lock before calling record_history to avoid deadlock
        drop(conn);

        // Record history for LINSERT operation
        let _ = self.record_history(self.selected_db, key, "LINSERT", None);

        // Notify watchers
        if self.is_server_mode() {
            let key = key.to_string();
            let db = self.clone();
            tokio::spawn(async move {
                let _ = db.notify_key(&key).await;
            });
        }

        Ok(length)
    }

    // --- Session 8: Set operations ---

    /// Helper to create a new set key
    fn create_set_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        conn.execute(
            "INSERT INTO keys (db, key, type, created_at, updated_at, version)
             VALUES (?1, ?2, ?3, ?4, ?4, 1)",
            params![db, key, KeyType::Set as i32, now],
        )?;

        let key_id: i64 = conn.query_row(
            "SELECT id FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| row.get(0),
        )?;

        Ok(key_id)
    }

    /// Get or create a set key, returns key_id
    fn get_or_create_set_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let existing: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match existing {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Expired - delete and create new
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        return self.create_set_key(conn, key);
                    }
                }
                // Check type
                if key_type != KeyType::Set as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(key_id)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => self.create_set_key(conn, key),
            Err(e) => Err(e.into()),
        }
    }

    /// Get set key_id if it exists and is valid
    fn get_set_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        return Ok(None);
                    }
                }
                // Check type
                if key_type != KeyType::Set as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// SADD key member [member ...] - add members to set, returns count of new members added
    pub fn sadd(&self, key: &str, members: &[&[u8]]) -> Result<i64> {
        if members.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_set_key(&conn, key)?;

        // Batch optimization: count existing members first, then batch insert
        // This reduces 2n queries to 2 queries for n members

        // Build IN clause for existing member count
        let placeholders: Vec<String> = (0..members.len()).map(|i| format!("?{}", i + 2)).collect();
        let in_clause = placeholders.join(", ");

        let count_sql = format!(
            "SELECT COUNT(*) FROM sets WHERE key_id = ?1 AND member IN ({})",
            in_clause
        );

        // Build params: [key_id, member1, member2, ...]
        let mut count_params: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(members.len() + 1);
        count_params.push(Box::new(key_id));
        for member in members {
            count_params.push(Box::new(member.to_vec()));
        }
        let count_refs: Vec<&dyn rusqlite::ToSql> = count_params.iter().map(|b| b.as_ref()).collect();

        let existing_count: i64 = conn
            .query_row(&count_sql, count_refs.as_slice(), |row| row.get(0))
            .unwrap_or(0);

        // Batch insert all members using multi-row INSERT
        // This eliminates N+1 pattern: 1 query for n members instead of n queries
        if !members.is_empty() {
            let values_clause: Vec<String> = (0..members.len())
                .map(|i| format!("(?1, ?{})", i + 2))
                .collect();
            let insert_sql = format!(
                "INSERT OR IGNORE INTO sets (key_id, member) VALUES {}",
                values_clause.join(", ")
            );

            let mut insert_params: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(members.len() + 1);
            insert_params.push(Box::new(key_id));
            for member in members {
                insert_params.push(Box::new(member.to_vec()));
            }
            let insert_refs: Vec<&dyn rusqlite::ToSql> = insert_params.iter().map(|b| b.as_ref()).collect();

            conn.execute(&insert_sql, insert_refs.as_slice())?;
        }

        let added = members.len() as i64 - existing_count;

        // Update timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;


        Ok(added)
    }

    /// SREM key member [member ...] - remove members from set, returns count removed
    pub fn srem(&self, key: &str, members: &[&[u8]]) -> Result<i64> {
        if members.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_set_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        // Batch optimization: single DELETE with IN clause
        let placeholders: Vec<String> = (0..members.len()).map(|i| format!("?{}", i + 2)).collect();
        let in_clause = placeholders.join(", ");

        let delete_sql = format!(
            "DELETE FROM sets WHERE key_id = ?1 AND member IN ({})",
            in_clause
        );

        // Build params: [key_id, member1, member2, ...]
        let mut delete_params: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(members.len() + 1);
        delete_params.push(Box::new(key_id));
        for member in members {
            delete_params.push(Box::new(member.to_vec()));
        }
        let delete_refs: Vec<&dyn rusqlite::ToSql> = delete_params.iter().map(|b| b.as_ref()).collect();

        let removed = conn.execute(&delete_sql, delete_refs.as_slice())? as i64;

        // Clean up empty set
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sets WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if remaining == 0 {
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
        } else {
            // Update timestamp
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(removed)
    }

    /// SMEMBERS key - get all members of set
    pub fn smembers(&self, key: &str) -> Result<Vec<Vec<u8>>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_set_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };


        let mut stmt = conn.prepare("SELECT member FROM sets WHERE key_id = ?1")?;

        let rows = stmt.query_map(params![key_id], |row| row.get::<_, Vec<u8>>(0))?;

        let mut members = Vec::new();
        for row in rows {
            members.push(row?);
        }

        Ok(members)
    }

    /// SISMEMBER key member - check if member exists in set (returns true/false)
    pub fn sismember(&self, key: &str, member: &[u8]) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_set_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(false),
        };


        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM sets WHERE key_id = ?1 AND member = ?2",
                params![key_id, member],
                |_| Ok(true),
            )
            .unwrap_or(false);

        Ok(exists)
    }

    /// SCARD key - get cardinality (number of members) of set
    pub fn scard(&self, key: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_set_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sets WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        Ok(count)
    }

    /// SPOP key [count] - remove and return random member(s)
    pub fn spop(&self, key: &str, count: Option<usize>) -> Result<Vec<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_set_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let count = count.unwrap_or(1);

        // Get random members using SQLite's RANDOM()
        let mut stmt = conn.prepare(
            "SELECT rowid, member FROM sets WHERE key_id = ?1 ORDER BY RANDOM() LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![key_id, count as i64], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?;

        let mut results = Vec::new();
        let mut rowids = Vec::new();
        for row in rows {
            let (rowid, member) = row?;
            rowids.push(rowid);
            results.push(member);
        }

        // Delete popped members
        for rowid in &rowids {
            conn.execute("DELETE FROM sets WHERE rowid = ?1", params![rowid])?;
        }

        // Clean up empty set
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sets WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if remaining == 0 {
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
        } else if !results.is_empty() {
            // Update timestamp
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(results)
    }

    /// SRANDMEMBER key [count] - get random member(s) without removing
    pub fn srandmember(&self, key: &str, count: Option<i64>) -> Result<Vec<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_set_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        // Handle count semantics:
        // - No count: return single element
        // - Positive count: return up to count distinct elements
        // - Negative count: return |count| elements (may repeat)
        let count = count.unwrap_or(1);
        let allow_repeats = count < 0;
        let limit = count.abs();

        if allow_repeats {
            // With negative count, we may need to return duplicates
            // Get all members and sample with replacement
            let mut stmt = conn.prepare("SELECT member FROM sets WHERE key_id = ?1")?;
            let rows = stmt.query_map(params![key_id], |row| row.get::<_, Vec<u8>>(0))?;

            let all_members: Vec<Vec<u8>> = rows.filter_map(|r| r.ok()).collect();

            if all_members.is_empty() {
                return Ok(vec![]);
            }

            // Sample with replacement using random indices
            let mut results = Vec::new();
            for _ in 0..limit {
                // Use a simple random selection by querying with RANDOM() each time
                let member: Vec<u8> = conn.query_row(
                    "SELECT member FROM sets WHERE key_id = ?1 ORDER BY RANDOM() LIMIT 1",
                    params![key_id],
                    |row| row.get(0),
                )?;
                results.push(member);
            }
            Ok(results)
        } else {
            // Positive count: distinct elements
            let mut stmt = conn
                .prepare("SELECT member FROM sets WHERE key_id = ?1 ORDER BY RANDOM() LIMIT ?2")?;
            let rows = stmt.query_map(params![key_id, limit], |row| row.get::<_, Vec<u8>>(0))?;

            let mut results = Vec::new();
            for row in rows {
                results.push(row?);
            }
            Ok(results)
        }
    }

    /// SDIFF key [key ...] - return members in first set but not in subsequent sets
    pub fn sdiff(&self, keys: &[&str]) -> Result<Vec<Vec<u8>>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }

        // Get members of first set
        let mut result = self.smembers(keys[0])?;

        // Remove members that exist in subsequent sets
        for key in &keys[1..] {
            let other_members = self.smembers(key)?;
            result.retain(|m| !other_members.contains(m));
        }

        Ok(result)
    }

    /// SINTER key [key ...] - return intersection of all sets
    pub fn sinter(&self, keys: &[&str]) -> Result<Vec<Vec<u8>>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }

        // Get members of first set
        let mut result = self.smembers(keys[0])?;

        // Keep only members that exist in all subsequent sets
        for key in &keys[1..] {
            let other_members = self.smembers(key)?;
            result.retain(|m| other_members.contains(m));
        }

        Ok(result)
    }

    /// SUNION key [key ...] - return union of all sets
    pub fn sunion(&self, keys: &[&str]) -> Result<Vec<Vec<u8>>> {
        let mut result: Vec<Vec<u8>> = Vec::new();

        for key in keys {
            let members = self.smembers(key)?;
            for member in members {
                if !result.contains(&member) {
                    result.push(member);
                }
            }
        }

        Ok(result)
    }

    /// SMOVE source destination member - atomically move member from source to destination
    /// Returns: 1 if member was moved, 0 if member not in source or source doesn't exist
    pub fn smove(&self, source: &str, destination: &str, member: &[u8]) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get source set key_id
        let source_key_id = match self.get_set_key_id(&conn, source)? {
            Some(id) => id,
            None => return Ok(0), // Source doesn't exist
        };

        // Check if member exists in source
        let mut stmt =
            conn.prepare("SELECT 1 FROM sets WHERE key_id = ?1 AND member = ?2 LIMIT 1")?;
        let exists: std::result::Result<i32, _> =
            stmt.query_row(params![source_key_id, member], |_| Ok(1));

        if exists.is_err() {
            return Ok(0); // Member not in source
        }

        // Get or create destination set key_id
        let dest_key_id = self.get_or_create_set_key(&conn, destination)?;

        // Remove from source
        conn.execute(
            "DELETE FROM sets WHERE key_id = ?1 AND member = ?2",
            params![source_key_id, member],
        )?;

        // Add to destination (using INSERT OR IGNORE to avoid duplicate if already exists)
        conn.execute(
            "INSERT OR IGNORE INTO sets (key_id, member) VALUES (?1, ?2)",
            params![dest_key_id, member],
        )?;

        // Clean up empty source set
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sets WHERE key_id = ?1",
            params![source_key_id],
            |row| row.get(0),
        )?;

        if remaining == 0 {
            conn.execute("DELETE FROM keys WHERE id = ?1", params![source_key_id])?;
        } else {
            // Update source timestamp
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, source_key_id],
            )?;
        }

        // Update destination timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, dest_key_id],
        )?;

        Ok(1)
    }

    /// SDIFFSTORE destination key [key ...] - compute set difference and store result
    /// Returns: number of elements in resulting set
    pub fn sdiffstore(&self, destination: &str, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }

        // Compute the difference
        let diff_result = self.sdiff(keys)?;

        // Clear destination if it exists (separate lock scopes to avoid deadlock)
        let dest_key_id_opt = {
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            self.get_set_key_id(&conn, destination)?
        };

        if let Some(dest_key_id) = dest_key_id_opt {
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.execute("DELETE FROM sets WHERE key_id = ?1", params![dest_key_id])?;
            conn.execute("DELETE FROM keys WHERE id = ?1", params![dest_key_id])?;
        }

        // If result is empty, delete destination and return 0
        if diff_result.is_empty() {
            return Ok(0);
        }

        // Store the result in destination
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let dest_key_id = self.get_or_create_set_key(&conn, destination)?;

        for member in &diff_result {
            conn.execute(
                "INSERT INTO sets (key_id, member) VALUES (?1, ?2)",
                params![dest_key_id, member],
            )?;
        }

        // Update timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, dest_key_id],
        )?;

        Ok(diff_result.len() as i64)
    }

    /// SINTERSTORE destination key [key ...] - compute set intersection and store result
    /// Returns: number of elements in resulting set
    pub fn sinterstore(&self, destination: &str, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }

        // Compute the intersection
        let inter_result = self.sinter(keys)?;

        // Clear destination if it exists (separate lock scopes to avoid deadlock)
        let dest_key_id_opt = {
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            self.get_set_key_id(&conn, destination)?
        };

        if let Some(dest_key_id) = dest_key_id_opt {
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.execute("DELETE FROM sets WHERE key_id = ?1", params![dest_key_id])?;
            conn.execute("DELETE FROM keys WHERE id = ?1", params![dest_key_id])?;
        }

        // If result is empty, delete destination and return 0
        if inter_result.is_empty() {
            return Ok(0);
        }

        // Store the result in destination
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let dest_key_id = self.get_or_create_set_key(&conn, destination)?;

        for member in &inter_result {
            conn.execute(
                "INSERT INTO sets (key_id, member) VALUES (?1, ?2)",
                params![dest_key_id, member],
            )?;
        }

        // Update timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, dest_key_id],
        )?;

        Ok(inter_result.len() as i64)
    }

    /// SUNIONSTORE destination key [key ...] - compute set union and store result
    /// Returns: number of elements in resulting set
    pub fn sunionstore(&self, destination: &str, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }

        // Compute the union
        let union_result = self.sunion(keys)?;

        // Clear destination if it exists (separate lock scopes to avoid deadlock)
        let dest_key_id_opt = {
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            self.get_set_key_id(&conn, destination)?
        };

        if let Some(dest_key_id) = dest_key_id_opt {
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.execute("DELETE FROM sets WHERE key_id = ?1", params![dest_key_id])?;
            conn.execute("DELETE FROM keys WHERE id = ?1", params![dest_key_id])?;
        }

        // If result is empty, delete destination and return 0
        if union_result.is_empty() {
            return Ok(0);
        }

        // Store the result in destination
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let dest_key_id = self.get_or_create_set_key(&conn, destination)?;

        for member in &union_result {
            conn.execute(
                "INSERT INTO sets (key_id, member) VALUES (?1, ?2)",
                params![dest_key_id, member],
            )?;
        }

        // Update timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, dest_key_id],
        )?;

        Ok(union_result.len() as i64)
    }

    // --- Session 9: Sorted Set operations ---

    /// Helper to create a new sorted set key
    fn create_zset_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        conn.execute(
            "INSERT INTO keys (db, key, type, created_at, updated_at, version)
             VALUES (?1, ?2, ?3, ?4, ?4, 1)",
            params![db, key, KeyType::ZSet as i32, now],
        )?;

        let key_id: i64 = conn.query_row(
            "SELECT id FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| row.get(0),
        )?;

        Ok(key_id)
    }

    /// Get or create a sorted set key, returns key_id
    fn get_or_create_zset_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let existing: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match existing {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Expired - delete and create new
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        return self.create_zset_key(conn, key);
                    }
                }
                // Check type
                if key_type != KeyType::ZSet as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(key_id)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => self.create_zset_key(conn, key),
            Err(e) => Err(e.into()),
        }
    }

    /// Get sorted set key_id if it exists and is valid
    fn get_zset_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        return Ok(None);
                    }
                }
                // Check type
                if key_type != KeyType::ZSet as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// ZADD key score member [score member ...] - add members with scores, returns count added
    pub fn zadd(&self, key: &str, members: &[ZMember]) -> Result<i64> {
        if members.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_zset_key(&conn, key)?;

        // Batch optimization: count existing members first, then batch insert
        // This reduces 2n queries to 2 queries for n members

        // Build IN clause for existing member count
        let placeholders: Vec<String> = (0..members.len()).map(|i| format!("?{}", i + 2)).collect();
        let in_clause = placeholders.join(", ");

        let count_sql = format!(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1 AND member IN ({})",
            in_clause
        );

        // Build params: [key_id, member1, member2, ...]
        let mut count_params: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(members.len() + 1);
        count_params.push(Box::new(key_id));
        for m in members {
            count_params.push(Box::new(m.member.clone()));
        }
        let count_refs: Vec<&dyn rusqlite::ToSql> = count_params.iter().map(|b| b.as_ref()).collect();

        let existing_count: i64 = conn
            .query_row(&count_sql, count_refs.as_slice(), |row| row.get(0))
            .unwrap_or(0);

        // Batch insert/update all members using prepared statement
        {
            let mut stmt = conn.prepare_cached(
                "INSERT INTO zsets (key_id, member, score) VALUES (?1, ?2, ?3)
                 ON CONFLICT(key_id, member) DO UPDATE SET score = excluded.score",
            )?;

            for m in members {
                stmt.execute(params![key_id, m.member, m.score])?;
            }
        } // stmt dropped here

        let added = members.len() as i64 - existing_count;

        // Update timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;


        Ok(added)
    }

    /// ZREM key member [member ...] - remove members, returns count removed
    pub fn zrem(&self, key: &str, members: &[&[u8]]) -> Result<i64> {
        if members.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let mut removed = 0i64;
        for member in members {
            let result = conn.execute(
                "DELETE FROM zsets WHERE key_id = ?1 AND member = ?2",
                params![key_id, member],
            )?;
            removed += result as i64;
        }

        // Clean up empty set
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if remaining == 0 {
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
        } else {
            // Update timestamp
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(removed)
    }

    /// ZSCORE key member - get score of member
    pub fn zscore(&self, key: &str, member: &[u8]) -> Result<Option<f64>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };


        let score: std::result::Result<f64, _> = conn.query_row(
            "SELECT score FROM zsets WHERE key_id = ?1 AND member = ?2",
            params![key_id, member],
            |row| row.get(0),
        );

        match score {
            Ok(s) => Ok(Some(s)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// ZRANK key member - get rank (0-based, ascending by score)
    pub fn zrank(&self, key: &str, member: &[u8]) -> Result<Option<i64>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };


        // First check if member exists and get its score
        let member_score: std::result::Result<f64, _> = conn.query_row(
            "SELECT score FROM zsets WHERE key_id = ?1 AND member = ?2",
            params![key_id, member],
            |row| row.get(0),
        );

        let score = match member_score {
            Ok(s) => s,
            Err(rusqlite::Error::QueryReturnedNoRows) => return Ok(None),
            Err(e) => return Err(e.into()),
        };

        // Count members with lower score, or same score but lexicographically smaller member
        let rank: i64 = conn.query_row(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1 AND (score < ?2 OR (score = ?2 AND member < ?3))",
            params![key_id, score, member],
            |row| row.get(0),
        )?;

        Ok(Some(rank))
    }

    /// ZREVRANK key member - get rank (descending by score)
    pub fn zrevrank(&self, key: &str, member: &[u8]) -> Result<Option<i64>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        // First check if member exists and get its score
        let member_score: std::result::Result<f64, _> = conn.query_row(
            "SELECT score FROM zsets WHERE key_id = ?1 AND member = ?2",
            params![key_id, member],
            |row| row.get(0),
        );

        let score = match member_score {
            Ok(s) => s,
            Err(rusqlite::Error::QueryReturnedNoRows) => return Ok(None),
            Err(e) => return Err(e.into()),
        };

        // Count members with higher score, or same score but lexicographically larger member
        let rank: i64 = conn.query_row(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1 AND (score > ?2 OR (score = ?2 AND member > ?3))",
            params![key_id, score, member],
            |row| row.get(0),
        )?;

        Ok(Some(rank))
    }

    /// ZCARD key - get cardinality
    pub fn zcard(&self, key: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        Ok(count)
    }

    /// ZRANGE key start stop [WITHSCORES] - get members by rank range (ascending)
    pub fn zrange(
        &self,
        key: &str,
        start: i64,
        stop: i64,
        with_scores: bool,
    ) -> Result<Vec<ZMember>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };


        // Only query total count if we have negative indices (optimization)
        let total: i64 = if start < 0 || stop < 0 {
            conn.query_row(
                "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )?
        } else {
            // For positive indices, use sentinel value
            -1i64
        };

        // Convert negative indices to positive (only if total was queried)
        let (start, stop, needs_bounds) = if total >= 0 {
            if total == 0 {
                return Ok(vec![]);
            }

            let start = if start < 0 {
                (total + start).max(0)
            } else {
                start.min(total)
            };

            let stop = if stop < 0 {
                (total + stop).max(0)
            } else {
                stop.min(total - 1)
            };

            (start, stop, true)
        } else {
            (start, stop, false)
        };

        // Check for invalid range (start > stop) regardless of index type
        if start > stop {
            return Ok(vec![]);
        }

        // Check bounds only when total was queried (negative indices)
        if needs_bounds && start >= total {
            return Ok(vec![]);
        }

        let limit = stop - start + 1;

        let mut stmt = conn.prepare(
            "SELECT member, score FROM zsets WHERE key_id = ?1 ORDER BY score ASC, member ASC LIMIT ?2 OFFSET ?3",
        )?;

        let rows = stmt.query_map(params![key_id, limit, start], |row| {
            Ok(ZMember {
                member: row.get(0)?,
                score: row.get(1)?,
            })
        })?;

        let mut results = Vec::new();
        for row in rows {
            let m = row?;
            if with_scores {
                results.push(m);
            } else {
                results.push(ZMember {
                    member: m.member,
                    score: 0.0, // Score not needed but struct requires it
                });
            }
        }

        Ok(results)
    }

    /// ZREVRANGE key start stop [WITHSCORES] - get members by rank range (descending)
    pub fn zrevrange(
        &self,
        key: &str,
        start: i64,
        stop: i64,
        with_scores: bool,
    ) -> Result<Vec<ZMember>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        // Get total count for negative index handling
        let total: i64 = conn.query_row(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if total == 0 {
            return Ok(vec![]);
        }

        // Convert negative indices to positive
        let start = if start < 0 {
            (total + start).max(0)
        } else {
            start.min(total)
        };

        let stop = if stop < 0 {
            (total + stop).max(0)
        } else {
            stop.min(total - 1)
        };

        if start > stop || start >= total {
            return Ok(vec![]);
        }

        let limit = stop - start + 1;

        let mut stmt = conn.prepare(
            "SELECT member, score FROM zsets WHERE key_id = ?1 ORDER BY score DESC, member DESC LIMIT ?2 OFFSET ?3",
        )?;

        let rows = stmt.query_map(params![key_id, limit, start], |row| {
            Ok(ZMember {
                member: row.get(0)?,
                score: row.get(1)?,
            })
        })?;

        let mut results = Vec::new();
        for row in rows {
            let m = row?;
            if with_scores {
                results.push(m);
            } else {
                results.push(ZMember {
                    member: m.member,
                    score: 0.0,
                });
            }
        }

        Ok(results)
    }

    /// ZRANGEBYSCORE key min max [LIMIT offset count] - get members by score range
    pub fn zrangebyscore(
        &self,
        key: &str,
        min: f64,
        max: f64,
        offset: Option<i64>,
        count: Option<i64>,
    ) -> Result<Vec<ZMember>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let offset = offset.unwrap_or(0);
        let count = count.unwrap_or(i64::MAX);

        let mut stmt = conn.prepare(
            "SELECT member, score FROM zsets WHERE key_id = ?1 AND score >= ?2 AND score <= ?3
             ORDER BY score ASC, member ASC LIMIT ?4 OFFSET ?5",
        )?;

        let rows = stmt.query_map(params![key_id, min, max, count, offset], |row| {
            Ok(ZMember {
                member: row.get(0)?,
                score: row.get(1)?,
            })
        })?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }

        Ok(results)
    }

    /// ZCOUNT key min max - count members in score range
    pub fn zcount(&self, key: &str, min: f64, max: f64) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1 AND score >= ?2 AND score <= ?3",
            params![key_id, min, max],
            |row| row.get(0),
        )?;

        Ok(count)
    }

    /// ZINCRBY key increment member - increment score of member
    pub fn zincrby(&self, key: &str, increment: f64, member: &[u8]) -> Result<f64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_zset_key(&conn, key)?;

        // Check if member exists
        let existing_score: std::result::Result<f64, _> = conn.query_row(
            "SELECT score FROM zsets WHERE key_id = ?1 AND member = ?2",
            params![key_id, member],
            |row| row.get(0),
        );

        let new_score = match existing_score {
            Ok(score) => {
                let new_score = score + increment;
                conn.execute(
                    "UPDATE zsets SET score = ?1 WHERE key_id = ?2 AND member = ?3",
                    params![new_score, key_id, member],
                )?;
                new_score
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                conn.execute(
                    "INSERT INTO zsets (key_id, member, score) VALUES (?1, ?2, ?3)",
                    params![key_id, member, increment],
                )?;
                increment
            }
            Err(e) => return Err(e.into()),
        };

        // Update timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(new_score)
    }

    /// ZREMRANGEBYRANK key start stop - remove members by rank range
    pub fn zremrangebyrank(&self, key: &str, start: i64, stop: i64) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        // Get total count for negative index handling
        let total: i64 = conn.query_row(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if total == 0 {
            return Ok(0);
        }

        // Convert negative indices to positive
        let start = if start < 0 {
            (total + start).max(0)
        } else {
            start.min(total)
        };

        let stop = if stop < 0 {
            (total + stop).max(0)
        } else {
            stop.min(total - 1)
        };

        if start > stop || start >= total {
            return Ok(0);
        }

        let limit = stop - start + 1;

        // Get rowids to delete
        let mut stmt = conn.prepare(
            "SELECT rowid FROM zsets WHERE key_id = ?1 ORDER BY score ASC, member ASC LIMIT ?2 OFFSET ?3",
        )?;

        let rowids: Vec<i64> = stmt
            .query_map(params![key_id, limit, start], |row| row.get(0))?
            .filter_map(|r| r.ok())
            .collect();

        let removed = rowids.len() as i64;

        // Delete by rowids
        for rowid in &rowids {
            conn.execute("DELETE FROM zsets WHERE rowid = ?1", params![rowid])?;
        }

        // Clean up empty set
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if remaining == 0 {
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
        } else if removed > 0 {
            // Update timestamp
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(removed)
    }

    /// ZREMRANGEBYSCORE key min max - remove members by score range
    pub fn zremrangebyscore(&self, key: &str, min: f64, max: f64) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let removed = conn.execute(
            "DELETE FROM zsets WHERE key_id = ?1 AND score >= ?2 AND score <= ?3",
            params![key_id, min, max],
        )? as i64;

        // Clean up empty set
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if remaining == 0 {
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
        } else if removed > 0 {
            // Update timestamp
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(removed)
    }

    /// ZINTERSTORE destination numkeys key [key ...] [WEIGHTS weight...] [AGGREGATE SUM|MIN|MAX]
    /// Compute intersection of sorted sets and store in destination
    pub fn zinterstore(
        &self,
        destination: &str,
        keys: &[&str],
        weights: Option<&[f64]>,
        aggregate: Option<&str>,
    ) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        // Get weights (default to 1.0 for all)
        let weights: Vec<f64> = weights
            .map(|w| w.to_vec())
            .unwrap_or_else(|| vec![1.0; keys.len()]);

        if weights.len() != keys.len() {
            return Err(KvError::InvalidArgument(
                "WEIGHTS count must match number of keys".into(),
            ));
        }

        // Determine aggregate function
        let agg = aggregate.map(|s| s.to_uppercase()).unwrap_or_else(|| "SUM".to_string());

        // Get all members from first set as candidates
        let first_key_id = match self.get_zset_key_id(&conn, keys[0])? {
            Some(id) => id,
            None => {
                // Empty first set means empty intersection
                drop(conn);
                let _ = self.del(&[destination]);
                return Ok(0);
            }
        };

        // Get members from first set with weighted scores
        let mut stmt = conn.prepare(
            "SELECT member, score FROM zsets WHERE key_id = ?1"
        )?;
        let first_members: Vec<(Vec<u8>, f64)> = stmt
            .query_map(params![first_key_id], |row| {
                Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, f64>(1)?))
            })?
            .filter_map(|r| r.ok())
            .map(|(m, s)| (m, s * weights[0]))
            .collect();
        drop(stmt);

        if first_members.is_empty() {
            drop(conn);
            let _ = self.del(&[destination]);
            return Ok(0);
        }

        // For each candidate member, check if it exists in all other sets
        let mut result_members: Vec<(Vec<u8>, f64)> = Vec::new();

        for (member, mut score) in first_members {
            let mut in_all = true;

            for (i, key) in keys.iter().enumerate().skip(1) {
                let key_id = match self.get_zset_key_id(&conn, key)? {
                    Some(id) => id,
                    None => {
                        in_all = false;
                        break;
                    }
                };

                let member_score: std::result::Result<f64, _> = conn.query_row(
                    "SELECT score FROM zsets WHERE key_id = ?1 AND member = ?2",
                    params![key_id, &member],
                    |row| row.get(0),
                );

                match member_score {
                    Ok(s) => {
                        let weighted_score = s * weights[i];
                        score = match agg.as_str() {
                            "SUM" => score + weighted_score,
                            "MIN" => score.min(weighted_score),
                            "MAX" => score.max(weighted_score),
                            _ => score + weighted_score,
                        };
                    }
                    Err(rusqlite::Error::QueryReturnedNoRows) => {
                        in_all = false;
                        break;
                    }
                    Err(e) => return Err(e.into()),
                }
            }

            if in_all {
                result_members.push((member, score));
            }
        }

        drop(conn);

        // Delete existing destination and store results
        let _ = self.del(&[destination]);

        if result_members.is_empty() {
            return Ok(0);
        }

        let zmembers: Vec<ZMember> = result_members
            .into_iter()
            .map(|(m, s)| ZMember::new(s, m))
            .collect();

        let count = zmembers.len() as i64;
        self.zadd(destination, &zmembers)?;

        Ok(count)
    }

    /// ZUNIONSTORE destination numkeys key [key ...] [WEIGHTS weight...] [AGGREGATE SUM|MIN|MAX]
    /// Compute union of sorted sets and store in destination
    pub fn zunionstore(
        &self,
        destination: &str,
        keys: &[&str],
        weights: Option<&[f64]>,
        aggregate: Option<&str>,
    ) -> Result<i64> {
        if keys.is_empty() {
            let _ = self.del(&[destination]);
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        // Get weights (default to 1.0 for all)
        let weights: Vec<f64> = weights
            .map(|w| w.to_vec())
            .unwrap_or_else(|| vec![1.0; keys.len()]);

        if weights.len() != keys.len() {
            return Err(KvError::InvalidArgument(
                "WEIGHTS count must match number of keys".into(),
            ));
        }

        // Determine aggregate function
        let agg = aggregate.map(|s| s.to_uppercase()).unwrap_or_else(|| "SUM".to_string());

        // Collect all members with aggregated scores
        let mut member_scores: std::collections::HashMap<Vec<u8>, f64> = std::collections::HashMap::new();

        for (i, key) in keys.iter().enumerate() {
            let key_id = match self.get_zset_key_id(&conn, key)? {
                Some(id) => id,
                None => continue,
            };

            let mut stmt = conn.prepare(
                "SELECT member, score FROM zsets WHERE key_id = ?1"
            )?;
            let members: Vec<(Vec<u8>, f64)> = stmt
                .query_map(params![key_id], |row| {
                    Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, f64>(1)?))
                })?
                .filter_map(|r| r.ok())
                .collect();
            drop(stmt);

            for (member, score) in members {
                let weighted_score = score * weights[i];
                member_scores
                    .entry(member)
                    .and_modify(|existing| {
                        *existing = match agg.as_str() {
                            "SUM" => *existing + weighted_score,
                            "MIN" => existing.min(weighted_score),
                            "MAX" => existing.max(weighted_score),
                            _ => *existing + weighted_score,
                        };
                    })
                    .or_insert(weighted_score);
            }
        }

        drop(conn);

        // Delete existing destination and store results
        let _ = self.del(&[destination]);

        if member_scores.is_empty() {
            return Ok(0);
        }

        let zmembers: Vec<ZMember> = member_scores
            .into_iter()
            .map(|(m, s)| ZMember::new(s, m))
            .collect();

        let count = zmembers.len() as i64;
        self.zadd(destination, &zmembers)?;

        Ok(count)
    }

    // --- Session 10: Server Operations ---

    /// DBSIZE - Return the number of keys in the currently selected database
    pub fn dbsize(&self) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;

        conn.execute("DELETE FROM keys WHERE db = ?1", params![db])?;

        Ok(())
    }

    // --- Session 11: Custom Commands ---

    /// VACUUM - Delete all expired keys across all databases and reclaim disk space.
    /// Returns the number of expired keys that were deleted.
    pub fn vacuum(&self) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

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
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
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

    // --- Session 13: Stream Operations ---

    /// Get or create a stream key, returning the key_id
    fn get_or_create_stream_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        // Check if key exists and is correct type
        let existing: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match existing {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Expired - delete and create new
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        return self.create_stream_key(conn, key);
                    }
                }
                // Check type
                if key_type != KeyType::Stream as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(key_id)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => self.create_stream_key(conn, key),
            Err(e) => Err(e.into()),
        }
    }

    fn create_stream_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        conn.execute(
            "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1)",
            params![db, key, KeyType::Stream as i32, now],
        )?;

        Ok(conn.last_insert_rowid())
    }

    /// Get stream key_id if it exists and is the correct type
    fn get_stream_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        return Ok(None);
                    }
                }
                // Check type
                if key_type != KeyType::Stream as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Encode field-value pairs as MessagePack
    fn encode_stream_fields(fields: &[(&[u8], &[u8])]) -> Vec<u8> {
        // Convert to owned vecs for serialization
        let data: Vec<(Vec<u8>, Vec<u8>)> = fields
            .iter()
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .collect();
        rmp_serde::to_vec(&data).unwrap_or_default()
    }

    /// Decode MessagePack to field-value pairs
    fn decode_stream_fields(data: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        rmp_serde::from_slice(data).unwrap_or_default()
    }

    /// Get the last entry ID for a stream, or (0, 0) if empty
    fn get_last_stream_id(&self, conn: &Connection, key_id: i64) -> StreamId {
        let result: std::result::Result<(i64, i64), _> = conn.query_row(
            "SELECT entry_ms, entry_seq FROM streams WHERE key_id = ?1 ORDER BY entry_ms DESC, entry_seq DESC LIMIT 1",
            params![key_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        );

        match result {
            Ok((ms, seq)) => StreamId::new(ms, seq),
            Err(_) => StreamId::new(0, 0),
        }
    }

    /// XADD key [NOMKSTREAM] [MAXLEN|MINID [=|~] threshold] *|id field value [field value ...]
    /// Returns the entry ID that was added
    pub fn xadd(
        &self,
        key: &str,
        id: Option<StreamId>, // None means auto-generate with *
        fields: &[(&[u8], &[u8])],
        nomkstream: bool,
        maxlen: Option<i64>,
        minid: Option<StreamId>,
        approximate: bool,
    ) -> Result<Option<StreamId>> {
        if fields.is_empty() {
            return Err(KvError::SyntaxError);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        // Check if stream exists
        let existing_key_id = self.get_stream_key_id(&conn, key)?;

        // Handle NOMKSTREAM - don't create if stream doesn't exist
        if nomkstream && existing_key_id.is_none() {
            return Ok(None);
        }

        let key_id = match existing_key_id {
            Some(id) => id,
            None => self.create_stream_key(&conn, key)?,
        };

        // Determine the entry ID
        let last_id = self.get_last_stream_id(&conn, key_id);
        let entry_id = match id {
            Some(explicit_id) => {
                // Explicit ID must be greater than last ID
                if explicit_id <= last_id && last_id != StreamId::new(0, 0) {
                    return Err(KvError::InvalidData); // ID is equal or smaller than last
                }
                if explicit_id.ms == 0 && explicit_id.seq == 0 {
                    return Err(KvError::InvalidData); // 0-0 is not allowed
                }
                explicit_id
            }
            None => {
                // Auto-generate: use current time, increment seq if same ms
                if now > last_id.ms {
                    StreamId::new(now, 0)
                } else {
                    StreamId::new(last_id.ms, last_id.seq + 1)
                }
            }
        };

        // Encode fields as MessagePack
        let data = Self::encode_stream_fields(fields);

        // Insert the entry
        conn.execute(
            "INSERT INTO streams (key_id, entry_ms, entry_seq, data, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![key_id, entry_id.ms, entry_id.seq, data, now],
        )?;

        // Update key timestamp
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Apply MAXLEN trimming
        if let Some(max) = maxlen {
            self.trim_stream_maxlen(&conn, key_id, max, approximate)?;
        }

        // Apply MINID trimming
        if let Some(min) = minid {
            self.trim_stream_minid(&conn, key_id, min)?;
        }

        // Release lock before async notification
        drop(conn);

        // Record history for XADD operation
        let _ = self.record_history(self.selected_db, key, "XADD", None);

        // Notify waiting readers in server mode
        if self.is_server_mode() {
            let key = key.to_string();
            let db = self.clone();
            tokio::spawn(async move {
                let _ = db.notify_key(&key).await;
            });
        }

        Ok(Some(entry_id))
    }

    /// Trim stream to MAXLEN
    fn trim_stream_maxlen(
        &self,
        conn: &Connection,
        key_id: i64,
        maxlen: i64,
        _approximate: bool, // For now, we always do exact trimming
    ) -> Result<i64> {
        // Delete oldest entries to keep at most maxlen entries
        let deleted = conn.execute(
            "DELETE FROM streams WHERE key_id = ?1 AND id NOT IN (
                SELECT id FROM streams WHERE key_id = ?1
                ORDER BY entry_ms DESC, entry_seq DESC
                LIMIT ?2
            )",
            params![key_id, maxlen],
        )?;
        Ok(deleted as i64)
    }

    /// Trim stream by MINID
    fn trim_stream_minid(&self, conn: &Connection, key_id: i64, minid: StreamId) -> Result<i64> {
        // Delete entries with ID less than minid
        let deleted = conn.execute(
            "DELETE FROM streams WHERE key_id = ?1 AND (entry_ms < ?2 OR (entry_ms = ?2 AND entry_seq < ?3))",
            params![key_id, minid.ms, minid.seq],
        )?;
        Ok(deleted as i64)
    }

    /// XLEN key - get number of entries in stream
    pub fn xlen(&self, key: &str) -> Result<i64> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM streams WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        Ok(count)
    }

    /// XRANGE key start end [COUNT count] - get entries in ID range
    pub fn xrange(
        &self,
        key: &str,
        start: StreamId,
        end: StreamId,
        count: Option<i64>,
    ) -> Result<Vec<StreamEntry>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };


        // Use a large default limit if no count specified
        let limit = count.unwrap_or(i64::MAX);

        let mut stmt = conn.prepare(
            "SELECT entry_ms, entry_seq, data FROM streams
             WHERE key_id = ?1
             AND (entry_ms > ?2 OR (entry_ms = ?2 AND entry_seq >= ?3))
             AND (entry_ms < ?4 OR (entry_ms = ?4 AND entry_seq <= ?5))
             ORDER BY entry_ms ASC, entry_seq ASC
             LIMIT ?6",
        )?;

        let entries: Vec<StreamEntry> = stmt
            .query_map(
                params![key_id, start.ms, start.seq, end.ms, end.seq, limit],
                |row| {
                    let ms: i64 = row.get(0)?;
                    let seq: i64 = row.get(1)?;
                    let data: Vec<u8> = row.get(2)?;
                    Ok(StreamEntry::new(
                        StreamId::new(ms, seq),
                        Self::decode_stream_fields(&data),
                    ))
                },
            )?
            .filter_map(|r| r.ok())
            .collect();

        Ok(entries)
    }

    /// XREVRANGE key end start [COUNT count] - get entries in reverse ID range
    pub fn xrevrange(
        &self,
        key: &str,
        end: StreamId,
        start: StreamId,
        count: Option<i64>,
    ) -> Result<Vec<StreamEntry>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        // Use a large default limit if no count specified
        let limit = count.unwrap_or(i64::MAX);

        let mut stmt = conn.prepare(
            "SELECT entry_ms, entry_seq, data FROM streams
             WHERE key_id = ?1
             AND (entry_ms > ?2 OR (entry_ms = ?2 AND entry_seq >= ?3))
             AND (entry_ms < ?4 OR (entry_ms = ?4 AND entry_seq <= ?5))
             ORDER BY entry_ms DESC, entry_seq DESC
             LIMIT ?6",
        )?;

        let entries: Vec<StreamEntry> = stmt
            .query_map(
                params![key_id, start.ms, start.seq, end.ms, end.seq, limit],
                |row| {
                    let ms: i64 = row.get(0)?;
                    let seq: i64 = row.get(1)?;
                    let data: Vec<u8> = row.get(2)?;
                    Ok(StreamEntry::new(
                        StreamId::new(ms, seq),
                        Self::decode_stream_fields(&data),
                    ))
                },
            )?
            .filter_map(|r| r.ok())
            .collect();

        Ok(entries)
    }

    /// XREAD [COUNT count] STREAMS key [key ...] id [id ...]
    /// Returns entries from multiple streams starting after the given IDs
    pub fn xread(
        &self,
        keys: &[&str],
        ids: &[StreamId],
        count: Option<i64>,
    ) -> Result<Vec<(String, Vec<StreamEntry>)>> {
        if keys.len() != ids.len() {
            return Err(KvError::SyntaxError);
        }

        self.maybe_autovacuum();
        let mut results = Vec::new();

        for (key, id) in keys.iter().zip(ids.iter()) {
            // Get entries after the given ID (exclusive)
            let start = if id.seq == i64::MAX {
                StreamId::new(id.ms + 1, 0)
            } else {
                StreamId::new(id.ms, id.seq + 1)
            };
            let entries = self.xrange(key, start, StreamId::max(), count)?;
            if !entries.is_empty() {
                results.push(((*key).to_string(), entries));
            }
        }

        Ok(results)
    }

    /// XTRIM key MAXLEN|MINID [=|~] threshold
    pub fn xtrim(
        &self,
        key: &str,
        maxlen: Option<i64>,
        minid: Option<StreamId>,
        _approximate: bool,
    ) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let deleted = if let Some(max) = maxlen {
            self.trim_stream_maxlen(&conn, key_id, max, _approximate)?
        } else if let Some(min) = minid {
            self.trim_stream_minid(&conn, key_id, min)?
        } else {
            0
        };

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(deleted)
    }

    /// XDEL key id [id ...] - delete specific entries
    pub fn xdel(&self, key: &str, ids: &[StreamId]) -> Result<i64> {
        if ids.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let mut deleted = 0i64;
        for id in ids {
            let count = conn.execute(
                "DELETE FROM streams WHERE key_id = ?1 AND entry_ms = ?2 AND entry_seq = ?3",
                params![key_id, id.ms, id.seq],
            )?;
            deleted += count as i64;
        }

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(deleted)
    }

    /// XINFO STREAM key - get stream info
    pub fn xinfo_stream(&self, key: &str) -> Result<Option<StreamInfo>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        // Get length
        let length: i64 = conn.query_row(
            "SELECT COUNT(*) FROM streams WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        // Get last generated ID
        let last_id = self.get_last_stream_id(&conn, key_id);

        // Get first entry
        let first_entry: Option<StreamEntry> = conn
            .query_row(
                "SELECT entry_ms, entry_seq, data FROM streams WHERE key_id = ?1 ORDER BY entry_ms ASC, entry_seq ASC LIMIT 1",
                params![key_id],
                |row| {
                    let ms: i64 = row.get(0)?;
                    let seq: i64 = row.get(1)?;
                    let data: Vec<u8> = row.get(2)?;
                    Ok(StreamEntry::new(StreamId::new(ms, seq), Self::decode_stream_fields(&data)))
                },
            )
            .ok();

        // Get last entry
        let last_entry: Option<StreamEntry> = conn
            .query_row(
                "SELECT entry_ms, entry_seq, data FROM streams WHERE key_id = ?1 ORDER BY entry_ms DESC, entry_seq DESC LIMIT 1",
                params![key_id],
                |row| {
                    let ms: i64 = row.get(0)?;
                    let seq: i64 = row.get(1)?;
                    let data: Vec<u8> = row.get(2)?;
                    Ok(StreamEntry::new(StreamId::new(ms, seq), Self::decode_stream_fields(&data)))
                },
            )
            .ok();

        Ok(Some(StreamInfo {
            length,
            radix_tree_keys: 0,
            radix_tree_nodes: 0,
            last_generated_id: last_id,
            first_entry,
            last_entry,
        }))
    }

    // ==================== Consumer Group Operations ====================

    /// XGROUP CREATE key groupname id|$ [MKSTREAM]
    /// Creates a consumer group for a stream
    pub fn xgroup_create(
        &self,
        key: &str,
        group: &str,
        id: StreamId,
        mkstream: bool,
    ) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Check if stream exists
        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => {
                if mkstream {
                    // Create empty stream
                    self.create_stream_key(&conn, key)?
                } else {
                    return Err(KvError::NoSuchKey);
                }
            }
        };

        // Check if group already exists
        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM stream_groups WHERE key_id = ?1 AND name = ?2",
                params![key_id, group],
                |_| Ok(true),
            )
            .unwrap_or(false);

        if exists {
            return Err(KvError::BusyGroup);
        }

        // Resolve StreamId::max() (representing "$") to the actual last entry ID
        let resolved_id = if id.ms == i64::MAX && id.seq == i64::MAX {
            self.get_last_stream_id(&conn, key_id)
        } else {
            id
        };

        // Create the group
        conn.execute(
            "INSERT INTO stream_groups (key_id, name, last_ms, last_seq) VALUES (?1, ?2, ?3, ?4)",
            params![key_id, group, resolved_id.ms, resolved_id.seq],
        )?;

        Ok(true)
    }

    /// XGROUP DESTROY key groupname
    /// Destroys a consumer group
    pub fn xgroup_destroy(&self, key: &str, group: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(false),
        };

        let deleted = conn.execute(
            "DELETE FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
        )?;

        Ok(deleted > 0)
    }

    /// XGROUP SETID key groupname id|$
    /// Sets the last delivered ID for a consumer group
    pub fn xgroup_setid(&self, key: &str, group: &str, id: StreamId) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Err(KvError::NoSuchKey),
        };

        let updated = conn.execute(
            "UPDATE stream_groups SET last_ms = ?1, last_seq = ?2 WHERE key_id = ?3 AND name = ?4",
            params![id.ms, id.seq, key_id, group],
        )?;

        if updated == 0 {
            return Err(KvError::NoGroup);
        }

        Ok(true)
    }

    /// XGROUP CREATECONSUMER key groupname consumername
    /// Creates a consumer in a consumer group
    pub fn xgroup_createconsumer(&self, key: &str, group: &str, consumer: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Err(KvError::NoSuchKey),
        };

        // Get group_id
        let group_id: i64 = match conn.query_row(
            "SELECT id FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
            |row| row.get(0),
        ) {
            Ok(id) => id,
            Err(_) => return Err(KvError::NoGroup),
        };

        // Check if consumer exists
        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM stream_consumers WHERE group_id = ?1 AND name = ?2",
                params![group_id, consumer],
                |_| Ok(true),
            )
            .unwrap_or(false);

        if exists {
            return Ok(false); // Consumer already exists
        }

        // Create consumer
        conn.execute(
            "INSERT INTO stream_consumers (group_id, name, seen_time) VALUES (?1, ?2, ?3)",
            params![group_id, consumer, now],
        )?;

        Ok(true)
    }

    /// XGROUP DELCONSUMER key groupname consumername
    /// Deletes a consumer from a consumer group
    /// Returns the number of pending entries that were deleted
    pub fn xgroup_delconsumer(&self, key: &str, group: &str, consumer: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Err(KvError::NoSuchKey),
        };

        // Get group_id
        let group_id: i64 = match conn.query_row(
            "SELECT id FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
            |row| row.get(0),
        ) {
            Ok(id) => id,
            Err(_) => return Err(KvError::NoGroup),
        };

        // Count pending entries for this consumer
        let pending_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM stream_pending WHERE group_id = ?1 AND consumer = ?2",
                params![group_id, consumer],
                |row| row.get(0),
            )
            .unwrap_or(0);

        // Delete pending entries for this consumer
        conn.execute(
            "DELETE FROM stream_pending WHERE group_id = ?1 AND consumer = ?2",
            params![group_id, consumer],
        )?;

        // Delete consumer
        conn.execute(
            "DELETE FROM stream_consumers WHERE group_id = ?1 AND name = ?2",
            params![group_id, consumer],
        )?;

        Ok(pending_count)
    }

    /// Helper: Get or create a consumer in a group
    fn get_or_create_consumer(
        &self,
        conn: &Connection,
        group_id: i64,
        consumer: &str,
    ) -> Result<i64> {
        let now = Self::now_ms();

        // Try to get existing consumer
        let result = conn.query_row(
            "SELECT id FROM stream_consumers WHERE group_id = ?1 AND name = ?2",
            params![group_id, consumer],
            |row| row.get(0),
        );

        match result {
            Ok(id) => {
                // Update seen_time
                conn.execute(
                    "UPDATE stream_consumers SET seen_time = ?1 WHERE id = ?2",
                    params![now, id],
                )?;
                Ok(id)
            }
            Err(_) => {
                // Create new consumer
                conn.execute(
                    "INSERT INTO stream_consumers (group_id, name, seen_time) VALUES (?1, ?2, ?3)",
                    params![group_id, consumer, now],
                )?;
                Ok(conn.last_insert_rowid())
            }
        }
    }

    /// Helper: Get group info (id, last_ms, last_seq) for a stream
    fn get_group_info(
        &self,
        conn: &Connection,
        key_id: i64,
        group: &str,
    ) -> Result<Option<(i64, i64, i64)>> {
        let result = conn.query_row(
            "SELECT id, last_ms, last_seq FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok(info) => Ok(Some(info)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Helper: Get stream entry by stream_id (ms, seq)
    fn get_stream_entry_id(
        &self,
        conn: &Connection,
        key_id: i64,
        stream_id: &StreamId,
    ) -> Option<i64> {
        conn.query_row(
            "SELECT id FROM streams WHERE key_id = ?1 AND entry_ms = ?2 AND entry_seq = ?3",
            params![key_id, stream_id.ms, stream_id.seq],
            |row| row.get(0),
        )
        .ok()
    }

    /// XREADGROUP GROUP group consumer [COUNT count] [NOACK] STREAMS key [key ...] id [id ...]
    /// Reads from streams as part of a consumer group
    pub fn xreadgroup(
        &self,
        group: &str,
        consumer: &str,
        keys: &[&str],
        ids: &[&str], // ">" means new, other IDs mean pending
        count: Option<i64>,
        noack: bool,
    ) -> Result<Vec<(String, Vec<StreamEntry>)>> {
        if keys.len() != ids.len() {
            return Err(KvError::SyntaxError);
        }

        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();
        let mut results = Vec::new();

        for (key, id_str) in keys.iter().zip(ids.iter()) {
            let key_id = match self.get_stream_key_id(&conn, key)? {
                Some(id) => id,
                None => continue,
            };

            let (group_id, last_ms, last_seq) = match self.get_group_info(&conn, key_id, group)? {
                Some(info) => info,
                None => return Err(KvError::NoGroup),
            };

            // Ensure consumer exists
            self.get_or_create_consumer(&conn, group_id, consumer)?;

            let entries: Vec<StreamEntry> = if *id_str == ">" {
                // Read new entries (after last_delivered_id)
                let start = StreamId::new(last_ms, last_seq.saturating_add(1));

                let limit = count.unwrap_or(i64::MAX);

                let mut stmt = conn.prepare(
                    "SELECT id, entry_ms, entry_seq, data FROM streams
                     WHERE key_id = ?1
                     AND (entry_ms > ?2 OR (entry_ms = ?2 AND entry_seq >= ?3))
                     ORDER BY entry_ms ASC, entry_seq ASC
                     LIMIT ?4",
                )?;

                let entries: Vec<(i64, StreamEntry)> = stmt
                    .query_map(params![key_id, start.ms, start.seq, limit], |row| {
                        let db_id: i64 = row.get(0)?;
                        let ms: i64 = row.get(1)?;
                        let seq: i64 = row.get(2)?;
                        let data: Vec<u8> = row.get(3)?;
                        Ok((
                            db_id,
                            StreamEntry::new(
                                StreamId::new(ms, seq),
                                Self::decode_stream_fields(&data),
                            ),
                        ))
                    })?
                    .filter_map(|r| r.ok())
                    .collect();

                // Update last_delivered_id and add to pending (unless NOACK)
                // Safety: we check is_empty() above, but use if-let to avoid unwrap
                if let Some(last_entry) = entries.last() {
                    conn.execute(
                        "UPDATE stream_groups SET last_ms = ?1, last_seq = ?2 WHERE id = ?3",
                        params![last_entry.1.id.ms, last_entry.1.id.seq, group_id],
                    )?;

                    if !noack {
                        for (db_id, _entry) in &entries {
                            conn.execute(
                                "INSERT OR REPLACE INTO stream_pending
                                 (key_id, group_id, entry_id, consumer, delivered_at, delivery_count)
                                 VALUES (?1, ?2, ?3, ?4, ?5, 1)",
                                params![key_id, group_id, db_id, consumer, now],
                            )?;
                        }
                    }
                }

                entries.into_iter().map(|(_, e)| e).collect()
            } else {
                // Read pending entries for this consumer (re-delivery)
                let start_id = if *id_str == "0" || *id_str == "0-0" {
                    StreamId::min()
                } else {
                    match StreamId::parse(id_str) {
                        Some(id) => id,
                        None => return Err(KvError::SyntaxError),
                    }
                };

                let limit = count.unwrap_or(i64::MAX);

                // Get pending entries for this consumer
                let mut stmt = conn.prepare(
                    "SELECT s.id, s.entry_ms, s.entry_seq, s.data, sp.id as pending_id
                     FROM stream_pending sp
                     JOIN streams s ON s.id = sp.entry_id
                     WHERE sp.group_id = ?1 AND sp.consumer = ?2
                     AND (s.entry_ms > ?3 OR (s.entry_ms = ?3 AND s.entry_seq >= ?4))
                     ORDER BY s.entry_ms ASC, s.entry_seq ASC
                     LIMIT ?5",
                )?;

                let entries: Vec<(i64, StreamEntry, i64)> = stmt
                    .query_map(
                        params![group_id, consumer, start_id.ms, start_id.seq, limit],
                        |row| {
                            let db_id: i64 = row.get(0)?;
                            let ms: i64 = row.get(1)?;
                            let seq: i64 = row.get(2)?;
                            let data: Vec<u8> = row.get(3)?;
                            let pending_id: i64 = row.get(4)?;
                            Ok((
                                db_id,
                                StreamEntry::new(
                                    StreamId::new(ms, seq),
                                    Self::decode_stream_fields(&data),
                                ),
                                pending_id,
                            ))
                        },
                    )?
                    .filter_map(|r| r.ok())
                    .collect();

                // Update delivery count and time
                for (_, _, pending_id) in &entries {
                    conn.execute(
                        "UPDATE stream_pending SET delivered_at = ?1, delivery_count = delivery_count + 1 WHERE id = ?2",
                        params![now, pending_id],
                    )?;
                }

                entries.into_iter().map(|(_, e, _)| e).collect()
            };

            if !entries.is_empty() {
                results.push(((*key).to_string(), entries));
            }
        }

        Ok(results)
    }

    /// XACK key group id [id ...]
    /// Acknowledges messages, removing them from the pending list
    pub fn xack(&self, key: &str, group: &str, ids: &[StreamId]) -> Result<i64> {
        if ids.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let group_id: i64 = match conn.query_row(
            "SELECT id FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
            |row| row.get(0),
        ) {
            Ok(id) => id,
            Err(_) => return Ok(0), // Group doesn't exist
        };

        let mut acked = 0i64;
        for id in ids {
            // Find the stream entry id
            if let Some(entry_id) = self.get_stream_entry_id(&conn, key_id, id) {
                let deleted = conn.execute(
                    "DELETE FROM stream_pending WHERE group_id = ?1 AND entry_id = ?2",
                    params![group_id, entry_id],
                )?;
                acked += deleted as i64;
            }
        }

        Ok(acked)
    }

    /// XPENDING key group [[IDLE min-idle-time] start end count [consumer]]
    /// Returns pending entries info
    pub fn xpending_summary(&self, key: &str, group: &str) -> Result<PendingSummary> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => {
                return Ok(PendingSummary {
                    count: 0,
                    smallest_id: None,
                    largest_id: None,
                    consumers: vec![],
                })
            }
        };

        let group_id: i64 = match conn.query_row(
            "SELECT id FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
            |row| row.get(0),
        ) {
            Ok(id) => id,
            Err(_) => return Err(KvError::NoGroup),
        };

        // Get total count
        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM stream_pending WHERE group_id = ?1",
            params![group_id],
            |row| row.get(0),
        )?;

        if count == 0 {
            return Ok(PendingSummary {
                count: 0,
                smallest_id: None,
                largest_id: None,
                consumers: vec![],
            });
        }

        // Get smallest ID
        let smallest_id: Option<StreamId> = conn
            .query_row(
                "SELECT s.entry_ms, s.entry_seq FROM stream_pending sp
             JOIN streams s ON s.id = sp.entry_id
             WHERE sp.group_id = ?1
             ORDER BY s.entry_ms ASC, s.entry_seq ASC LIMIT 1",
                params![group_id],
                |row| Ok(StreamId::new(row.get(0)?, row.get(1)?)),
            )
            .ok();

        // Get largest ID
        let largest_id: Option<StreamId> = conn
            .query_row(
                "SELECT s.entry_ms, s.entry_seq FROM stream_pending sp
             JOIN streams s ON s.id = sp.entry_id
             WHERE sp.group_id = ?1
             ORDER BY s.entry_ms DESC, s.entry_seq DESC LIMIT 1",
                params![group_id],
                |row| Ok(StreamId::new(row.get(0)?, row.get(1)?)),
            )
            .ok();

        // Get per-consumer counts
        let mut stmt = conn.prepare(
            "SELECT consumer, COUNT(*) FROM stream_pending WHERE group_id = ?1 GROUP BY consumer",
        )?;
        let consumers: Vec<(String, i64)> = stmt
            .query_map(params![group_id], |row| Ok((row.get(0)?, row.get(1)?)))?
            .filter_map(|r| r.ok())
            .collect();

        Ok(PendingSummary {
            count,
            smallest_id,
            largest_id,
            consumers,
        })
    }

    /// XPENDING key group [IDLE min-idle-time] start end count [consumer]
    /// Returns detailed pending entries
    pub fn xpending_range(
        &self,
        key: &str,
        group: &str,
        start: StreamId,
        end: StreamId,
        count: i64,
        consumer: Option<&str>,
        idle_time: Option<i64>,
    ) -> Result<Vec<PendingEntry>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let group_id: i64 = match conn.query_row(
            "SELECT id FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
            |row| row.get(0),
        ) {
            Ok(id) => id,
            Err(_) => return Err(KvError::NoGroup),
        };

        // Build query based on options
        let (sql, params_vec): (String, Vec<Box<dyn rusqlite::ToSql>>) =
            if let Some(c) = consumer {
                if let Some(idle) = idle_time {
                    let idle_cutoff = now - idle;
                    (
                    "SELECT s.entry_ms, s.entry_seq, sp.consumer, sp.delivered_at, sp.delivery_count
                     FROM stream_pending sp
                     JOIN streams s ON s.id = sp.entry_id
                     WHERE sp.group_id = ?1 AND sp.consumer = ?2 AND sp.delivered_at <= ?3
                     AND (s.entry_ms > ?4 OR (s.entry_ms = ?4 AND s.entry_seq >= ?5))
                     AND (s.entry_ms < ?6 OR (s.entry_ms = ?6 AND s.entry_seq <= ?7))
                     ORDER BY s.entry_ms ASC, s.entry_seq ASC
                     LIMIT ?8".to_string(),
                    vec![
                        Box::new(group_id) as Box<dyn rusqlite::ToSql>,
                        Box::new(c.to_string()),
                        Box::new(idle_cutoff),
                        Box::new(start.ms),
                        Box::new(start.seq),
                        Box::new(end.ms),
                        Box::new(end.seq),
                        Box::new(count),
                    ],
                )
                } else {
                    (
                    "SELECT s.entry_ms, s.entry_seq, sp.consumer, sp.delivered_at, sp.delivery_count
                     FROM stream_pending sp
                     JOIN streams s ON s.id = sp.entry_id
                     WHERE sp.group_id = ?1 AND sp.consumer = ?2
                     AND (s.entry_ms > ?3 OR (s.entry_ms = ?3 AND s.entry_seq >= ?4))
                     AND (s.entry_ms < ?5 OR (s.entry_ms = ?5 AND s.entry_seq <= ?6))
                     ORDER BY s.entry_ms ASC, s.entry_seq ASC
                     LIMIT ?7".to_string(),
                    vec![
                        Box::new(group_id) as Box<dyn rusqlite::ToSql>,
                        Box::new(c.to_string()),
                        Box::new(start.ms),
                        Box::new(start.seq),
                        Box::new(end.ms),
                        Box::new(end.seq),
                        Box::new(count),
                    ],
                )
                }
            } else if let Some(idle) = idle_time {
                let idle_cutoff = now - idle;
                (
                "SELECT s.entry_ms, s.entry_seq, sp.consumer, sp.delivered_at, sp.delivery_count
                 FROM stream_pending sp
                 JOIN streams s ON s.id = sp.entry_id
                 WHERE sp.group_id = ?1 AND sp.delivered_at <= ?2
                 AND (s.entry_ms > ?3 OR (s.entry_ms = ?3 AND s.entry_seq >= ?4))
                 AND (s.entry_ms < ?5 OR (s.entry_ms = ?5 AND s.entry_seq <= ?6))
                 ORDER BY s.entry_ms ASC, s.entry_seq ASC
                 LIMIT ?7".to_string(),
                vec![
                    Box::new(group_id) as Box<dyn rusqlite::ToSql>,
                    Box::new(idle_cutoff),
                    Box::new(start.ms),
                    Box::new(start.seq),
                    Box::new(end.ms),
                    Box::new(end.seq),
                    Box::new(count),
                ],
            )
            } else {
                (
                "SELECT s.entry_ms, s.entry_seq, sp.consumer, sp.delivered_at, sp.delivery_count
                 FROM stream_pending sp
                 JOIN streams s ON s.id = sp.entry_id
                 WHERE sp.group_id = ?1
                 AND (s.entry_ms > ?2 OR (s.entry_ms = ?2 AND s.entry_seq >= ?3))
                 AND (s.entry_ms < ?4 OR (s.entry_ms = ?4 AND s.entry_seq <= ?5))
                 ORDER BY s.entry_ms ASC, s.entry_seq ASC
                 LIMIT ?6".to_string(),
                vec![
                    Box::new(group_id) as Box<dyn rusqlite::ToSql>,
                    Box::new(start.ms),
                    Box::new(start.seq),
                    Box::new(end.ms),
                    Box::new(end.seq),
                    Box::new(count),
                ],
            )
            };

        let mut stmt = conn.prepare(&sql)?;
        let params_refs: Vec<&dyn rusqlite::ToSql> =
            params_vec.iter().map(|p| p.as_ref()).collect();

        let entries: Vec<PendingEntry> = stmt
            .query_map(params_refs.as_slice(), |row| {
                let ms: i64 = row.get(0)?;
                let seq: i64 = row.get(1)?;
                let consumer: String = row.get(2)?;
                let delivered_at: i64 = row.get(3)?;
                let delivery_count: i64 = row.get(4)?;
                Ok(PendingEntry {
                    id: StreamId::new(ms, seq),
                    consumer,
                    idle: now - delivered_at,
                    delivery_count,
                })
            })?
            .filter_map(|r| r.ok())
            .collect();

        Ok(entries)
    }

    /// XCLAIM key group consumer min-idle-time id [id ...] [IDLE ms] [TIME ms] [RETRYCOUNT count] [FORCE] [JUSTID]
    /// Claims pending entries and transfers them to a different consumer
    pub fn xclaim(
        &self,
        key: &str,
        group: &str,
        consumer: &str,
        min_idle_time: i64,
        ids: &[StreamId],
        idle_ms: Option<i64>,
        time_ms: Option<i64>,
        retry_count: Option<i64>,
        force: bool,
        justid: bool,
    ) -> Result<Vec<StreamEntry>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let group_id: i64 = match conn.query_row(
            "SELECT id FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
            |row| row.get(0),
        ) {
            Ok(id) => id,
            Err(_) => return Err(KvError::NoGroup),
        };

        // Ensure consumer exists
        self.get_or_create_consumer(&conn, group_id, consumer)?;

        let idle_cutoff = now - min_idle_time;
        let new_delivered_at = time_ms.unwrap_or(now);
        let new_idle = if let Some(idle) = idle_ms {
            now - idle
        } else {
            new_delivered_at
        };

        let mut claimed = Vec::new();

        for id in ids {
            // Get the stream entry
            let entry_result: std::result::Result<(i64, Vec<u8>), _> = conn.query_row(
                "SELECT id, data FROM streams WHERE key_id = ?1 AND entry_ms = ?2 AND entry_seq = ?3",
                params![key_id, id.ms, id.seq],
                |row| Ok((row.get(0)?, row.get(1)?)),
            );

            let (entry_id, data) = match entry_result {
                Ok((eid, d)) => (eid, d),
                Err(_) => continue, // Entry doesn't exist
            };

            // Check if entry is in pending list and meets idle requirement
            let pending_info: Option<(i64, i64, i64)> = conn
                .query_row(
                    "SELECT id, delivered_at, delivery_count FROM stream_pending
                 WHERE group_id = ?1 AND entry_id = ?2",
                    params![group_id, entry_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .ok();

            match pending_info {
                Some((pending_id, delivered_at, old_count)) => {
                    // Check if idle enough
                    if delivered_at > idle_cutoff && !force {
                        continue; // Not idle enough
                    }

                    // Update pending entry
                    let new_count = retry_count.unwrap_or(old_count + 1);
                    conn.execute(
                        "UPDATE stream_pending SET consumer = ?1, delivered_at = ?2, delivery_count = ?3 WHERE id = ?4",
                        params![consumer, new_idle, new_count, pending_id],
                    )?;
                }
                None => {
                    // Entry not in pending list
                    if force {
                        // Add to pending list
                        let new_count = retry_count.unwrap_or(1);
                        conn.execute(
                            "INSERT INTO stream_pending (key_id, group_id, entry_id, consumer, delivered_at, delivery_count)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                            params![key_id, group_id, entry_id, consumer, new_idle, new_count],
                        )?;
                    } else {
                        continue;
                    }
                }
            }

            if !justid {
                claimed.push(StreamEntry::new(*id, Self::decode_stream_fields(&data)));
            } else {
                claimed.push(StreamEntry::new(*id, vec![]));
            }
        }

        Ok(claimed)
    }

    /// XAUTOCLAIM key group consumer min-idle-time start [COUNT count] [JUSTID]
    /// Automatically claims pending entries that have been idle for at least min-idle-time
    /// Returns (entries, next_cursor) where next_cursor is the ID to use for the next XAUTOCLAIM call
    pub fn xautoclaim(
        &self,
        key: &str,
        group: &str,
        consumer: &str,
        min_idle_time: i64,
        start: StreamId,
        count: Option<i64>,
        justid: bool,
    ) -> Result<(Vec<StreamEntry>, StreamId)> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok((vec![], StreamId::new(0, 0))),
        };

        let group_id: i64 = match conn.query_row(
            "SELECT id FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
            |row| row.get(0),
        ) {
            Ok(id) => id,
            Err(_) => return Err(KvError::NoGroup),
        };

        // Ensure consumer exists
        self.get_or_create_consumer(&conn, group_id, consumer)?;

        let limit = count.unwrap_or(100); // Default to 100 like Redis
        let idle_cutoff = now - min_idle_time;

        // Find pending entries that meet the idle time requirement
        let sql = "SELECT s.entry_ms, s.entry_seq, s.data, sp.id, sp.delivered_at, sp.delivery_count
                   FROM stream_pending sp
                   JOIN streams s ON s.id = sp.entry_id
                   WHERE sp.group_id = ?1 AND sp.delivered_at <= ?2
                   AND (s.entry_ms > ?3 OR (s.entry_ms = ?3 AND s.entry_seq >= ?4))
                   ORDER BY s.entry_ms ASC, s.entry_seq ASC
                   LIMIT ?5";

        let mut stmt = conn.prepare(sql)?;
        let rows = stmt.query_map(
            params![group_id, idle_cutoff, start.ms, start.seq, limit],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,     // entry_ms
                    row.get::<_, i64>(1)?,     // entry_seq
                    row.get::<_, Vec<u8>>(2)?, // data
                    row.get::<_, i64>(3)?,     // pending_id
                    row.get::<_, i64>(4)?,     // delivered_at
                    row.get::<_, i64>(5)?,     // delivery_count
                ))
            },
        )?;

        let mut claimed = Vec::new();
        let mut next_cursor = StreamId::new(0, 0);

        for row_result in rows {
            let (entry_ms, entry_seq, data, pending_id, _delivered_at, old_count) = row_result?;

            let entry_id = StreamId::new(entry_ms, entry_seq);

            // Update pending entry to transfer to new consumer
            conn.execute(
                "UPDATE stream_pending SET consumer = ?1, delivered_at = ?2, delivery_count = ?3 WHERE id = ?4",
                params![consumer, now, old_count + 1, pending_id],
            )?;

            // Add to claimed results
            if !justid {
                claimed.push(StreamEntry::new(entry_id, Self::decode_stream_fields(&data)));
            } else {
                claimed.push(StreamEntry::new(entry_id, vec![]));
            }

            // Track the last entry ID for the cursor
            next_cursor = entry_id;
        }

        // If we got fewer results than requested, return 0-0 to indicate no more entries
        if claimed.len() < limit as usize {
            next_cursor = StreamId::new(0, 0);
        }

        Ok((claimed, next_cursor))
    }

    /// XINFO GROUPS key - get consumer groups for a stream
    pub fn xinfo_groups(&self, key: &str) -> Result<Vec<ConsumerGroupInfo>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let mut stmt = conn.prepare(
            "SELECT sg.id, sg.name, sg.last_ms, sg.last_seq FROM stream_groups sg WHERE sg.key_id = ?1",
        )?;

        let groups: Vec<(i64, String, i64, i64)> = stmt
            .query_map(params![key_id], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })?
            .filter_map(|r| r.ok())
            .collect();

        let mut result = Vec::new();
        for (group_id, name, last_ms, last_seq) in groups {
            // Count consumers
            let consumers: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM stream_consumers WHERE group_id = ?1",
                    params![group_id],
                    |row| row.get(0),
                )
                .unwrap_or(0);

            // Count pending
            let pending: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM stream_pending WHERE group_id = ?1",
                    params![group_id],
                    |row| row.get(0),
                )
                .unwrap_or(0);

            result.push(ConsumerGroupInfo {
                name,
                consumers,
                pending,
                last_delivered_id: StreamId::new(last_ms, last_seq),
            });
        }

        Ok(result)
    }

    /// XINFO CONSUMERS key groupname - get consumers in a group
    pub fn xinfo_consumers(&self, key: &str, group: &str) -> Result<Vec<ConsumerInfo>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Err(KvError::NoSuchKey),
        };

        let group_id: i64 = match conn.query_row(
            "SELECT id FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
            |row| row.get(0),
        ) {
            Ok(id) => id,
            Err(_) => return Err(KvError::NoGroup),
        };

        let mut stmt = conn.prepare(
            "SELECT sc.name, sc.seen_time FROM stream_consumers sc WHERE sc.group_id = ?1",
        )?;

        let consumers: Vec<(String, i64)> = stmt
            .query_map(params![group_id], |row| Ok((row.get(0)?, row.get(1)?)))?
            .filter_map(|r| r.ok())
            .collect();

        let mut result = Vec::new();
        for (name, seen_time) in consumers {
            // Count pending for this consumer
            let pending: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM stream_pending WHERE group_id = ?1 AND consumer = ?2",
                    params![group_id, name],
                    |row| row.get(0),
                )
                .unwrap_or(0);

            result.push(ConsumerInfo {
                name: name.clone(),
                pending,
                idle: now - seen_time,
            });
        }

        Ok(result)
    }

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
                Some(dl) => std::cmp::min(dl - tokio::time::Instant::now(), Duration::from_millis(100)),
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
                Some(dl) => std::cmp::min(dl - tokio::time::Instant::now(), Duration::from_millis(100)),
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
                // Propagate WRONGTYPE errors (matches Redis behavior)
                let values = self.lpop(key, Some(1))?;
                if !values.is_empty() {
                    return Ok(Some(((*key).to_string(), values[0].clone())));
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
                // Propagate WRONGTYPE errors (matches Redis behavior)
                let values = self.rpop(key, Some(1))?;
                if !values.is_empty() {
                    return Ok(Some(((*key).to_string(), values[0].clone())));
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
            // Try immediate read
            if let Ok(results) = self.xread(keys, ids, count) {
                if !results.is_empty() {
                    return Ok(results);
                }
            }

            // Check timeout
            if tokio::time::Instant::now() >= deadline {
                return Ok(vec![]);
            }

            // Subscribe to all keys and wait for any notification with short timeout
            let mut receivers = Vec::new();
            for key in keys {
                receivers.push(self.subscribe_key(key).await);
            }

            // Wait for the first notification or a short sleep (100ms)
            let remaining = deadline - tokio::time::Instant::now();
            let wait_duration = std::cmp::min(remaining, Duration::from_millis(100));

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
            // Try immediate read
            if let Ok(results) = self.xreadgroup(group, consumer, keys, ids, count, noack) {
                if !results.is_empty() {
                    return Ok(results);
                }
            }

            // Check timeout
            if tokio::time::Instant::now() >= deadline {
                return Ok(vec![]);
            }

            // Subscribe to all keys and wait for any notification with short timeout
            let mut receivers = Vec::new();
            for key in keys {
                receivers.push(self.subscribe_key(key).await);
            }

            // Wait for the first notification or a short sleep (100ms)
            let remaining = deadline - tokio::time::Instant::now();
            let wait_duration = std::cmp::min(remaining, Duration::from_millis(100));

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
            // Try immediate read
            let results = self.xread(keys, ids, count)?;
            if !results.is_empty() {
                return Ok(results);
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
            // Try immediate read
            let results = self.xreadgroup(group, consumer, keys, ids, count, noack)?;
            if !results.is_empty() {
                return Ok(results);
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

    // ===== Session 17.2: Configuration Methods =====

    /// Enable history tracking globally for all databases
    pub fn history_enable_global(&self, retention: RetentionType) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let retention_type = retention.as_str();
        let retention_value = match retention {
            RetentionType::Unlimited => None,
            RetentionType::Time(ms) => Some(ms),
            RetentionType::Count(n) => Some(n),
        };

        conn.execute(
            "INSERT OR REPLACE INTO history_config (level, target, enabled, retention_type, retention_value)
             VALUES ('global', '*', 1, ?, ?)",
            params![retention_type, retention_value],
        )?;
        Ok(())
    }

    /// Enable history tracking for a specific database
    pub fn history_enable_database(&self, db_num: i32, retention: RetentionType) -> Result<()> {
        if !(0..=15).contains(&db_num) {
            return Err(KvError::SyntaxError);
        }
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let target = db_num.to_string();
        let retention_type = retention.as_str();
        let retention_value = match retention {
            RetentionType::Unlimited => None,
            RetentionType::Time(ms) => Some(ms),
            RetentionType::Count(n) => Some(n),
        };

        conn.execute(
            "INSERT OR REPLACE INTO history_config (level, target, enabled, retention_type, retention_value)
             VALUES ('database', ?, 1, ?, ?)",
            params![target, retention_type, retention_value],
        )?;
        Ok(())
    }

    /// Enable history tracking for a specific key
    pub fn history_enable_key(&self, key: &str, retention: RetentionType) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let target = format!("{}:{}", self.selected_db, key);
        let retention_type = retention.as_str();
        let retention_value = match retention {
            RetentionType::Unlimited => None,
            RetentionType::Time(ms) => Some(ms),
            RetentionType::Count(n) => Some(n),
        };

        conn.execute(
            "INSERT OR REPLACE INTO history_config (level, target, enabled, retention_type, retention_value)
             VALUES ('key', ?, 1, ?, ?)",
            params![target, retention_type, retention_value],
        )?;
        Ok(())
    }

    /// Disable history tracking globally
    pub fn history_disable_global(&self) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "UPDATE history_config SET enabled = 0 WHERE level = 'global' AND target = '*'",
            [],
        )?;
        Ok(())
    }

    /// Disable history tracking for a specific database
    pub fn history_disable_database(&self, db_num: i32) -> Result<()> {
        if !(0..=15).contains(&db_num) {
            return Err(KvError::SyntaxError);
        }
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let target = db_num.to_string();
        conn.execute(
            "UPDATE history_config SET enabled = 0 WHERE level = 'database' AND target = ?",
            params![target],
        )?;
        Ok(())
    }

    /// Disable history tracking for a specific key
    pub fn history_disable_key(&self, key: &str) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let target = format!("{}:{}", self.selected_db, key);
        conn.execute(
            "UPDATE history_config SET enabled = 0 WHERE level = 'key' AND target = ?",
            params![target],
        )?;
        Ok(())
    }

    /// Check if history is enabled for a key (three-tier lookup: key > db > global)
    pub fn is_history_enabled(&self, key: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // First check key-level config
        let key_target = format!("{}:{}", self.selected_db, key);
        let key_enabled: Option<bool> = conn
            .query_row(
                "SELECT enabled FROM history_config WHERE level = 'key' AND target = ? LIMIT 1",
                params![key_target],
                |row| row.get(0),
            )
            .optional()?;

        if let Some(enabled) = key_enabled {
            return Ok(enabled);
        }

        // Fall back to database-level config
        let db_enabled: Option<bool> = conn
            .query_row(
                "SELECT enabled FROM history_config WHERE level = 'database' AND target = ? LIMIT 1",
                params![self.selected_db.to_string()],
                |row| row.get(0),
            )
            .optional()?;

        if let Some(enabled) = db_enabled {
            return Ok(enabled);
        }

        // Fall back to global config
        let global_enabled: Option<bool> = conn
            .query_row(
                "SELECT enabled FROM history_config WHERE level = 'global' AND target = '*' LIMIT 1",
                params![],
                |row| row.get(0),
            )
            .optional()?;

        Ok(global_enabled.unwrap_or(false))
    }

    // ===== Session 17.3: Recording & Retention =====

    /// Get the current version number for a key (create if doesn't exist)
    fn get_or_create_key_id(&self, db: i32, key: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Try to get existing key
        if let Ok(key_id) = conn.query_row(
            "SELECT id FROM keys WHERE db = ? AND key = ? LIMIT 1",
            params![db, key],
            |row| row.get(0),
        ) {
            return Ok(key_id);
        }

        // Create new key entry if it doesn't exist
        conn.execute(
            "INSERT INTO keys (db, key, type, created_at, version) VALUES (?, ?, ?, ?, 1)",
            params![db, key, 0, Self::now_ms()],
        )?;

        let key_id = conn.last_insert_rowid();
        Ok(key_id)
    }

    /// Get the next version number for a key
    fn increment_version(&self, key_id: i64) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        // Use COALESCE to handle NULL when there are no history entries
        let version: i64 = conn.query_row(
            "SELECT COALESCE(MAX(version_num), 0) FROM key_history WHERE key_id = ?",
            params![key_id],
            |row| row.get(0),
        )?;

        Ok(version + 1)
    }

    /// Record a history entry for an operation
    fn record_history(
        &self,
        db: i32,
        key: &str,
        operation: &str,
        data_snapshot: Option<Vec<u8>>,
    ) -> Result<()> {
        // Check if history is enabled
        if !self.is_history_enabled(key)? {
            return Ok(());
        }

        // Get key_id and version BEFORE acquiring the main lock to avoid deadlock
        let key_id = self.get_or_create_key_id(db, key)?;
        let version = self.increment_version(key_id)?;
        let timestamp_ms = Self::now_ms();

        {
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

            // Get current key type from the keys table
            let key_type: i32 = conn
                .query_row(
                    "SELECT type FROM keys WHERE id = ?",
                    params![key_id],
                    |row| row.get(0),
                )
                .unwrap_or(0);

            conn.execute(
                "INSERT INTO key_history (key_id, db, key, key_type, version_num, operation, timestamp_ms, data_snapshot)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                params![key_id, db, key, key_type, version, operation, timestamp_ms, data_snapshot],
            )?;
        }

        // Apply retention policy (needs its own lock scope)
        self.apply_retention_policy(db, key)?;

        Ok(())
    }

    /// Apply retention policy to a key's history
    fn apply_retention_policy(&self, db: i32, key: &str) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get the key's ID
        let key_id: Option<i64> = conn
            .query_row(
                "SELECT id FROM keys WHERE db = ? AND key = ? LIMIT 1",
                params![db, key],
                |row| row.get(0),
            )
            .optional()?;

        let key_id = match key_id {
            Some(id) => id,
            None => return Ok(()),
        };

        // Check key-level retention first
        let key_target = format!("{}:{}", db, key);
        let key_retention: Option<(String, Option<i64>)> = conn
            .query_row(
                "SELECT retention_type, retention_value FROM history_config WHERE level = 'key' AND target = ?",
                params![key_target],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;

        if let Some((retention_type, retention_value)) = key_retention {
            match retention_type.as_str() {
                "time" => {
                    let cutoff = Self::now_ms() - retention_value.unwrap_or(0);
                    conn.execute(
                        "DELETE FROM key_history WHERE key_id = ? AND timestamp_ms < ?",
                        params![key_id, cutoff],
                    )?;
                }
                "count" => {
                    let count = retention_value.unwrap_or(100);
                    conn.execute(
                        "DELETE FROM key_history WHERE key_id = ? AND version_num <= (
                            SELECT COALESCE(MAX(version_num) - ?, 0) FROM key_history WHERE key_id = ?
                        )",
                        params![key_id, count - 1, key_id],
                    )?;
                }
                _ => {} // unlimited
            }
            return Ok(());
        }

        // Fall back to database-level retention
        let db_retention: Option<(String, Option<i64>)> = conn
            .query_row(
                "SELECT retention_type, retention_value FROM history_config WHERE level = 'database' AND target = ?",
                params![db.to_string()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;

        if let Some((retention_type, retention_value)) = db_retention {
            match retention_type.as_str() {
                "time" => {
                    let cutoff = Self::now_ms() - retention_value.unwrap_or(0);
                    conn.execute(
                        "DELETE FROM key_history WHERE key_id = ? AND timestamp_ms < ?",
                        params![key_id, cutoff],
                    )?;
                }
                "count" => {
                    let count = retention_value.unwrap_or(100);
                    conn.execute(
                        "DELETE FROM key_history WHERE key_id = ? AND version_num <= (
                            SELECT COALESCE(MAX(version_num) - ?, 0) FROM key_history WHERE key_id = ?
                        )",
                        params![key_id, count - 1, key_id],
                    )?;
                }
                _ => {} // unlimited
            }
            return Ok(());
        }

        // Fall back to global retention
        let global_retention: Option<(String, Option<i64>)> = conn
            .query_row(
                "SELECT retention_type, retention_value FROM history_config WHERE level = 'global' AND target = '*'",
                params![],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;

        if let Some((retention_type, retention_value)) = global_retention {
            match retention_type.as_str() {
                "time" => {
                    let cutoff = Self::now_ms() - retention_value.unwrap_or(0);
                    conn.execute(
                        "DELETE FROM key_history WHERE key_id = ? AND timestamp_ms < ?",
                        params![key_id, cutoff],
                    )?;
                }
                "count" => {
                    let count = retention_value.unwrap_or(100);
                    conn.execute(
                        "DELETE FROM key_history WHERE key_id = ? AND version_num <= (
                            SELECT COALESCE(MAX(version_num) - ?, 0) FROM key_history WHERE key_id = ?
                        )",
                        params![key_id, count - 1, key_id],
                    )?;
                }
                _ => {} // unlimited
            }
        }

        Ok(())
    }

    // ===== Session 17.4: Query Methods =====

    /// Get history entries for a key with optional filters
    pub fn history_get(
        &self,
        key: &str,
        limit: Option<i64>,
        since: Option<i64>,
        until: Option<i64>,
    ) -> Result<Vec<HistoryEntry>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        match (since, until, limit) {
            (Some(s), Some(u), Some(l)) => {
                let mut stmt = conn.prepare(
                    "SELECT id, key_id, db, key, key_type, version_num, operation, timestamp_ms, data_snapshot, expire_at
                     FROM key_history WHERE db = ? AND key = ? AND timestamp_ms >= ? AND timestamp_ms <= ?
                     ORDER BY timestamp_ms ASC LIMIT ?")?;
                Self::query_to_history_entries(&mut stmt, params![self.selected_db, key, s, u, l])
            }
            (Some(s), Some(u), None) => {
                let mut stmt = conn.prepare(
                    "SELECT id, key_id, db, key, key_type, version_num, operation, timestamp_ms, data_snapshot, expire_at
                     FROM key_history WHERE db = ? AND key = ? AND timestamp_ms >= ? AND timestamp_ms <= ?
                     ORDER BY timestamp_ms ASC")?;
                Self::query_to_history_entries(&mut stmt, params![self.selected_db, key, s, u])
            }
            (Some(s), None, Some(l)) => {
                let mut stmt = conn.prepare(
                    "SELECT id, key_id, db, key, key_type, version_num, operation, timestamp_ms, data_snapshot, expire_at
                     FROM key_history WHERE db = ? AND key = ? AND timestamp_ms >= ?
                     ORDER BY timestamp_ms ASC LIMIT ?")?;
                Self::query_to_history_entries(&mut stmt, params![self.selected_db, key, s, l])
            }
            (Some(s), None, None) => {
                let mut stmt = conn.prepare(
                    "SELECT id, key_id, db, key, key_type, version_num, operation, timestamp_ms, data_snapshot, expire_at
                     FROM key_history WHERE db = ? AND key = ? AND timestamp_ms >= ?
                     ORDER BY timestamp_ms ASC")?;
                Self::query_to_history_entries(&mut stmt, params![self.selected_db, key, s])
            }
            (None, Some(u), Some(l)) => {
                let mut stmt = conn.prepare(
                    "SELECT id, key_id, db, key, key_type, version_num, operation, timestamp_ms, data_snapshot, expire_at
                     FROM key_history WHERE db = ? AND key = ? AND timestamp_ms <= ?
                     ORDER BY timestamp_ms ASC LIMIT ?")?;
                Self::query_to_history_entries(&mut stmt, params![self.selected_db, key, u, l])
            }
            (None, Some(u), None) => {
                let mut stmt = conn.prepare(
                    "SELECT id, key_id, db, key, key_type, version_num, operation, timestamp_ms, data_snapshot, expire_at
                     FROM key_history WHERE db = ? AND key = ? AND timestamp_ms <= ?
                     ORDER BY timestamp_ms ASC")?;
                Self::query_to_history_entries(&mut stmt, params![self.selected_db, key, u])
            }
            (None, None, Some(l)) => {
                let mut stmt = conn.prepare(
                    "SELECT id, key_id, db, key, key_type, version_num, operation, timestamp_ms, data_snapshot, expire_at
                     FROM key_history WHERE db = ? AND key = ?
                     ORDER BY timestamp_ms ASC LIMIT ?")?;
                Self::query_to_history_entries(&mut stmt, params![self.selected_db, key, l])
            }
            (None, None, None) => {
                let mut stmt = conn.prepare(
                    "SELECT id, key_id, db, key, key_type, version_num, operation, timestamp_ms, data_snapshot, expire_at
                     FROM key_history WHERE db = ? AND key = ?
                     ORDER BY timestamp_ms ASC")?;
                Self::query_to_history_entries(&mut stmt, params![self.selected_db, key])
            }
        }
    }

    /// Helper to convert query results to HistoryEntry vec
    fn query_to_history_entries(
        stmt: &mut rusqlite::Statement,
        params: impl rusqlite::Params,
    ) -> Result<Vec<HistoryEntry>> {
        let entries = stmt.query_map(params, |row| {
            Ok(HistoryEntry {
                id: row.get(0)?,
                key_id: row.get(1)?,
                db: row.get(2)?,
                key: row.get(3)?,
                key_type: KeyType::from_i32(row.get(4)?).unwrap_or(KeyType::String),
                version_num: row.get(5)?,
                operation: row.get(6)?,
                timestamp_ms: row.get(7)?,
                data_snapshot: row.get::<_, Option<Vec<u8>>>(8)?,
                expire_at: row.get::<_, Option<i64>>(9)?,
            })
        })?;

        let mut results = Vec::new();
        for entry in entries {
            results.push(entry?);
        }
        Ok(results)
    }

    /// Get the value of a key at a specific point in time (time-travel query)
    pub fn history_get_at(&self, key: &str, timestamp: i64) -> Result<Option<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Use nested Option to handle: outer = row exists, inner = data_snapshot value
        let snapshot: Option<Option<Vec<u8>>> = conn
            .query_row(
                "SELECT data_snapshot FROM key_history
                 WHERE db = ? AND key = ? AND timestamp_ms <= ?
                 ORDER BY timestamp_ms DESC LIMIT 1",
                params![self.selected_db, key, timestamp],
                |row| row.get::<_, Option<Vec<u8>>>(0),
            )
            .optional()?;

        // Flatten: None (no row) or Some(None) (row with NULL) both become None
        Ok(snapshot.flatten())
    }

    /// List keys that have history tracking enabled
    pub fn history_list_keys(&self, pattern: Option<&str>) -> Result<Vec<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let mut query = "SELECT DISTINCT key FROM key_history WHERE db = ?".to_string();

        if let Some(pat) = pattern {
            query.push_str(" AND key GLOB ?");
            let mut stmt = conn.prepare(&query)?;
            let keys = stmt.query_map(params![self.selected_db, pat], |row| row.get(0))?;

            let mut results = Vec::new();
            for key in keys {
                results.push(key?);
            }
            Ok(results)
        } else {
            let mut stmt = conn.prepare(&query)?;
            let keys = stmt.query_map(params![self.selected_db], |row| row.get(0))?;

            let mut results = Vec::new();
            for key in keys {
                results.push(key?);
            }
            Ok(results)
        }
    }

    /// Get statistics about history for a key or globally
    pub fn history_stats(&self, key: Option<&str>) -> Result<HistoryStats> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let (total, oldest, newest, storage) = if let Some(k) = key {
            let row = conn.query_row(
                "SELECT COUNT(*), MIN(timestamp_ms), MAX(timestamp_ms), COALESCE(SUM(LENGTH(data_snapshot)), 0)
                 FROM key_history WHERE db = ? AND key = ?",
                params![self.selected_db, k],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Option<i64>>(1)?, row.get::<_, Option<i64>>(2)?, row.get::<_, i64>(3)?)),
            )?;
            (row.0, row.1, row.2, row.3)
        } else {
            let row = conn.query_row(
                "SELECT COUNT(*), MIN(timestamp_ms), MAX(timestamp_ms), COALESCE(SUM(LENGTH(data_snapshot)), 0)
                 FROM key_history WHERE db = ?",
                params![self.selected_db],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Option<i64>>(1)?, row.get::<_, Option<i64>>(2)?, row.get::<_, i64>(3)?)),
            )?;
            (row.0, row.1, row.2, row.3)
        };

        use crate::types::HistoryStats;
        Ok(HistoryStats::new(total, oldest, newest, storage))
    }

    /// Clear history entries for a key before an optional timestamp
    pub fn history_clear_key(&self, key: &str, before: Option<i64>) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        if let Some(timestamp) = before {
            conn.execute(
                "DELETE FROM key_history WHERE db = ? AND key = ? AND timestamp_ms < ?",
                params![self.selected_db, key, timestamp],
            )?;
        } else {
            conn.execute(
                "DELETE FROM key_history WHERE db = ? AND key = ?",
                params![self.selected_db, key],
            )?;
        }

        Ok(conn.changes() as i64)
    }

    /// Prune all history entries before a given timestamp
    pub fn history_prune(&self, before_timestamp: i64) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        conn.execute(
            "DELETE FROM key_history WHERE timestamp_ms < ?",
            params![before_timestamp],
        )?;

        Ok(conn.changes() as i64)
    }

    // ===== Session 24.1: Full-Text Search =====

    /// Enable FTS globally (all databases)
    pub fn fts_enable_global(&self) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "INSERT OR REPLACE INTO fts_settings (level, target, enabled) VALUES ('global', '*', 1)",
            [],
        )?;
        Ok(())
    }

    /// Enable FTS for a specific database (0-15)
    pub fn fts_enable_database(&self, db_num: i32) -> Result<()> {
        if !(0..=15).contains(&db_num) {
            return Err(KvError::SyntaxError);
        }
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "INSERT OR REPLACE INTO fts_settings (level, target, enabled) VALUES ('database', ?, 1)",
            params![db_num.to_string()],
        )?;
        Ok(())
    }

    /// Enable FTS for keys matching a glob pattern
    pub fn fts_enable_pattern(&self, pattern: &str) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let target = format!("{}:{}", self.selected_db, pattern);
        conn.execute(
            "INSERT OR REPLACE INTO fts_settings (level, target, enabled) VALUES ('pattern', ?, 1)",
            params![target],
        )?;
        Ok(())
    }

    /// Enable FTS for a specific key
    pub fn fts_enable_key(&self, key: &str) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let target = format!("{}:{}", self.selected_db, key);
        conn.execute(
            "INSERT OR REPLACE INTO fts_settings (level, target, enabled) VALUES ('key', ?, 1)",
            params![target],
        )?;
        Ok(())
    }

    /// Disable FTS globally
    pub fn fts_disable_global(&self) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "UPDATE fts_settings SET enabled = 0 WHERE level = 'global' AND target = '*'",
            [],
        )?;
        Ok(())
    }

    /// Disable FTS for a specific database
    pub fn fts_disable_database(&self, db_num: i32) -> Result<()> {
        if !(0..=15).contains(&db_num) {
            return Err(KvError::SyntaxError);
        }
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "UPDATE fts_settings SET enabled = 0 WHERE level = 'database' AND target = ?",
            params![db_num.to_string()],
        )?;
        Ok(())
    }

    /// Disable FTS for a specific pattern
    pub fn fts_disable_pattern(&self, pattern: &str) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let target = format!("{}:{}", self.selected_db, pattern);
        conn.execute(
            "UPDATE fts_settings SET enabled = 0 WHERE level = 'pattern' AND target = ?",
            params![target],
        )?;
        Ok(())
    }

    /// Disable FTS for a specific key
    pub fn fts_disable_key(&self, key: &str) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let target = format!("{}:{}", self.selected_db, key);
        conn.execute(
            "UPDATE fts_settings SET enabled = 0 WHERE level = 'key' AND target = ?",
            params![target],
        )?;
        Ok(())
    }

    /// Check if FTS is enabled for a specific key (four-tier lookup)
    pub fn is_fts_enabled(&self, key: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // 1. Check key-level config
        let key_target = format!("{}:{}", self.selected_db, key);
        let key_enabled: Option<bool> = conn
            .query_row(
                "SELECT enabled FROM fts_settings WHERE level = 'key' AND target = ? LIMIT 1",
                params![key_target],
                |row| row.get(0),
            )
            .optional()?;

        if let Some(enabled) = key_enabled {
            return Ok(enabled);
        }

        // 2. Check pattern-level configs (match glob patterns)
        let mut stmt = conn.prepare(
            "SELECT target, enabled FROM fts_settings WHERE level = 'pattern' AND target LIKE ?",
        )?;
        let db_prefix = format!("{}:%", self.selected_db);
        let patterns: Vec<(String, bool)> = stmt
            .query_map(params![db_prefix], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
            })?
            .filter_map(|r| r.ok())
            .collect();

        // Check if key matches any pattern (strip db prefix from target)
        for (target, enabled) in patterns {
            if let Some(pattern) = target.strip_prefix(&format!("{}:", self.selected_db)) {
                if glob_match(pattern, key) {
                    return Ok(enabled);
                }
            }
        }

        // 3. Check database-level config
        let db_enabled: Option<bool> = conn
            .query_row(
                "SELECT enabled FROM fts_settings WHERE level = 'database' AND target = ? LIMIT 1",
                params![self.selected_db.to_string()],
                |row| row.get(0),
            )
            .optional()?;

        if let Some(enabled) = db_enabled {
            return Ok(enabled);
        }

        // 4. Fall back to global config
        let global_enabled: Option<bool> = conn
            .query_row(
                "SELECT enabled FROM fts_settings WHERE level = 'global' AND target = '*' LIMIT 1",
                params![],
                |row| row.get(0),
            )
            .optional()?;

        Ok(global_enabled.unwrap_or(false))
    }

    /// Index a key's content in FTS (internal, called on SET when FTS enabled)
    pub fn fts_index(&self, key: &str, content: &[u8]) -> Result<()> {
        // Only index if FTS is enabled for this key
        if !self.is_fts_enabled(key)? {
            return Ok(());
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get or create key_id
        let key_id: Option<i64> = conn
            .query_row(
                "SELECT id FROM keys WHERE db = ? AND key = ? LIMIT 1",
                params![self.selected_db, key],
                |row| row.get(0),
            )
            .optional()?;

        let key_id = match key_id {
            Some(id) => id,
            None => return Ok(()), // Key doesn't exist yet, will be indexed on actual SET
        };

        // Convert content to string for FTS indexing
        let content_str = String::from_utf8_lossy(content);

        // Check if already indexed
        let existing_rowid: Option<i64> = conn
            .query_row(
                "SELECT rowid FROM fts_keys WHERE db = ? AND key = ? LIMIT 1",
                params![self.selected_db, key],
                |row| row.get(0),
            )
            .optional()?;

        if let Some(rowid) = existing_rowid {
            // Update existing index
            conn.execute(
                "UPDATE fts SET key_text = ?, content = ? WHERE rowid = ?",
                params![key, content_str.as_ref(), rowid],
            )?;
        } else {
            // Insert new FTS entry
            conn.execute(
                "INSERT INTO fts (key_text, content) VALUES (?, ?)",
                params![key, content_str.as_ref()],
            )?;
            let rowid = conn.last_insert_rowid();
            // Map rowid to key_id
            conn.execute(
                "INSERT INTO fts_keys (rowid, key_id, db, key) VALUES (?, ?, ?, ?)",
                params![rowid, key_id, self.selected_db, key],
            )?;
        }

        Ok(())
    }

    /// Remove a key from the FTS index (called on DEL)
    pub fn fts_deindex(&self, key: &str) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get rowid from fts_keys
        let rowid: Option<i64> = conn
            .query_row(
                "SELECT rowid FROM fts_keys WHERE db = ? AND key = ? LIMIT 1",
                params![self.selected_db, key],
                |row| row.get(0),
            )
            .optional()?;

        if let Some(rowid) = rowid {
            // Delete from FTS (contentless, so just delete the metadata)
            conn.execute("DELETE FROM fts WHERE rowid = ?", params![rowid])?;
            conn.execute("DELETE FROM fts_keys WHERE rowid = ?", params![rowid])?;
        }

        Ok(())
    }

    /// Search FTS index
    pub fn fts_search(
        &self,
        query: &str,
        limit: Option<i64>,
        highlight: bool,
    ) -> Result<Vec<FtsResult>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let limit = limit.unwrap_or(10);

        let sql = if highlight {
            // Use highlight() function for snippets
            "SELECT fk.db, fk.key, s.value, bm25(fts) as rank,
                    highlight(fts, 1, '<b>', '</b>') as snippet
             FROM fts
             JOIN fts_keys fk ON fts.rowid = fk.rowid
             JOIN keys k ON fk.key_id = k.id
             JOIN strings s ON k.id = s.key_id
             WHERE fts MATCH ? AND fk.db = ?
             ORDER BY rank
             LIMIT ?"
        } else {
            "SELECT fk.db, fk.key, s.value, bm25(fts) as rank, NULL as snippet
             FROM fts
             JOIN fts_keys fk ON fts.rowid = fk.rowid
             JOIN keys k ON fk.key_id = k.id
             JOIN strings s ON k.id = s.key_id
             WHERE fts MATCH ? AND fk.db = ?
             ORDER BY rank
             LIMIT ?"
        };

        let mut stmt = conn.prepare(sql)?;
        let results: Vec<FtsResult> = stmt
            .query_map(params![query, self.selected_db, limit], |row| {
                let db: i32 = row.get(0)?;
                let key: String = row.get(1)?;
                let content: Vec<u8> = row.get(2)?;
                let rank: f64 = row.get(3)?;
                let snippet: Option<String> = row.get(4)?;
                let mut result = FtsResult::new(db, key, content, rank);
                result.snippet = snippet;
                Ok(result)
            })?
            .filter_map(|r| r.ok())
            .collect();

        Ok(results)
    }

    /// Reindex a specific key (force re-indexing)
    pub fn fts_reindex_key(&self, key: &str) -> Result<bool> {
        // Get current value
        let value = self.get(key)?;
        if let Some(v) = value {
            // Remove and re-add to FTS
            self.fts_deindex(key)?;
            // Temporarily force-enable for this operation
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

            // Get key_id
            let key_id: Option<i64> = conn
                .query_row(
                    "SELECT id FROM keys WHERE db = ? AND key = ? LIMIT 1",
                    params![self.selected_db, key],
                    |row| row.get(0),
                )
                .optional()?;

            if let Some(key_id) = key_id {
                let content_str = String::from_utf8_lossy(&v);
                conn.execute(
                    "INSERT INTO fts (key_text, content) VALUES (?, ?)",
                    params![key, content_str.as_ref()],
                )?;
                let rowid = conn.last_insert_rowid();
                conn.execute(
                    "INSERT INTO fts_keys (rowid, key_id, db, key) VALUES (?, ?, ?, ?)",
                    params![rowid, key_id, self.selected_db, key],
                )?;
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Get FTS statistics
    pub fn fts_info(&self) -> Result<FtsStats> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Count indexed keys in current database
        let indexed_keys: i64 = conn.query_row(
            "SELECT COUNT(*) FROM fts_keys WHERE db = ?",
            params![self.selected_db],
            |row| row.get(0),
        )?;

        // Get total tokens (approximate via FTS metadata if available)
        // FTS5 doesn't expose token count directly, so we estimate
        let total_tokens: i64 = 0; // Placeholder - would need custom implementation

        // Get storage bytes (approximate)
        let storage_bytes: i64 = conn
            .query_row(
                "SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()",
                [],
                |row| row.get(0),
            )
            .unwrap_or(0);

        let mut stats = FtsStats::new(indexed_keys, total_tokens, storage_bytes);

        // Get all FTS configs for current db
        let mut stmt = conn.prepare(
            "SELECT id, level, target, enabled, created_at FROM fts_settings ORDER BY level, target"
        )?;
        let configs: Vec<crate::types::FtsConfig> = stmt
            .query_map([], |row| {
                let id: i64 = row.get(0)?;
                let level_str: String = row.get(1)?;
                let target: String = row.get(2)?;
                let enabled: bool = row.get(3)?;
                let created_at: i64 = row.get(4)?;

                let level = match level_str.as_str() {
                    "global" => FtsLevel::Global,
                    "database" => {
                        let db_num: i32 = target.parse().unwrap_or(0);
                        FtsLevel::Database(db_num)
                    }
                    "pattern" => FtsLevel::Pattern(target.clone()),
                    "key" => FtsLevel::Key,
                    _ => FtsLevel::Global,
                };

                Ok(crate::types::FtsConfig {
                    id,
                    level,
                    target,
                    enabled,
                    created_at,
                })
            })?
            .filter_map(|r| r.ok())
            .collect();

        stats.configs = configs;
        Ok(stats)
    }

    // ============================================================================
    // RediSearch-Compatible Methods (Session 23)
    // ============================================================================

    /// Create a RediSearch-compatible index
    /// FT.CREATE index ON HASH|JSON PREFIX n prefix... SCHEMA field type...
    pub fn ft_create(
        &self,
        name: &str,
        on_type: crate::types::FtOnType,
        prefixes: &[&str],
        schema: &[crate::types::FtField],
    ) -> Result<()> {
        use crate::types::FtFieldType;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Check if index already exists
        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM ft_indexes WHERE name = ? LIMIT 1",
                params![name],
                |_| Ok(true),
            )
            .optional()?
            .unwrap_or(false);

        if exists {
            return Err(KvError::Other(format!("Index already exists: {}", name)));
        }

        // Serialize prefixes and schema to JSON
        let prefixes_json =
            serde_json::to_string(&prefixes.iter().map(|s| s.to_string()).collect::<Vec<_>>())
                .map_err(|e| KvError::Other(e.to_string()))?;

        let schema_json: Vec<serde_json::Value> = schema
            .iter()
            .map(|f| {
                serde_json::json!({
                    "name": f.name,
                    "type": f.field_type.as_str(),
                    "sortable": f.sortable,
                    "noindex": f.noindex,
                    "nostem": f.nostem,
                    "weight": f.weight,
                    "separator": f.separator.to_string(),
                    "case_sensitive": f.case_sensitive,
                    "tokenizer": f.tokenizer.as_str(),
                })
            })
            .collect();
        let schema_str =
            serde_json::to_string(&schema_json).map_err(|e| KvError::Other(e.to_string()))?;

        // Insert index definition
        conn.execute(
            "INSERT INTO ft_indexes (name, on_type, prefixes, schema, language, created_at)
             VALUES (?, ?, ?, ?, 'english', ?)",
            params![
                name,
                on_type.as_str(),
                prefixes_json,
                schema_str,
                Self::now_ms()
            ],
        )?;

        let index_id = conn.last_insert_rowid();

        // Create dynamic FTS5 table for this index's TEXT fields
        let text_fields: Vec<&crate::types::FtField> = schema
            .iter()
            .filter(|f| matches!(f.field_type, FtFieldType::Text))
            .collect();

        if !text_fields.is_empty() {
            // Create FTS5 table with columns for each TEXT field
            let columns: Vec<String> = text_fields.iter().map(|f| format!("\"{}\"", f.name)).collect();

            // Use the tokenizer from the first TEXT field (all TEXT fields in an index share the same tokenizer)
            let tokenizer_clause = text_fields[0].tokenizer.to_fts5_clause();

            let create_fts = format!(
                "CREATE VIRTUAL TABLE IF NOT EXISTS fts_idx_{} USING fts5({}, content='', contentless_delete=1, {})",
                index_id,
                columns.join(", "),
                tokenizer_clause
            );
            conn.execute(&create_fts, [])?;
        }

        Ok(())
    }

    /// Index a document into all matching FTS5 indexes
    /// Supports both HASH and JSON document types
    /// Called automatically after HSET/JSON.SET updates a document
    pub fn ft_index_document(&self, key: &str, key_id: i64) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get the key type to determine how to extract fields
        let key_type: Option<i32> = conn
            .query_row(
                "SELECT type FROM keys WHERE id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?;

        let key_type = match key_type {
            Some(t) => t,
            None => return Ok(()), // Key doesn't exist
        };

        // Branch based on key type
        if key_type == KeyType::Hash as i32 {
            self.ft_index_hash_document(&conn, key, key_id)
        } else if key_type == KeyType::Json as i32 {
            self.ft_index_json_document(&conn, key, key_id)
        } else {
            // Other types don't support FTS indexing
            Ok(())
        }
    }

    /// Index a HASH document into matching FTS5 indexes
    fn ft_index_hash_document(&self, conn: &Connection, key: &str, key_id: i64) -> Result<()> {
        // Find all HASH indexes that match this key's prefix
        let mut stmt = conn.prepare(
            "SELECT id, prefixes, schema FROM ft_indexes WHERE on_type = 'HASH'"
        )?;

        let matching_indexes: Vec<(i64, Vec<String>, Vec<serde_json::Value>)> = stmt
            .query_map([], |row| {
                let id: i64 = row.get(0)?;
                let prefixes_json: String = row.get(1)?;
                let schema_json: String = row.get(2)?;
                Ok((id, prefixes_json, schema_json))
            })?
            .filter_map(|r| r.ok())
            .filter_map(|(id, prefixes_json, schema_json)| {
                let prefixes: Vec<String> = serde_json::from_str(&prefixes_json).ok()?;
                let schema: Vec<serde_json::Value> = serde_json::from_str(&schema_json).ok()?;
                // Check if key matches any prefix
                if prefixes.iter().any(|p| key.starts_with(p)) {
                    Some((id, prefixes, schema))
                } else {
                    None
                }
            })
            .collect();

        if matching_indexes.is_empty() {
            return Ok(());
        }

        // Get all hash fields for this key
        let mut fields_stmt = conn.prepare("SELECT field, value FROM hashes WHERE key_id = ?")?;
        let fields: HashMap<String, Vec<u8>> = fields_stmt
            .query_map(params![key_id], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })?
            .filter_map(|r| r.ok())
            .collect();

        // Index into each matching FTS5 table
        for (index_id, _prefixes, schema_values) in matching_indexes {
            self.ft_index_into_fts5(conn, index_id, key_id, &schema_values, |field_name| {
                fields
                    .get(field_name)
                    .and_then(|v| std::str::from_utf8(v).ok())
                    .unwrap_or("")
                    .to_string()
            })?;
        }

        Ok(())
    }

    /// Index a JSON document into matching FTS5 indexes
    fn ft_index_json_document(&self, conn: &Connection, key: &str, key_id: i64) -> Result<()> {
        // Find all JSON indexes that match this key's prefix
        let mut stmt = conn.prepare(
            "SELECT id, prefixes, schema FROM ft_indexes WHERE on_type = 'JSON'"
        )?;

        let matching_indexes: Vec<(i64, Vec<String>, Vec<serde_json::Value>)> = stmt
            .query_map([], |row| {
                let id: i64 = row.get(0)?;
                let prefixes_json: String = row.get(1)?;
                let schema_json: String = row.get(2)?;
                Ok((id, prefixes_json, schema_json))
            })?
            .filter_map(|r| r.ok())
            .filter_map(|(id, prefixes_json, schema_json)| {
                let prefixes: Vec<String> = serde_json::from_str(&prefixes_json).ok()?;
                let schema: Vec<serde_json::Value> = serde_json::from_str(&schema_json).ok()?;
                // Check if key matches any prefix
                if prefixes.iter().any(|p| key.starts_with(p)) {
                    Some((id, prefixes, schema))
                } else {
                    None
                }
            })
            .collect();

        if matching_indexes.is_empty() {
            return Ok(());
        }

        // Get the JSON document
        let doc_bytes: Vec<u8> = match conn
            .query_row(
                "SELECT value FROM json_docs WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .optional()?
        {
            Some(bytes) => bytes,
            None => return Ok(()), // No document to index
        };

        let doc: JsonValue = match serde_json::from_slice(&doc_bytes) {
            Ok(v) => v,
            Err(_) => return Ok(()), // Invalid JSON, skip indexing
        };

        // Index into each matching FTS5 table
        for (index_id, _prefixes, schema_values) in matching_indexes {
            self.ft_index_into_fts5(conn, index_id, key_id, &schema_values, |field_name| {
                // Field name is a JSONPath (e.g., "$.name" or "$.address.city")
                // For JSON indexes, extract value using JSONPath
                Self::extract_json_field_value(&doc, field_name)
            })?;
        }

        Ok(())
    }

    /// Extract a text value from a JSON document using a JSONPath field name
    fn extract_json_field_value(doc: &JsonValue, field_name: &str) -> String {
        // Normalize the path (field_name might be "$.name" or just "name")
        let normalized = Self::normalize_json_path(field_name);

        // Parse and query the path
        let json_path = match JsonPath::parse(&normalized) {
            Ok(p) => p,
            Err(_) => return String::new(),
        };

        let results = json_path.query(doc);

        if results.is_empty() {
            return String::new();
        }

        // Get the first result and convert to string
        if let Some(first) = results.iter().next() {
            match first {
                JsonValue::String(s) => s.clone(),
                JsonValue::Number(n) => n.to_string(),
                JsonValue::Bool(b) => b.to_string(),
                JsonValue::Null => String::new(),
                // For arrays/objects, serialize to JSON string
                other => serde_json::to_string(other).unwrap_or_default(),
            }
        } else {
            String::new()
        }
    }

    /// Common helper to index into an FTS5 table
    fn ft_index_into_fts5<F>(
        &self,
        conn: &Connection,
        index_id: i64,
        key_id: i64,
        schema_values: &[serde_json::Value],
        get_field_value: F,
    ) -> Result<()>
    where
        F: Fn(&str) -> String,
    {
        // Parse schema to get TEXT field names
        let text_fields: Vec<String> = schema_values
            .iter()
            .filter_map(|v| {
                let name = v.get("name")?.as_str()?;
                let type_str = v.get("type")?.as_str()?;
                if type_str == "TEXT" {
                    Some(name.to_string())
                } else {
                    None
                }
            })
            .collect();

        if text_fields.is_empty() {
            return Ok(());
        }

        // Build column values for FTS5 insert
        let mut values: Vec<String> = Vec::new();
        for field_name in &text_fields {
            values.push(get_field_value(field_name));
        }

        // Use key_id as rowid for deterministic updates
        // First try to delete existing entry, then insert
        let delete_sql = format!("DELETE FROM fts_idx_{} WHERE rowid = ?", index_id);
        let _ = conn.execute(&delete_sql, params![key_id]);

        let columns: Vec<String> = text_fields.iter().map(|f| format!("\"{}\"", f)).collect();
        let placeholders: Vec<&str> = text_fields.iter().map(|_| "?").collect();
        let insert_sql = format!(
            "INSERT INTO fts_idx_{}(rowid, {}) VALUES (?, {})",
            index_id,
            columns.join(", "),
            placeholders.join(", ")
        );

        // Build params: rowid, then field values
        let mut params_vec: Vec<Box<dyn rusqlite::ToSql>> = Vec::new();
        params_vec.push(Box::new(key_id));
        for v in &values {
            params_vec.push(Box::new(v.clone()));
        }

        let params_refs: Vec<&dyn rusqlite::ToSql> = params_vec.iter().map(|b| b.as_ref()).collect();
        conn.execute(&insert_sql, params_refs.as_slice())?;

        // Index VECTOR fields into ft_vector_fields table
        let vector_fields: Vec<(String, u32)> = schema_values
            .iter()
            .filter_map(|v| {
                let name = v.get("name")?.as_str()?;
                let type_str = v.get("type")?.as_str()?;
                if type_str == "VECTOR" {
                    let dim = v.get("vector_options")
                        .and_then(|vo| vo.get("dim"))
                        .and_then(|d| d.as_u64())
                        .unwrap_or(0) as u32;
                    Some((name.to_string(), dim))
                } else {
                    None
                }
            })
            .collect();

        for (field_name, dim) in vector_fields {
            let value_str = get_field_value(&field_name);
            if value_str.is_empty() {
                continue;
            }

            // Parse vector value (JSON array or comma-separated floats)
            if let Some(vec) = Self::parse_vector_value(&value_str) {
                if dim > 0 && vec.len() != dim as usize {
                    continue; // Skip if dimensions don't match
                }
                let embedding = Self::embedding_to_bytes(&vec);
                let dimensions = vec.len() as i64;

                // Delete existing entry, then insert
                conn.execute(
                    "DELETE FROM ft_vector_fields WHERE index_id = ? AND key_id = ? AND field_name = ?",
                    params![index_id, key_id, field_name],
                )?;
                conn.execute(
                    "INSERT INTO ft_vector_fields (index_id, key_id, field_name, embedding, dimensions) VALUES (?, ?, ?, ?, ?)",
                    params![index_id, key_id, field_name, embedding, dimensions],
                )?;
            }
        }

        Ok(())
    }

    /// Parse a vector value from a string (JSON array or comma-separated floats)
    fn parse_vector_value(value: &str) -> Option<Vec<f32>> {
        let value = value.trim();

        // Try JSON array first: [0.1, 0.2, 0.3]
        if value.starts_with('[') {
            if let Ok(vec) = serde_json::from_str::<Vec<f64>>(value) {
                return Some(vec.into_iter().map(|v| v as f32).collect());
            }
        }

        // Try comma-separated: 0.1,0.2,0.3
        let parts: Vec<f32> = value
            .split(',')
            .filter_map(|s| s.trim().parse::<f32>().ok())
            .collect();

        if !parts.is_empty() {
            Some(parts)
        } else {
            None
        }
    }

    /// Convert f32 vector to little-endian bytes
    fn embedding_to_bytes(vec: &[f32]) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(vec.len() * 4);
        for &v in vec {
            bytes.extend_from_slice(&v.to_le_bytes());
        }
        bytes
    }

    /// Convert little-endian bytes back to f32 vector
    fn bytes_to_embedding(bytes: &[u8]) -> Vec<f32> {
        bytes
            .chunks_exact(4)
            .map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]))
            .collect()
    }

    /// Compute similarity between two vectors using the specified distance metric
    fn compute_vector_similarity(a: &[f32], b: &[f32], metric: &crate::types::FtDistanceMetric) -> f64 {
        use crate::types::FtDistanceMetric;

        if a.len() != b.len() || a.is_empty() {
            return 0.0;
        }

        match metric {
            FtDistanceMetric::Cosine => {
                let mut dot = 0.0f64;
                let mut norm_a = 0.0f64;
                let mut norm_b = 0.0f64;
                for i in 0..a.len() {
                    dot += (a[i] as f64) * (b[i] as f64);
                    norm_a += (a[i] as f64) * (a[i] as f64);
                    norm_b += (b[i] as f64) * (b[i] as f64);
                }
                let denom = norm_a.sqrt() * norm_b.sqrt();
                if denom > 0.0 {
                    dot / denom
                } else {
                    0.0
                }
            }
            FtDistanceMetric::L2 => {
                // Return negative L2 distance (so higher = more similar)
                let mut sum = 0.0f64;
                for i in 0..a.len() {
                    let diff = (a[i] as f64) - (b[i] as f64);
                    sum += diff * diff;
                }
                -sum.sqrt()
            }
            FtDistanceMetric::Ip => {
                // Inner product (higher = more similar)
                let mut dot = 0.0f64;
                for i in 0..a.len() {
                    dot += (a[i] as f64) * (b[i] as f64);
                }
                dot
            }
        }
    }

    /// Perform KNN vector similarity search
    /// Returns (key_id, similarity_score) pairs sorted by similarity (descending)
    fn ft_search_knn(
        &self,
        conn: &Connection,
        index_id: i64,
        field_name: &str,
        query_vec: &[f32],
        k: usize,
        distance_metric: &crate::types::FtDistanceMetric,
    ) -> Result<Vec<(i64, f64)>> {
        // Fetch all vectors for the given field in this index
        let mut stmt = conn.prepare(
            "SELECT key_id, embedding FROM ft_vector_fields WHERE index_id = ? AND field_name = ?"
        )?;

        let mut results: Vec<(i64, f64)> = stmt
            .query_map(params![index_id, field_name], |row| {
                let key_id: i64 = row.get(0)?;
                let embedding: Vec<u8> = row.get(1)?;
                Ok((key_id, embedding))
            })?
            .filter_map(|r| r.ok())
            .map(|(key_id, embedding)| {
                let stored_vec = Self::bytes_to_embedding(&embedding);
                let score = Self::compute_vector_similarity(&stored_vec, query_vec, distance_metric);
                (key_id, score)
            })
            .collect();

        // Sort by similarity (descending - higher is better)
        results.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));

        // Take top k results
        results.truncate(k);

        Ok(results)
    }

    /// Remove a document from all matching FTS5 indexes
    /// Called when a hash or JSON key is deleted
    pub fn ft_unindex_document(&self, key: &str, key_id: i64) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Find all indexes (HASH or JSON) that match this key's prefix
        let mut stmt = conn.prepare(
            "SELECT id, prefixes FROM ft_indexes WHERE on_type IN ('HASH', 'JSON')"
        )?;

        let matching_index_ids: Vec<i64> = stmt
            .query_map([], |row| {
                let id: i64 = row.get(0)?;
                let prefixes_json: String = row.get(1)?;
                Ok((id, prefixes_json))
            })?
            .filter_map(|r| r.ok())
            .filter_map(|(id, prefixes_json)| {
                let prefixes: Vec<String> = serde_json::from_str(&prefixes_json).ok()?;
                if prefixes.iter().any(|p| key.starts_with(p)) {
                    Some(id)
                } else {
                    None
                }
            })
            .collect();

        // Delete from each matching FTS5 table and vector fields table
        for index_id in &matching_index_ids {
            let delete_sql = format!("DELETE FROM fts_idx_{} WHERE rowid = ?", index_id);
            let _ = conn.execute(&delete_sql, params![key_id]);
        }

        // Also delete from ft_vector_fields (using key_id directly)
        conn.execute(
            "DELETE FROM ft_vector_fields WHERE key_id = ?",
            params![key_id],
        )?;

        Ok(())
    }

    /// Drop a RediSearch index
    /// FT.DROPINDEX index [DD]
    pub fn ft_dropindex(&self, name: &str, delete_docs: bool) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get index ID
        let index_id: Option<i64> = conn
            .query_row(
                "SELECT id FROM ft_indexes WHERE name = ? LIMIT 1",
                params![name],
                |row| row.get(0),
            )
            .optional()?;

        let index_id = match index_id {
            Some(id) => id,
            None => return Ok(false),
        };

        // Drop the dynamic FTS5 table if it exists
        let drop_fts = format!("DROP TABLE IF EXISTS fts_idx_{}", index_id);
        conn.execute(&drop_fts, [])?;

        // Delete indexed docs if DD flag is set
        if delete_docs {
            // Get all keys that were indexed
            let mut stmt = conn.prepare(
                "SELECT k.key FROM ft_indexed_docs d
                 JOIN keys k ON d.key_id = k.id
                 WHERE d.index_id = ?",
            )?;
            let keys: Vec<String> = stmt
                .query_map(params![index_id], |row| row.get(0))?
                .filter_map(|r| r.ok())
                .collect();

            // Delete the keys
            for key in &keys {
                self.del(&[key.as_str()])?;
            }
        }

        // Delete index (cascade deletes ft_indexed_docs, ft_numeric_fields, ft_tag_fields)
        conn.execute("DELETE FROM ft_indexes WHERE id = ?", params![index_id])?;

        Ok(true)
    }

    /// List all RediSearch indexes
    /// FT._LIST
    pub fn ft_list(&self) -> Result<Vec<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let mut stmt = conn.prepare("SELECT name FROM ft_indexes ORDER BY name")?;
        let names: Vec<String> = stmt
            .query_map([], |row| row.get(0))?
            .filter_map(|r| r.ok())
            .collect();

        Ok(names)
    }

    /// Get info about a RediSearch index
    /// FT.INFO index
    pub fn ft_info(&self, name: &str) -> Result<Option<crate::types::FtIndexInfo>> {
        use crate::types::{FtField, FtFieldType, FtIndexInfo, FtOnType};

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get index definition
        let result: Option<(i64, String, String, String, String, i64)> = conn
            .query_row(
                "SELECT id, name, on_type, prefixes, schema, created_at
                 FROM ft_indexes WHERE name = ? LIMIT 1",
                params![name],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                    ))
                },
            )
            .optional()?;

        let (index_id, index_name, on_type_str, prefixes_json, schema_json, _created_at) =
            match result {
                Some(r) => r,
                None => return Ok(None),
            };

        // Parse on_type
        let on_type = FtOnType::from_str(&on_type_str).unwrap_or(FtOnType::Hash);

        // Parse prefixes
        let prefixes: Vec<String> = serde_json::from_str(&prefixes_json).unwrap_or_default();

        // Parse schema
        let schema_values: Vec<serde_json::Value> =
            serde_json::from_str(&schema_json).unwrap_or_default();
        let schema: Vec<FtField> = schema_values
            .iter()
            .filter_map(|v| {
                let name = v.get("name")?.as_str()?;
                let type_str = v.get("type")?.as_str()?;
                let field_type = FtFieldType::from_str(type_str)?;
                let mut field = FtField::new(name, field_type);
                if let Some(sortable) = v.get("sortable").and_then(|v| v.as_bool()) {
                    field.sortable = sortable;
                }
                if let Some(noindex) = v.get("noindex").and_then(|v| v.as_bool()) {
                    field.noindex = noindex;
                }
                if let Some(nostem) = v.get("nostem").and_then(|v| v.as_bool()) {
                    field.nostem = nostem;
                }
                if let Some(weight) = v.get("weight").and_then(|v| v.as_f64()) {
                    field.weight = weight;
                }
                if let Some(sep) = v
                    .get("separator")
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.chars().next())
                {
                    field.separator = sep;
                }
                if let Some(case_sensitive) = v.get("case_sensitive").and_then(|v| v.as_bool()) {
                    field.case_sensitive = case_sensitive;
                }
                Some(field)
            })
            .collect();

        // Count indexed documents
        let num_docs: i64 = conn.query_row(
            "SELECT COUNT(*) FROM ft_indexed_docs WHERE index_id = ?",
            params![index_id],
            |row| row.get(0),
        )?;

        // Get max doc ID
        let max_doc_id: i64 = conn.query_row(
            "SELECT COALESCE(MAX(id), 0) FROM ft_indexed_docs WHERE index_id = ?",
            params![index_id],
            |row| row.get(0),
        )?;

        Ok(Some(FtIndexInfo {
            name: index_name,
            on_type,
            prefixes,
            schema,
            num_docs,
            num_terms: 0,   // Would need FTS5 vocab query
            num_records: 0, // Would need FTS5 metadata
            inverted_sz_mb: 0.0,
            total_inverted_index_blocks: 0,
            max_doc_id,
        }))
    }

    /// Add a field to an existing index
    /// FT.ALTER index SCHEMA ADD field type [options...]
    pub fn ft_alter(&self, name: &str, field: crate::types::FtField) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get index
        let result: Option<(i64, String)> = conn
            .query_row(
                "SELECT id, schema FROM ft_indexes WHERE name = ? LIMIT 1",
                params![name],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;

        let (index_id, schema_json) = match result {
            Some(r) => r,
            None => return Err(KvError::Other(format!("Unknown index: {}", name))),
        };

        // Parse existing schema
        let mut schema_values: Vec<serde_json::Value> =
            serde_json::from_str(&schema_json).unwrap_or_default();

        // Check if field already exists
        let field_exists = schema_values
            .iter()
            .any(|v| v.get("name").and_then(|n| n.as_str()) == Some(&field.name));

        if field_exists {
            return Err(KvError::Other(format!(
                "Field already exists: {}",
                field.name
            )));
        }

        // Add new field to schema
        schema_values.push(serde_json::json!({
            "name": field.name,
            "type": field.field_type.as_str(),
            "sortable": field.sortable,
            "noindex": field.noindex,
            "nostem": field.nostem,
            "weight": field.weight,
            "separator": field.separator.to_string(),
            "case_sensitive": field.case_sensitive,
        }));

        let new_schema_json =
            serde_json::to_string(&schema_values).map_err(|e| KvError::Other(e.to_string()))?;

        // Update index schema
        conn.execute(
            "UPDATE ft_indexes SET schema = ? WHERE id = ?",
            params![new_schema_json, index_id],
        )?;

        // If it's a TEXT field, we need to alter the FTS5 table (SQLite limitation: can't easily add columns to FTS5)
        // For now, we'll need to recreate the index or handle this differently
        // This is a known limitation of FTS5

        Ok(())
    }

    /// Add or update an alias for an index
    /// FT.ALIASADD alias index
    pub fn ft_aliasadd(&self, alias: &str, index_name: &str) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get index ID
        let index_id: Option<i64> = conn
            .query_row(
                "SELECT id FROM ft_indexes WHERE name = ? LIMIT 1",
                params![index_name],
                |row| row.get(0),
            )
            .optional()?;

        let index_id = match index_id {
            Some(id) => id,
            None => return Err(KvError::Other(format!("Unknown index: {}", index_name))),
        };

        conn.execute(
            "INSERT OR REPLACE INTO ft_aliases (alias, index_id) VALUES (?, ?)",
            params![alias, index_id],
        )?;

        Ok(())
    }

    /// Delete an alias
    /// FT.ALIASDEL alias
    pub fn ft_aliasdel(&self, alias: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute("DELETE FROM ft_aliases WHERE alias = ?", params![alias])?;
        Ok(conn.changes() > 0)
    }

    /// Update an alias to point to a different index
    /// FT.ALIASUPDATE alias index
    pub fn ft_aliasupdate(&self, alias: &str, index_name: &str) -> Result<()> {
        // Same as aliasadd (INSERT OR REPLACE)
        self.ft_aliasadd(alias, index_name)
    }

    /// Add a synonym group
    /// FT.SYNUPDATE index group_id term...
    pub fn ft_synupdate(&self, index_name: &str, group_id: &str, terms: &[&str]) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get index ID
        let index_id: Option<i64> = conn
            .query_row(
                "SELECT id FROM ft_indexes WHERE name = ? LIMIT 1",
                params![index_name],
                |row| row.get(0),
            )
            .optional()?;

        let index_id = match index_id {
            Some(id) => id,
            None => return Err(KvError::Other(format!("Unknown index: {}", index_name))),
        };

        // Insert terms
        for term in terms {
            conn.execute(
                "INSERT OR IGNORE INTO ft_synonyms (index_id, group_id, term) VALUES (?, ?, ?)",
                params![index_id, group_id, term],
            )?;
        }

        Ok(())
    }

    /// Dump all synonym groups for an index
    /// FT.SYNDUMP index
    pub fn ft_syndump(&self, index_name: &str) -> Result<Vec<(String, Vec<String>)>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get index ID
        let index_id: Option<i64> = conn
            .query_row(
                "SELECT id FROM ft_indexes WHERE name = ? LIMIT 1",
                params![index_name],
                |row| row.get(0),
            )
            .optional()?;

        let index_id = match index_id {
            Some(id) => id,
            None => return Err(KvError::Other(format!("Unknown index: {}", index_name))),
        };

        // Get all synonyms grouped by group_id
        let mut stmt = conn.prepare(
            "SELECT group_id, term FROM ft_synonyms WHERE index_id = ? ORDER BY group_id, term",
        )?;

        let rows: Vec<(String, String)> = stmt
            .query_map(params![index_id], |row| Ok((row.get(0)?, row.get(1)?)))?
            .filter_map(|r| r.ok())
            .collect();

        // Group by group_id
        let mut result: Vec<(String, Vec<String>)> = Vec::new();
        let mut current_group: Option<String> = None;
        let mut current_terms: Vec<String> = Vec::new();

        for (group_id, term) in rows {
            if Some(&group_id) != current_group.as_ref() {
                if let Some(g) = current_group.take() {
                    result.push((g, std::mem::take(&mut current_terms)));
                }
                current_group = Some(group_id);
            }
            current_terms.push(term);
        }

        if let Some(g) = current_group {
            result.push((g, current_terms));
        }

        Ok(result)
    }

    /// Add a suggestion to an autocomplete dictionary
    /// FT.SUGADD key string score [PAYLOAD payload]
    pub fn ft_sugadd(
        &self,
        key: &str,
        string: &str,
        score: f64,
        payload: Option<&str>,
    ) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        conn.execute(
            "INSERT OR REPLACE INTO ft_suggestions (key, string, score, payload) VALUES (?, ?, ?, ?)",
            params![key, string, score, payload],
        )?;

        // Return total count for this key
        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM ft_suggestions WHERE key = ?",
            params![key],
            |row| row.get(0),
        )?;

        Ok(count)
    }

    /// Get suggestions from an autocomplete dictionary
    /// FT.SUGGET key prefix [FUZZY] [WITHSCORES] [WITHPAYLOADS] [MAX n]
    pub fn ft_sugget(
        &self,
        key: &str,
        prefix: &str,
        fuzzy: bool,
        max: i64,
    ) -> Result<Vec<crate::types::FtSuggestion>> {
        use crate::types::FtSuggestion;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // For fuzzy matching, we'd need trigrams or Levenshtein distance
        // For now, implement prefix matching
        let pattern = if fuzzy {
            format!("%{}%", prefix) // Simple contains for fuzzy
        } else {
            format!("{}%", prefix) // Prefix match
        };

        let mut stmt = conn.prepare(
            "SELECT string, score, payload FROM ft_suggestions
             WHERE key = ? AND string LIKE ?
             ORDER BY score DESC
             LIMIT ?",
        )?;

        let suggestions: Vec<FtSuggestion> = stmt
            .query_map(params![key, pattern, max], |row| {
                Ok(FtSuggestion {
                    string: row.get(0)?,
                    score: row.get(1)?,
                    payload: row.get(2)?,
                })
            })?
            .filter_map(|r| r.ok())
            .collect();

        Ok(suggestions)
    }

    /// Delete a suggestion from an autocomplete dictionary
    /// FT.SUGDEL key string
    pub fn ft_sugdel(&self, key: &str, string: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "DELETE FROM ft_suggestions WHERE key = ? AND string = ?",
            params![key, string],
        )?;
        Ok(conn.changes() > 0)
    }

    /// Get the size of an autocomplete dictionary
    /// FT.SUGLEN key
    pub fn ft_suglen(&self, key: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM ft_suggestions WHERE key = ?",
            params![key],
            |row| row.get(0),
        )?;
        Ok(count)
    }

    /// Search a RediSearch index
    /// FT.SEARCH index query [NOCONTENT] [VERBATIM] [NOSTOPWORDS] [WITHSCORES]
    ///           [WITHPAYLOADS] [LIMIT offset num] [SORTBY field [ASC|DESC]]
    ///           [RETURN count field ...] [HIGHLIGHT] [SUMMARIZE]
    pub fn ft_search(
        &self,
        index_name: &str,
        query: &str,
        options: &crate::types::FtSearchOptions,
    ) -> Result<(i64, Vec<crate::types::FtSearchResult>)> {
        use crate::search::{parse_query, NumericBound};
        use crate::types::{FtField, FtFieldType, FtOnType, FtSearchResult};

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Resolve index name (could be an alias)
        let index_id: Option<i64> = conn
            .query_row(
                "SELECT id FROM ft_indexes WHERE name = ? LIMIT 1",
                params![index_name],
                |row| row.get(0),
            )
            .optional()?;

        let index_id = match index_id {
            Some(id) => id,
            None => {
                // Try alias
                let alias_index_id: Option<i64> = conn
                    .query_row(
                        "SELECT index_id FROM ft_aliases WHERE alias = ? LIMIT 1",
                        params![index_name],
                        |row| row.get(0),
                    )
                    .optional()?;
                match alias_index_id {
                    Some(id) => id,
                    None => return Err(KvError::Other(format!("Unknown index: {}", index_name))),
                }
            }
        };

        // Get index definition
        let (on_type_str, prefixes_json, schema_json): (String, String, String) = conn.query_row(
            "SELECT on_type, prefixes, schema FROM ft_indexes WHERE id = ?",
            params![index_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;

        let on_type = FtOnType::from_str(&on_type_str).unwrap_or(FtOnType::Hash);
        let prefixes: Vec<String> = serde_json::from_str(&prefixes_json).unwrap_or_default();
        let schema_values: Vec<serde_json::Value> =
            serde_json::from_str(&schema_json).unwrap_or_default();

        // Parse schema to get field names and types
        let schema: Vec<FtField> = schema_values
            .iter()
            .filter_map(|v| {
                let name = v.get("name")?.as_str()?;
                let type_str = v.get("type")?.as_str()?;
                let field_type = FtFieldType::from_str(type_str)?;
                let mut field = FtField::new(name, field_type);
                if let Some(sortable) = v.get("sortable").and_then(|v| v.as_bool()) {
                    field.sortable = sortable;
                }
                if let Some(noindex) = v.get("noindex").and_then(|v| v.as_bool()) {
                    field.noindex = noindex;
                }
                if let Some(nostem) = v.get("nostem").and_then(|v| v.as_bool()) {
                    field.nostem = nostem;
                }
                if let Some(weight) = v.get("weight").and_then(|v| v.as_f64()) {
                    field.weight = weight;
                }
                Some(field)
            })
            .collect();

        // Get text field names for FTS5
        let text_fields: Vec<&str> = schema
            .iter()
            .filter(|f| matches!(f.field_type, FtFieldType::Text) && !f.noindex)
            .map(|f| f.name.as_str())
            .collect();

        // Parse the query
        let parsed = parse_query(query, options.verbatim)
            .map_err(|e| KvError::Other(format!("Query parse error: {}", e)))?;

        // Handle KNN vector similarity search
        if let Some(knn) = &parsed.knn {
            // Get the query vector from params
            let query_vec_bytes = options.params.get(&knn.param_name)
                .ok_or_else(|| KvError::Other(format!("Missing PARAMS value for '{}'", knn.param_name)))?;

            // Parse vector - could be raw bytes (f32 little-endian) or JSON array
            let query_vec: Vec<f32> = if query_vec_bytes.len() >= 4 && query_vec_bytes.len() % 4 == 0 {
                // Treat as raw f32 bytes
                Self::bytes_to_embedding(query_vec_bytes)
            } else {
                // Try parsing as JSON or comma-separated string
                let s = String::from_utf8_lossy(query_vec_bytes);
                Self::parse_vector_value(&s)
                    .ok_or_else(|| KvError::Other("Invalid query vector format".to_string()))?
            };

            // Get distance metric from the schema's vector field
            let distance_metric = schema_values.iter()
                .filter_map(|v| {
                    let name = v.get("name")?.as_str()?;
                    if name == knn.field {
                        let metric_str = v.get("vector_options")
                            .and_then(|vo| vo.get("distance_metric"))
                            .and_then(|m| m.as_str())
                            .unwrap_or("COSINE");
                        crate::types::FtDistanceMetric::from_str(metric_str)
                    } else {
                        None
                    }
                })
                .next()
                .unwrap_or(crate::types::FtDistanceMetric::Cosine);

            // Perform KNN search
            let knn_results = self.ft_search_knn(&conn, index_id, &knn.field, &query_vec, knn.k as usize, &distance_metric)?;

            // Build FtSearchResult from KNN results
            let mut results: Vec<FtSearchResult> = Vec::new();
            for (key_id, score) in &knn_results {
                // Get key name
                let key_name: String = conn.query_row(
                    "SELECT key FROM keys WHERE id = ?",
                    params![key_id],
                    |row| row.get(0),
                )?;

                // Get fields if not NOCONTENT
                let fields: Vec<(String, Vec<u8>)> = if options.nocontent {
                    Vec::new()
                } else {
                    match on_type {
                        FtOnType::Hash => {
                            let mut stmt = conn.prepare("SELECT field, value FROM hashes WHERE key_id = ?")?;
                            let rows = stmt.query_map(params![key_id], |row| {
                                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
                            })?;
                            rows.filter_map(|r| r.ok()).collect()
                        }
                        FtOnType::Json => {
                            let doc_bytes: Option<Vec<u8>> = conn
                                .query_row(
                                    "SELECT value FROM json_values WHERE key_id = ?",
                                    params![key_id],
                                    |row| row.get(0),
                                )
                                .optional()?;
                            let mut fields_vec = Vec::new();
                            if let Some(doc_bytes) = doc_bytes {
                                if let Ok(doc_str) = String::from_utf8(doc_bytes) {
                                    fields_vec.push(("$".to_string(), doc_str.into_bytes()));
                                }
                            }
                            fields_vec
                        }
                    }
                };

                results.push(FtSearchResult {
                    key: key_name,
                    score: *score,
                    payload: None,
                    fields,
                });
            }

            let total = results.len() as i64;

            // Apply LIMIT
            let offset = options.limit_offset as usize;
            let num = options.limit_num as usize;
            let results: Vec<FtSearchResult> = results.into_iter().skip(offset).take(num).collect();

            return Ok((total, results));
        }

        // If there's an FTS query, execute it on the FTS5 table to get matching documents and BM25 scores
        let fts_results: Option<HashMap<i64, f64>> = if let Some(fts_query) = &parsed.fts_query {
            if !text_fields.is_empty() {
                let fts_table = format!("fts_idx_{}", index_id);
                // Query FTS5 with MATCH and get BM25 scores
                // bm25() returns negative values (more negative = better match), so we negate it
                let fts_sql = format!(
                    "SELECT rowid, -bm25({}) as score FROM {} WHERE {} MATCH ?",
                    fts_table, fts_table, fts_table
                );
                match conn.prepare(&fts_sql) {
                    Ok(mut stmt) => {
                        match stmt.query_map(params![fts_query], |row| {
                            Ok((row.get::<_, i64>(0)?, row.get::<_, f64>(1)?))
                        }) {
                            Ok(rows) => {
                                let results: HashMap<i64, f64> = rows
                                    .filter_map(|r| r.ok())
                                    .collect();
                                Some(results)
                            }
                            Err(_) => {
                                // FTS5 query syntax error or other issue, fall back to in-memory matching
                                None
                            }
                        }
                    }
                    Err(_) => {
                        // FTS5 table might not exist yet, fall back to in-memory matching
                        None
                    }
                }
            } else {
                None
            }
        } else {
            None
        };

        // Find matching keys with the index prefixes
        // Scan keys matching the prefixes with the appropriate type (HASH or JSON)
        let mut all_matching_keys: Vec<(i64, String)> = Vec::new();
        let db = self.selected_db;
        let now = Self::now_ms();

        // Determine the key type to search for based on the index type
        let key_type_code = match on_type {
            FtOnType::Hash => KeyType::Hash as i32,
            FtOnType::Json => KeyType::Json as i32,
        };

        for prefix in &prefixes {
            let like_pattern = format!("{}%", prefix.replace('%', "\\%").replace('_', "\\_"));
            let mut stmt = conn.prepare(
                "SELECT id, key FROM keys WHERE db = ? AND key LIKE ? ESCAPE '\\' AND type = ?
                 AND (expire_at IS NULL OR expire_at > ?)",
            )?;
            let rows = stmt.query_map(params![db, like_pattern, key_type_code, now], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })?;
            for row in rows {
                if let Ok((key_id, key_name)) = row {
                    all_matching_keys.push((key_id, key_name));
                }
            }
        }

        // If no matching keys, return empty
        if all_matching_keys.is_empty() {
            return Ok((0, Vec::new()));
        }

        // For each key, check if it matches the query
        let mut results: Vec<FtSearchResult> = Vec::new();

        for (key_id, key_name) in &all_matching_keys {
            // Get all fields for this document (hash or JSON)
            let fields: HashMap<String, Vec<u8>> = match on_type {
                FtOnType::Hash => {
                    let mut stmt = conn.prepare("SELECT field, value FROM hashes WHERE key_id = ?")?;
                    let field_rows = stmt.query_map(params![key_id], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
                    })?;

                    let mut fields_map: HashMap<String, Vec<u8>> = HashMap::new();
                    for row in field_rows {
                        if let Ok((field, value)) = row {
                            fields_map.insert(field, value);
                        }
                    }
                    fields_map
                }
                FtOnType::Json => {
                    // For JSON documents, read the document and extract field values using JSONPath
                    let doc_bytes: Option<Vec<u8>> = conn
                        .query_row(
                            "SELECT value FROM json_docs WHERE key_id = ?",
                            params![key_id],
                            |row| row.get(0),
                        )
                        .optional()?;

                    if let Some(doc_bytes) = doc_bytes {
                        if let Ok(doc) = serde_json::from_slice::<JsonValue>(&doc_bytes) {
                            // Extract all schema fields from JSON using JSONPath
                            let mut fields_map: HashMap<String, Vec<u8>> = HashMap::new();
                            for field in &schema {
                                let value = Self::extract_json_field_value(&doc, &field.name);
                                if !value.is_empty() {
                                    fields_map.insert(field.name.clone(), value.into_bytes());
                                }
                            }
                            fields_map
                        } else {
                            HashMap::new()
                        }
                    } else {
                        HashMap::new()
                    }
                }
            };

            // Check numeric filters
            let mut passes_numeric = true;
            for filter in &parsed.numeric_filters {
                if let Some(value_bytes) = fields.get(&filter.field) {
                    if let Ok(value_str) = std::str::from_utf8(value_bytes) {
                        if let Ok(value) = value_str.parse::<f64>() {
                            let min_ok = match &filter.min {
                                NumericBound::Inclusive(min) => value >= *min,
                                NumericBound::Exclusive(min) => value > *min,
                                NumericBound::Unbounded => true,
                            };
                            let max_ok = match &filter.max {
                                NumericBound::Inclusive(max) => value <= *max,
                                NumericBound::Exclusive(max) => value < *max,
                                NumericBound::Unbounded => true,
                            };
                            if !min_ok || !max_ok {
                                passes_numeric = false;
                                break;
                            }
                        } else {
                            passes_numeric = false;
                            break;
                        }
                    } else {
                        passes_numeric = false;
                        break;
                    }
                } else {
                    passes_numeric = false;
                    break;
                }
            }

            if !passes_numeric {
                continue;
            }

            // Check tag filters
            let mut passes_tag = true;
            for filter in &parsed.tag_filters {
                if let Some(value_bytes) = fields.get(&filter.field) {
                    if let Ok(value_str) = std::str::from_utf8(value_bytes) {
                        // Tags are comma-separated by default
                        let doc_tags: Vec<&str> = value_str.split(',').map(|s| s.trim()).collect();
                        let matches_any = filter
                            .tags
                            .iter()
                            .any(|t| doc_tags.iter().any(|dt| dt.eq_ignore_ascii_case(t)));
                        if !matches_any {
                            passes_tag = false;
                            break;
                        }
                    } else {
                        passes_tag = false;
                        break;
                    }
                } else {
                    passes_tag = false;
                    break;
                }
            }

            if !passes_tag {
                continue;
            }

            // Check text search using FTS5 results or in-memory fallback
            let mut passes_text = true;
            let mut score = 1.0;

            if let Some(fts_query) = &parsed.fts_query {
                if let Some(ref fts_map) = fts_results {
                    // Use FTS5 results - check if this document matched and get its BM25 score
                    if let Some(&fts_score) = fts_map.get(key_id) {
                        passes_text = true;
                        score = fts_score;
                    } else {
                        // Document not in FTS5 results - doesn't match the query
                        passes_text = false;
                    }
                } else {
                    // Fall back to in-memory text matching (FTS5 table might not exist)
                    let mut searchable_content = String::new();
                    for field_name in &text_fields {
                        if let Some(value_bytes) = fields.get(*field_name) {
                            if let Ok(value_str) = std::str::from_utf8(value_bytes) {
                                searchable_content.push_str(value_str);
                                searchable_content.push(' ');
                            }
                        }
                    }

                    passes_text = self.simple_text_match(&searchable_content, fts_query);
                    if passes_text {
                        score = self.calculate_simple_score(&searchable_content, fts_query);
                    }
                }
            }

            if !passes_text {
                continue;
            }

            // Build result
            let mut result = FtSearchResult::new(key_name.clone(), score);

            if !options.nocontent {
                // Determine which fields to return
                let fields_to_return: Vec<&String> = if options.return_fields.is_empty() {
                    fields.keys().collect()
                } else {
                    options
                        .return_fields
                        .iter()
                        .filter(|f| fields.contains_key(*f))
                        .collect()
                };

                // Extract search terms for highlighting/summarization
                let search_terms: Vec<String> = if options.highlight_tags.is_some()
                    || options.summarize_len.is_some()
                {
                    parsed
                        .fts_query
                        .as_ref()
                        .map(|q| self.extract_search_terms(q))
                        .unwrap_or_default()
                } else {
                    Vec::new()
                };

                for field_name in fields_to_return {
                    if let Some(value) = fields.get(field_name) {
                        let mut processed_value = value.clone();

                        // Try to convert to string for text processing
                        if let Ok(text) = std::str::from_utf8(value) {
                            let mut processed_text = text.to_string();

                            // Apply summarization if requested for this field
                            let should_summarize = options.summarize_len.is_some()
                                && (options.summarize_fields.is_empty()
                                    || options.summarize_fields.contains(field_name));

                            if should_summarize {
                                processed_text = self.apply_summarize(
                                    &processed_text,
                                    &search_terms,
                                    options.summarize_len.unwrap_or(20),
                                    options.summarize_frags.unwrap_or(3),
                                    options.summarize_separator.as_deref().unwrap_or("..."),
                                );
                            }

                            // Apply highlighting if requested for this field
                            let should_highlight = options.highlight_tags.is_some()
                                && (options.highlight_fields.is_empty()
                                    || options.highlight_fields.contains(field_name));

                            if should_highlight {
                                if let Some((open, close)) = &options.highlight_tags {
                                    processed_text =
                                        self.apply_highlight(&processed_text, &search_terms, open, close);
                                }
                            }

                            processed_value = processed_text.into_bytes();
                        }

                        result.fields.push((field_name.clone(), processed_value));
                    }
                }
            }

            results.push(result);
        }

        // Sort results
        if let Some((sort_field, ascending)) = &options.sortby {
            results.sort_by(|a, b| {
                let a_val = a
                    .fields
                    .iter()
                    .find(|(f, _)| f == sort_field)
                    .map(|(_, v)| v);
                let b_val = b
                    .fields
                    .iter()
                    .find(|(f, _)| f == sort_field)
                    .map(|(_, v)| v);

                let cmp = match (a_val, b_val) {
                    (Some(av), Some(bv)) => {
                        // Try numeric comparison first
                        let a_num = std::str::from_utf8(av)
                            .ok()
                            .and_then(|s| s.parse::<f64>().ok());
                        let b_num = std::str::from_utf8(bv)
                            .ok()
                            .and_then(|s| s.parse::<f64>().ok());
                        match (a_num, b_num) {
                            (Some(an), Some(bn)) => {
                                an.partial_cmp(&bn).unwrap_or(std::cmp::Ordering::Equal)
                            }
                            _ => av.cmp(bv),
                        }
                    }
                    (Some(_), None) => std::cmp::Ordering::Less,
                    (None, Some(_)) => std::cmp::Ordering::Greater,
                    (None, None) => std::cmp::Ordering::Equal,
                };

                if *ascending {
                    cmp
                } else {
                    cmp.reverse()
                }
            });
        } else if options.withscores {
            // Sort by score descending by default
            results.sort_by(|a, b| {
                b.score
                    .partial_cmp(&a.score)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
        }

        let total_count = results.len() as i64;

        // Apply pagination
        let offset = options.limit_offset as usize;
        let limit = options.limit_num as usize;
        let paginated: Vec<FtSearchResult> = results.into_iter().skip(offset).take(limit).collect();

        Ok((total_count, paginated))
    }

    /// Aggregate search results with GROUPBY, REDUCE, SORTBY, APPLY, FILTER
    /// FT.AGGREGATE index query [options]
    pub fn ft_aggregate(
        &self,
        index_name: &str,
        query: &str,
        options: &crate::types::FtAggregateOptions,
    ) -> Result<Vec<crate::types::FtAggregateRow>> {
        use crate::search::parse_query;
        use crate::types::{FtReduceFunction, FtAggregateRow};
        use std::collections::HashSet;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Resolve index name (could be an alias)
        let index_id: Option<i64> = conn
            .query_row(
                "SELECT id FROM ft_indexes WHERE name = ? LIMIT 1",
                params![index_name],
                |row| row.get(0),
            )
            .optional()?;

        let index_id = match index_id {
            Some(id) => id,
            None => {
                let alias_index_id: Option<i64> = conn
                    .query_row(
                        "SELECT index_id FROM ft_aliases WHERE alias = ? LIMIT 1",
                        params![index_name],
                        |row| row.get(0),
                    )
                    .optional()?;
                match alias_index_id {
                    Some(id) => id,
                    None => return Err(KvError::Other(format!("Unknown index: {}", index_name))),
                }
            }
        };

        // Get index definition
        let (on_type_str, prefixes_json, schema_json): (String, String, String) = conn.query_row(
            "SELECT on_type, prefixes, schema FROM ft_indexes WHERE id = ?",
            params![index_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;

        let prefixes: Vec<String> = serde_json::from_str(&prefixes_json).unwrap_or_default();

        // Parse query and find matching documents (same as ft_search)
        let parsed = parse_query(query, false)
            .map_err(|e| KvError::Other(format!("Query parse error: {}", e)))?;

        // Find matching keys
        let db = self.selected_db;
        let now = Self::now_ms();
        let mut all_matching_keys: Vec<(i64, String)> = Vec::new();

        for prefix in &prefixes {
            let like_pattern = format!("{}%", prefix.replace('%', "\\%").replace('_', "\\_"));
            let mut stmt = conn.prepare(
                "SELECT id, key FROM keys WHERE db = ? AND key LIKE ? ESCAPE '\\' AND type = 2
                 AND (expire_at IS NULL OR expire_at > ?)",
            )?;
            let rows = stmt.query_map(params![db, like_pattern, now], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })?;
            for row in rows {
                if let Ok((key_id, key_name)) = row {
                    all_matching_keys.push((key_id, key_name));
                }
            }
        }

        if all_matching_keys.is_empty() {
            return Ok(Vec::new());
        }

        // Collect all documents that match the query with their fields
        let mut matching_docs: Vec<FtAggregateRow> = Vec::new();

        for (key_id, key_name) in &all_matching_keys {
            // Get all fields for this hash
            let mut stmt = conn.prepare("SELECT field, value FROM hashes WHERE key_id = ?")?;
            let field_rows = stmt.query_map(params![key_id], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })?;

            let mut fields: HashMap<String, String> = HashMap::new();
            fields.insert("__key".to_string(), key_name.clone());

            for row in field_rows {
                if let Ok((field, value)) = row {
                    if let Ok(value_str) = std::str::from_utf8(&value) {
                        fields.insert(field, value_str.to_string());
                    }
                }
            }

            // Check if doc matches query (simplified - just check text matching)
            let matches = if let Some(fts_query) = parsed.fts_query.as_ref() {
                let text_content: String = fields.values().cloned().collect::<Vec<_>>().join(" ");
                self.simple_text_match(&text_content, fts_query)
            } else {
                true // No text query = match all
            };

            if matches {
                matching_docs.push(fields);
            }
        }

        // Apply GROUPBY if specified
        let mut result_rows: Vec<FtAggregateRow> = if let Some(group_by) = &options.group_by {
            // Group documents by the specified fields
            let mut groups: HashMap<Vec<String>, Vec<FtAggregateRow>> = HashMap::new();

            for doc in &matching_docs {
                let key: Vec<String> = group_by
                    .fields
                    .iter()
                    .map(|f| doc.get(f).cloned().unwrap_or_default())
                    .collect();

                groups.entry(key).or_default().push(doc.clone());
            }

            // Apply reducers to each group
            let mut rows = Vec::new();
            for (group_key, group_docs) in groups {
                let mut row = FtAggregateRow::new();

                // Add group fields
                for (i, field) in group_by.fields.iter().enumerate() {
                    row.insert(field.clone(), group_key.get(i).cloned().unwrap_or_default());
                }

                // Apply reducers
                for reducer in &group_by.reducers {
                    let result_name = reducer
                        .alias
                        .clone()
                        .unwrap_or_else(|| reducer.function.name().to_lowercase());

                    let value = match &reducer.function {
                        FtReduceFunction::Count => group_docs.len().to_string(),
                        FtReduceFunction::CountDistinct(field) => {
                            let distinct: HashSet<String> = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).cloned())
                                .collect();
                            distinct.len().to_string()
                        }
                        FtReduceFunction::CountDistinctIsh(field) => {
                            // Same as COUNT_DISTINCT for simplicity
                            let distinct: HashSet<String> = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).cloned())
                                .collect();
                            distinct.len().to_string()
                        }
                        FtReduceFunction::Sum(field) => {
                            let sum: f64 = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).and_then(|v| v.parse::<f64>().ok()))
                                .sum();
                            sum.to_string()
                        }
                        FtReduceFunction::Min(field) => {
                            let min = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).and_then(|v| v.parse::<f64>().ok()))
                                .fold(f64::INFINITY, f64::min);
                            if min.is_finite() {
                                min.to_string()
                            } else {
                                "".to_string()
                            }
                        }
                        FtReduceFunction::Max(field) => {
                            let max = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).and_then(|v| v.parse::<f64>().ok()))
                                .fold(f64::NEG_INFINITY, f64::max);
                            if max.is_finite() {
                                max.to_string()
                            } else {
                                "".to_string()
                            }
                        }
                        FtReduceFunction::Avg(field) => {
                            let values: Vec<f64> = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).and_then(|v| v.parse::<f64>().ok()))
                                .collect();
                            if values.is_empty() {
                                "0".to_string()
                            } else {
                                (values.iter().sum::<f64>() / values.len() as f64).to_string()
                            }
                        }
                        FtReduceFunction::StdDev(field) => {
                            let values: Vec<f64> = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).and_then(|v| v.parse::<f64>().ok()))
                                .collect();
                            if values.len() < 2 {
                                "0".to_string()
                            } else {
                                let mean = values.iter().sum::<f64>() / values.len() as f64;
                                let variance = values
                                    .iter()
                                    .map(|v| (v - mean).powi(2))
                                    .sum::<f64>()
                                    / (values.len() - 1) as f64;
                                variance.sqrt().to_string()
                            }
                        }
                        FtReduceFunction::ToList(field) => {
                            let list: Vec<String> = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).cloned())
                                .collect();
                            format!("[{}]", list.join(","))
                        }
                        FtReduceFunction::FirstValue(field) => {
                            group_docs
                                .first()
                                .and_then(|d| d.get(field).cloned())
                                .unwrap_or_default()
                        }
                        FtReduceFunction::RandomSample(field, count) => {
                            let values: Vec<String> = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).cloned())
                                .take(*count as usize)
                                .collect();
                            format!("[{}]", values.join(","))
                        }
                        FtReduceFunction::Quantile(field, _q) => {
                            // Simplified: just return median
                            let mut values: Vec<f64> = group_docs
                                .iter()
                                .filter_map(|d| d.get(field).and_then(|v| v.parse::<f64>().ok()))
                                .collect();
                            values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                            if values.is_empty() {
                                "0".to_string()
                            } else {
                                values[values.len() / 2].to_string()
                            }
                        }
                    };

                    row.insert(result_name, value);
                }

                rows.push(row);
            }
            rows
        } else {
            // No GROUPBY, just return individual documents
            matching_docs
        };

        // Apply APPLY expressions (add computed fields)
        if !options.applies.is_empty() {
            use crate::search::{parse_apply_expr, evaluate_apply_expr};

            for row in &mut result_rows {
                for apply in &options.applies {
                    match parse_apply_expr(&apply.expression) {
                        Ok(expr) => {
                            let value = evaluate_apply_expr(&expr, row);
                            row.insert(apply.alias.clone(), value.as_string());
                        }
                        Err(_) => {
                            // Invalid expression - insert empty value
                            row.insert(apply.alias.clone(), String::new());
                        }
                    }
                }
            }
        }

        // Apply FILTER expression (remove non-matching rows)
        if let Some(filter_expr_str) = &options.filter {
            use crate::search::{parse_filter_expr, evaluate_filter_expr};

            match parse_filter_expr(filter_expr_str) {
                Ok(filter_expr) => {
                    result_rows.retain(|row| evaluate_filter_expr(&filter_expr, row));
                }
                Err(_) => {
                    // Invalid filter - keep all rows (or could return error)
                }
            }
        }

        // Apply SORTBY
        if !options.sort_by.is_empty() {
            result_rows.sort_by(|a, b| {
                for (field, ascending) in &options.sort_by {
                    let a_val = a.get(field);
                    let b_val = b.get(field);

                    let cmp = match (a_val, b_val) {
                        (Some(av), Some(bv)) => {
                            let a_num = av.parse::<f64>().ok();
                            let b_num = bv.parse::<f64>().ok();
                            match (a_num, b_num) {
                                (Some(an), Some(bn)) => {
                                    an.partial_cmp(&bn).unwrap_or(std::cmp::Ordering::Equal)
                                }
                                _ => av.cmp(bv),
                            }
                        }
                        (Some(_), None) => std::cmp::Ordering::Less,
                        (None, Some(_)) => std::cmp::Ordering::Greater,
                        (None, None) => std::cmp::Ordering::Equal,
                    };

                    let ordered_cmp = if *ascending { cmp } else { cmp.reverse() };
                    if ordered_cmp != std::cmp::Ordering::Equal {
                        return ordered_cmp;
                    }
                }
                std::cmp::Ordering::Equal
            });

            // Apply MAX limit for sorting
            if let Some(max) = options.sort_max {
                result_rows.truncate(max as usize);
            }
        }

        // Apply LIMIT
        let offset = options.limit_offset as usize;
        let limit = options.limit_num as usize;
        let paginated: Vec<FtAggregateRow> = result_rows
            .into_iter()
            .skip(offset)
            .take(limit)
            .collect();

        Ok(paginated)
    }

    /// Simple in-memory text matching for FTS5 queries
    /// This is a fallback when documents are not indexed in FTS5
    fn simple_text_match(&self, content: &str, query: &str) -> bool {
        let content_lower = content.to_lowercase();

        // Simple parsing of FTS5 query patterns
        // Handle AND, OR, NOT, phrases, and prefixes

        // Remove parentheses for simple matching
        let query_clean = query.replace('(', " ").replace(')', " ").replace("\"", "");

        // Split into terms
        let terms: Vec<&str> = query_clean.split_whitespace().collect();

        let mut i = 0;
        let mut result = true;
        let mut current_op = "AND";

        while i < terms.len() {
            let term = terms[i];

            match term.to_uppercase().as_str() {
                "AND" => {
                    current_op = "AND";
                    i += 1;
                    continue;
                }
                "OR" => {
                    current_op = "OR";
                    i += 1;
                    continue;
                }
                "NOT" => {
                    i += 1;
                    if i < terms.len() {
                        let not_term = terms[i].to_lowercase();
                        let not_term_clean = not_term.trim_end_matches('*');
                        if not_term.ends_with('*') {
                            // Prefix NOT
                            if content_lower.contains(not_term_clean) {
                                return false;
                            }
                        } else if content_lower.contains(&not_term) {
                            return false;
                        }
                    }
                    i += 1;
                    continue;
                }
                _ => {}
            }

            // Handle field-scoped terms like "field":term
            let actual_term = if term.contains(':') {
                term.split(':').last().unwrap_or(term)
            } else {
                term
            };

            let term_lower = actual_term.to_lowercase();

            // Handle prefix search
            let matches = if term_lower.ends_with('*') {
                let prefix = term_lower.trim_end_matches('*');
                content_lower
                    .split_whitespace()
                    .any(|w| w.starts_with(prefix))
            } else {
                content_lower.contains(&term_lower)
            };

            match current_op {
                "AND" => result = result && matches,
                "OR" => result = result || matches,
                _ => result = result && matches,
            }

            current_op = "AND"; // Reset to default
            i += 1;
        }

        result
    }

    /// Calculate a simple relevance score based on term frequency
    fn calculate_simple_score(&self, content: &str, query: &str) -> f64 {
        let content_lower = content.to_lowercase();
        let words: Vec<&str> = content_lower.split_whitespace().collect();
        let word_count = words.len() as f64;

        if word_count == 0.0 {
            return 0.0;
        }

        // Extract terms from query (simplified)
        let query_clean = query
            .replace('(', " ")
            .replace(')', " ")
            .replace("\"", "")
            .to_lowercase();

        let terms: Vec<&str> = query_clean
            .split_whitespace()
            .filter(|t| {
                let upper = t.to_uppercase();
                upper != "AND" && upper != "OR" && upper != "NOT"
            })
            .collect();

        let mut total_freq = 0.0;
        for term in &terms {
            let term_clean = term.trim_end_matches('*');
            if term_clean.is_empty() {
                continue;
            }

            // Count occurrences
            let count = if term.ends_with('*') {
                words.iter().filter(|w| w.starts_with(term_clean)).count()
            } else {
                words.iter().filter(|w| **w == term_clean).count()
            };

            total_freq += count as f64;
        }

        // Simple TF score
        total_freq / word_count
    }

    /// Extract search terms from a query string for highlighting/summarizing
    fn extract_search_terms(&self, query: &str) -> Vec<String> {
        let query_clean = query
            .replace('(', " ")
            .replace(')', " ")
            .replace("\"", "")
            .to_lowercase();

        query_clean
            .split_whitespace()
            .filter(|t| {
                let upper = t.to_uppercase();
                upper != "AND" && upper != "OR" && upper != "NOT"
            })
            .map(|t| {
                // Handle field:term syntax
                if let Some(idx) = t.find(':') {
                    t[idx + 1..].trim_end_matches('*').to_string()
                } else {
                    t.trim_end_matches('*').to_string()
                }
            })
            .filter(|t| !t.is_empty())
            .collect()
    }

    /// Apply highlighting to text by wrapping matching terms in tags
    fn apply_highlight(&self, text: &str, terms: &[String], open_tag: &str, close_tag: &str) -> String {
        if terms.is_empty() {
            return text.to_string();
        }

        let mut result = String::with_capacity(text.len() * 2);
        let text_lower = text.to_lowercase();

        // Build a list of (start, end) positions to highlight
        let mut highlights: Vec<(usize, usize)> = Vec::new();

        for term in terms {
            let term_lower = term.to_lowercase();
            let mut start = 0;
            while let Some(pos) = text_lower[start..].find(&term_lower) {
                let abs_pos = start + pos;
                let end_pos = abs_pos + term.len();

                // Check word boundaries (simple check)
                let is_word_start = abs_pos == 0
                    || !text_lower.as_bytes().get(abs_pos.saturating_sub(1))
                        .map(|c| c.is_ascii_alphanumeric())
                        .unwrap_or(false);
                let is_word_end = end_pos >= text.len()
                    || !text_lower.as_bytes().get(end_pos)
                        .map(|c| c.is_ascii_alphanumeric())
                        .unwrap_or(false);

                if is_word_start && is_word_end {
                    highlights.push((abs_pos, end_pos));
                }
                start = abs_pos + 1;
                if start >= text_lower.len() {
                    break;
                }
            }
        }

        // Sort and merge overlapping highlights
        highlights.sort_by_key(|h| h.0);
        let merged = Self::merge_ranges(&highlights);

        // Apply highlights
        let mut last_end = 0;
        for (start, end) in merged {
            result.push_str(&text[last_end..start]);
            result.push_str(open_tag);
            result.push_str(&text[start..end]);
            result.push_str(close_tag);
            last_end = end;
        }
        result.push_str(&text[last_end..]);

        result
    }

    /// Merge overlapping ranges
    fn merge_ranges(ranges: &[(usize, usize)]) -> Vec<(usize, usize)> {
        if ranges.is_empty() {
            return Vec::new();
        }

        let mut merged = Vec::new();
        let mut current = ranges[0];

        for &(start, end) in &ranges[1..] {
            if start <= current.1 {
                // Overlapping, extend current
                current.1 = current.1.max(end);
            } else {
                merged.push(current);
                current = (start, end);
            }
        }
        merged.push(current);
        merged
    }

    /// Create summary snippets around matching terms
    fn apply_summarize(
        &self,
        text: &str,
        terms: &[String],
        frag_len: usize,
        num_frags: usize,
        separator: &str,
    ) -> String {
        if terms.is_empty() || text.is_empty() {
            // Return first frag_len words if no terms
            let words: Vec<&str> = text.split_whitespace().take(frag_len).collect();
            return words.join(" ");
        }

        let text_lower = text.to_lowercase();
        let words: Vec<&str> = text.split_whitespace().collect();
        let words_lower: Vec<String> = words.iter().map(|w| w.to_lowercase()).collect();

        // Find positions of matching terms
        let mut match_positions: Vec<usize> = Vec::new();
        for (i, word) in words_lower.iter().enumerate() {
            for term in terms {
                if word.contains(&term.to_lowercase()) {
                    match_positions.push(i);
                    break;
                }
            }
        }

        if match_positions.is_empty() {
            // No matches, return first frag_len words
            let words: Vec<&str> = text.split_whitespace().take(frag_len).collect();
            return words.join(" ");
        }

        // Build fragments around match positions
        let mut fragments: Vec<String> = Vec::new();
        let mut used_positions: std::collections::HashSet<usize> = std::collections::HashSet::new();

        for &pos in &match_positions {
            if fragments.len() >= num_frags {
                break;
            }

            // Check if this position overlaps with already used
            let start = pos.saturating_sub(frag_len / 2);
            let end = (start + frag_len).min(words.len());

            // Check for overlap
            let overlaps = (start..end).any(|p| used_positions.contains(&p));
            if overlaps {
                continue;
            }

            // Mark positions as used
            for p in start..end {
                used_positions.insert(p);
            }

            // Build fragment
            let frag: String = words[start..end].join(" ");
            fragments.push(frag);
        }

        fragments.join(separator)
    }

    // ============================================================================
    // Redis 8 Vector Commands (V* commands) - Feature-gated
    // ============================================================================

    /// Helper: Get or create key_id for a vector set
    #[cfg(feature = "vectors")]
    fn get_or_create_vector_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        match conn
            .query_row(
                "SELECT id FROM keys WHERE db = ? AND key = ? LIMIT 1",
                params![self.selected_db, key],
                |row| row.get(0),
            )
            .optional()?
        {
            Some(id) => Ok(id),
            None => {
                conn.execute(
                    "INSERT INTO keys (db, key, type, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
                    params![
                        self.selected_db,
                        key,
                        KeyType::String as i32,
                        Self::now_ms(),
                        Self::now_ms()
                    ],
                )?;
                Ok(conn.last_insert_rowid())
            }
        }
    }

    /// Helper: Get expected dimensions for a vector set (from first element)
    #[cfg(feature = "vectors")]
    fn get_vector_set_dimensions(&self, conn: &Connection, key_id: i64) -> Result<Option<i32>> {
        conn.query_row(
            "SELECT dimensions FROM vector_sets WHERE key_id = ? LIMIT 1",
            params![key_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(Into::into)
    }

    /// Helper: Convert f32 slice to bytes (little-endian FP32)
    #[cfg(feature = "vectors")]
    fn embedding_to_bytes(embedding: &[f32]) -> Vec<u8> {
        embedding.iter().flat_map(|f| f.to_le_bytes()).collect()
    }

    /// Helper: Convert bytes to f32 vector
    #[cfg(feature = "vectors")]
    fn bytes_to_embedding(bytes: &[u8]) -> Vec<f32> {
        bytes
            .chunks_exact(4)
            .map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]))
            .collect()
    }

    /// VADD - Add element with vector to a vector set
    /// VADD key (FP32 blob | VALUES n v1 v2...) element [SETATTR json]
    #[cfg(feature = "vectors")]
    pub fn vadd(
        &self,
        key: &str,
        embedding: &[f32],
        element: &str,
        attributes: Option<&str>,
        quantization: VectorQuantization,
    ) -> Result<bool> {
        if embedding.is_empty() {
            return Err(KvError::Other("embedding cannot be empty".to_string()));
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_vector_key(&conn, key)?;

        // Check dimensions consistency (first element sets dimensions for the set)
        if let Some(expected_dims) = self.get_vector_set_dimensions(&conn, key_id)? {
            if embedding.len() != expected_dims as usize {
                return Err(KvError::Other(format!(
                    "vector dimension mismatch: expected {}, got {}",
                    expected_dims,
                    embedding.len()
                )));
            }
        }

        let embedding_bytes = Self::embedding_to_bytes(embedding);
        let dimensions = embedding.len() as i32;

        // Check if element already exists
        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM vector_sets WHERE key_id = ? AND element = ? LIMIT 1",
                params![key_id, element],
                |_| Ok(true),
            )
            .optional()?
            .unwrap_or(false);

        if exists {
            // Update existing element
            conn.execute(
                "UPDATE vector_sets SET embedding = ?, dimensions = ?, quantization = ?, attributes = ?
                 WHERE key_id = ? AND element = ?",
                params![
                    embedding_bytes,
                    dimensions,
                    quantization.as_str(),
                    attributes,
                    key_id,
                    element
                ],
            )?;
            Ok(false) // Updated existing
        } else {
            // Insert new element
            conn.execute(
                "INSERT INTO vector_sets (key_id, element, embedding, dimensions, quantization, attributes, created_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?)",
                params![
                    key_id,
                    element,
                    embedding_bytes,
                    dimensions,
                    quantization.as_str(),
                    attributes,
                    Self::now_ms()
                ],
            )?;
            Ok(true) // Added new
        }
    }

    /// VREM - Remove element from vector set
    #[cfg(feature = "vectors")]
    pub fn vrem(&self, key: &str, element: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let rows = conn.execute(
            "DELETE FROM vector_sets WHERE key_id IN (
                SELECT id FROM keys WHERE db = ? AND key = ?
             ) AND element = ?",
            params![self.selected_db, key, element],
        )?;

        Ok(rows > 0)
    }

    /// VCARD - Get cardinality (number of elements) in vector set
    #[cfg(feature = "vectors")]
    pub fn vcard(&self, key: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM vector_sets v
                 JOIN keys k ON v.key_id = k.id
                 WHERE k.db = ? AND k.key = ?",
                params![self.selected_db, key],
                |row| row.get(0),
            )
            .unwrap_or(0);

        Ok(count)
    }

    /// VDIM - Get dimensions of vectors in set
    #[cfg(feature = "vectors")]
    pub fn vdim(&self, key: &str) -> Result<Option<i32>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        conn.query_row(
            "SELECT v.dimensions FROM vector_sets v
             JOIN keys k ON v.key_id = k.id
             WHERE k.db = ? AND k.key = ?
             LIMIT 1",
            params![self.selected_db, key],
            |row| row.get(0),
        )
        .optional()
        .map_err(Into::into)
    }

    /// VINFO - Get info about vector set
    #[cfg(feature = "vectors")]
    pub fn vinfo(&self, key: &str) -> Result<Option<VectorSetInfo>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get cardinality
        let cardinality: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM vector_sets v
                 JOIN keys k ON v.key_id = k.id
                 WHERE k.db = ? AND k.key = ?",
                params![self.selected_db, key],
                |row| row.get(0),
            )
            .unwrap_or(0);

        if cardinality == 0 {
            return Ok(None);
        }

        // Get dimensions and quantization from first element
        let (dimensions, quant_str): (Option<i32>, String) = conn
            .query_row(
                "SELECT v.dimensions, v.quantization FROM vector_sets v
                 JOIN keys k ON v.key_id = k.id
                 WHERE k.db = ? AND k.key = ?
                 LIMIT 1",
                params![self.selected_db, key],
                |row| Ok((row.get(0)?, row.get::<_, String>(1)?)),
            )
            .unwrap_or((None, "NOQUANT".to_string()));

        let quantization = VectorQuantization::from_str(&quant_str).unwrap_or_default();

        Ok(Some(VectorSetInfo {
            key: key.to_string(),
            cardinality,
            dimensions,
            quantization,
        }))
    }

    /// VEMB - Get embedding for an element
    #[cfg(feature = "vectors")]
    pub fn vemb(&self, key: &str, element: &str, raw: bool) -> Result<Option<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let embedding_bytes: Option<Vec<u8>> = conn
            .query_row(
                "SELECT v.embedding FROM vector_sets v
                 JOIN keys k ON v.key_id = k.id
                 WHERE k.db = ? AND k.key = ? AND v.element = ?
                 LIMIT 1",
                params![self.selected_db, key, element],
                |row| row.get(0),
            )
            .optional()?;

        if raw {
            Ok(embedding_bytes)
        } else {
            // Return as formatted float array string for non-raw
            Ok(embedding_bytes.map(|bytes| {
                let floats = Self::bytes_to_embedding(&bytes);
                let formatted: Vec<String> = floats.iter().map(|f| f.to_string()).collect();
                formatted.join(" ").into_bytes()
            }))
        }
    }

    /// VGETATTR - Get attributes for an element
    #[cfg(feature = "vectors")]
    pub fn vgetattr(&self, key: &str, element: &str) -> Result<Option<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        conn.query_row(
            "SELECT v.attributes FROM vector_sets v
             JOIN keys k ON v.key_id = k.id
             WHERE k.db = ? AND k.key = ? AND v.element = ?
             LIMIT 1",
            params![self.selected_db, key, element],
            |row| row.get(0),
        )
        .optional()
        .map_err(Into::into)
    }

    /// VSETATTR - Set attributes for an element
    #[cfg(feature = "vectors")]
    pub fn vsetattr(&self, key: &str, element: &str, attributes: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let rows = conn.execute(
            "UPDATE vector_sets SET attributes = ?
             WHERE key_id IN (SELECT id FROM keys WHERE db = ? AND key = ?)
             AND element = ?",
            params![attributes, self.selected_db, key, element],
        )?;

        Ok(rows > 0)
    }

    /// VRANDMEMBER - Get random element(s) from vector set
    #[cfg(feature = "vectors")]
    pub fn vrandmember(&self, key: &str, count: Option<i64>) -> Result<Vec<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let count = count.unwrap_or(1).max(1);

        let mut stmt = conn.prepare(
            "SELECT v.element FROM vector_sets v
             JOIN keys k ON v.key_id = k.id
             WHERE k.db = ? AND k.key = ?
             ORDER BY RANDOM()
             LIMIT ?",
        )?;

        let elements: Vec<String> = stmt
            .query_map(params![self.selected_db, key, count], |row| row.get(0))?
            .filter_map(|r| r.ok())
            .collect();

        Ok(elements)
    }

    /// VSIM - Vector similarity search
    /// Returns elements similar to query vector, sorted by similarity score
    #[cfg(feature = "vectors")]
    pub fn vsim(
        &self,
        key: &str,
        query: VectorInput,
        count: Option<i64>,
        with_scores: bool,
        filter: Option<&str>,
    ) -> Result<Vec<VectorSimResult>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let count = count.unwrap_or(10);

        // Resolve query vector
        let query_embedding = match query {
            VectorInput::Values(v) => v,
            VectorInput::Fp32Blob(bytes) => Self::bytes_to_embedding(&bytes),
            VectorInput::Element(ref elem) => {
                // Get embedding from existing element
                let bytes: Vec<u8> = conn
                    .query_row(
                        "SELECT v.embedding FROM vector_sets v
                         JOIN keys k ON v.key_id = k.id
                         WHERE k.db = ? AND k.key = ? AND v.element = ?
                         LIMIT 1",
                        params![self.selected_db, key, elem],
                        |row| row.get(0),
                    )
                    .map_err(|_| KvError::Other(format!("element '{}' not found", elem)))?;
                Self::bytes_to_embedding(&bytes)
            }
        };

        if query_embedding.is_empty() {
            return Err(KvError::Other("query vector cannot be empty".to_string()));
        }

        // Get all vectors for the key
        let mut stmt = conn.prepare(
            "SELECT v.element, v.embedding, v.attributes
             FROM vector_sets v
             JOIN keys k ON v.key_id = k.id
             WHERE k.db = ? AND k.key = ?",
        )?;

        let mut results: Vec<VectorSimResult> = stmt
            .query_map(params![self.selected_db, key], |row| {
                let element: String = row.get(0)?;
                let embedding_bytes: Vec<u8> = row.get(1)?;
                let attributes: Option<String> = row.get(2)?;
                Ok((element, embedding_bytes, attributes))
            })?
            .filter_map(|r| r.ok())
            .filter_map(|(element, embedding_bytes, attributes)| {
                let embedding = Self::bytes_to_embedding(&embedding_bytes);

                // Apply filter if provided (simple JSON attribute matching)
                if let Some(filter_expr) = filter {
                    if let Some(ref attrs) = attributes {
                        if !attrs.contains(filter_expr) {
                            return None;
                        }
                    } else {
                        return None;
                    }
                }

                // Calculate cosine similarity (default metric for Redis 8)
                let dot: f32 = query_embedding
                    .iter()
                    .zip(embedding.iter())
                    .map(|(a, b)| a * b)
                    .sum();
                let norm_a: f32 = query_embedding.iter().map(|x| x.powi(2)).sum::<f32>().sqrt();
                let norm_b: f32 = embedding.iter().map(|x| x.powi(2)).sum::<f32>().sqrt();

                let score = if norm_a == 0.0 || norm_b == 0.0 {
                    0.0
                } else {
                    (dot / (norm_a * norm_b)) as f64
                };

                Some(VectorSimResult {
                    element,
                    score,
                    attributes: if with_scores { attributes } else { None },
                })
            })
            .collect();

        // Sort by score (descending - higher similarity first)
        results.sort_by(|a, b| {
            b.score
                .partial_cmp(&a.score)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        results.truncate(count as usize);

        Ok(results)
    }

    // ========================================================================
    // Geo Commands (feature = "geo")
    // ========================================================================

    /// Helper to get or create a key for geo data (uses ZSet type like Redis)
    #[cfg(feature = "geo")]
    fn get_or_create_geo_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        use rusqlite::params;
        match conn
            .query_row(
                "SELECT id FROM keys WHERE db = ? AND key = ? LIMIT 1",
                params![self.selected_db, key],
                |row| row.get(0),
            )
            .optional()?
        {
            Some(id) => Ok(id),
            None => {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as i64;
                conn.execute(
                    "INSERT INTO keys (db, key, type, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
                    params![self.selected_db, key, "zset", now, now],
                )?;
                Ok(conn.last_insert_rowid())
            }
        }
    }

    /// Helper to get key_id if exists (for read-only geo operations)
    #[cfg(feature = "geo")]
    fn get_geo_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
        use rusqlite::params;
        Ok(conn
            .query_row(
                "SELECT id FROM keys WHERE db = ? AND key = ? LIMIT 1",
                params![self.selected_db, key],
                |row| row.get(0),
            )
            .optional()?)
    }

    /// Haversine formula to calculate distance between two points in meters
    #[cfg(feature = "geo")]
    fn haversine(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
        const EARTH_RADIUS_M: f64 = 6371000.0;
        let lat1_rad = lat1.to_radians();
        let lat2_rad = lat2.to_radians();
        let delta_lat = (lat2 - lat1).to_radians();
        let delta_lon = (lon2 - lon1).to_radians();

        let a = (delta_lat / 2.0).sin().powi(2)
            + lat1_rad.cos() * lat2_rad.cos() * (delta_lon / 2.0).sin().powi(2);
        let c = 2.0 * a.sqrt().atan2((1.0 - a).sqrt());

        EARTH_RADIUS_M * c
    }

    /// Encode longitude/latitude as an 11-character geohash
    #[cfg(feature = "geo")]
    fn encode_geohash(lon: f64, lat: f64) -> String {
        const BASE32: &[u8] = b"0123456789bcdefghjkmnpqrstuvwxyz";
        let mut hash = String::with_capacity(11);
        let mut min_lon = -180.0;
        let mut max_lon = 180.0;
        let mut min_lat = -90.0;
        let mut max_lat = 90.0;
        let mut is_lon = true;
        let mut bits = 0u8;
        let mut bit_count = 0;

        for _ in 0..55 {
            // 55 bits = 11 chars * 5 bits
            if is_lon {
                let mid = (min_lon + max_lon) / 2.0;
                if lon >= mid {
                    bits = (bits << 1) | 1;
                    min_lon = mid;
                } else {
                    bits <<= 1;
                    max_lon = mid;
                }
            } else {
                let mid = (min_lat + max_lat) / 2.0;
                if lat >= mid {
                    bits = (bits << 1) | 1;
                    min_lat = mid;
                } else {
                    bits <<= 1;
                    max_lat = mid;
                }
            }
            is_lon = !is_lon;
            bit_count += 1;

            if bit_count == 5 {
                hash.push(BASE32[bits as usize] as char);
                bits = 0;
                bit_count = 0;
            }
        }
        hash
    }

    /// Compute bounding box for radius query (returns min_lon, max_lon, min_lat, max_lat)
    #[cfg(feature = "geo")]
    fn bounding_box(lon: f64, lat: f64, radius_m: f64) -> (f64, f64, f64, f64) {
        // Approximate: 111320 meters per degree latitude
        let lat_delta = radius_m / 111320.0;
        // Longitude degrees shrink toward poles
        let lon_delta = radius_m / (111320.0 * lat.to_radians().cos().abs().max(0.0001));

        (
            (lon - lon_delta).max(-180.0),
            (lon + lon_delta).min(180.0),
            (lat - lat_delta).max(-85.05112878),
            (lat + lat_delta).min(85.05112878),
        )
    }

    /// Validate geo coordinates (Redis limits)
    #[cfg(feature = "geo")]
    fn validate_coords(lon: f64, lat: f64) -> Result<()> {
        if !(-180.0..=180.0).contains(&lon) {
            return Err(KvError::Other(
                "ERR invalid longitude, must be between -180 and 180".to_string(),
            ));
        }
        if !(-85.05112878..=85.05112878).contains(&lat) {
            return Err(KvError::Other(
                "ERR invalid latitude, must be between -85.05112878 and 85.05112878".to_string(),
            ));
        }
        Ok(())
    }

    /// GEOADD key [NX|XX] [CH] longitude latitude member [lon lat member ...]
    /// Returns number of elements added (or changed if CH)
    #[cfg(feature = "geo")]
    pub fn geoadd(
        &self,
        key: &str,
        members: &[(f64, f64, &str)], // (lon, lat, member)
        nx: bool,
        xx: bool,
        ch: bool,
    ) -> Result<i64> {
        use rusqlite::params;

        // Validate all coordinates first
        for (lon, lat, _) in members {
            Self::validate_coords(*lon, *lat)?;
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_geo_key(&conn, key)?;

        let mut count = 0i64;

        for (lon, lat, member) in members {
            let geohash = Self::encode_geohash(*lon, *lat);

            // Check if member exists
            let existing: Option<i64> = conn
                .query_row(
                    "SELECT id FROM geo_data WHERE key_id = ?1 AND member = ?2",
                    params![key_id, member],
                    |row| row.get(0),
                )
                .ok();

            match (existing, nx, xx) {
                // NX: only add if doesn't exist
                (Some(_), true, _) => continue,
                // XX: only update if exists
                (None, _, true) => continue,
                // Update existing
                (Some(geo_id), _, _) => {
                    let changed = conn.execute(
                        "UPDATE geo_data SET longitude = ?1, latitude = ?2, geohash = ?3
                         WHERE id = ?4",
                        params![lon, lat, geohash, geo_id],
                    )?;
                    // Update R*Tree entry
                    conn.execute(
                        "UPDATE geo_rtree SET min_lon = ?1, max_lon = ?1, min_lat = ?2, max_lat = ?2
                         WHERE id = ?3",
                        params![lon, lat, geo_id],
                    )?;
                    if ch && changed > 0 {
                        count += 1;
                    }
                }
                // Insert new
                (None, _, _) => {
                    conn.execute(
                        "INSERT INTO geo_data (key_id, member, longitude, latitude, geohash)
                         VALUES (?1, ?2, ?3, ?4, ?5)",
                        params![key_id, member, lon, lat, geohash],
                    )?;
                    let geo_id = conn.last_insert_rowid();
                    // Insert into R*Tree
                    conn.execute(
                        "INSERT INTO geo_rtree (id, min_lon, max_lon, min_lat, max_lat)
                         VALUES (?1, ?2, ?2, ?3, ?3)",
                        params![geo_id, lon, lat],
                    )?;
                    count += 1;
                }
            }
        }

        Ok(count)
    }

    /// GEOPOS key member [member ...]
    /// Returns array of [longitude, latitude] or nil for each member
    #[cfg(feature = "geo")]
    pub fn geopos(&self, key: &str, members: &[&str]) -> Result<Vec<Option<(f64, f64)>>> {
        use rusqlite::params;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = match self.get_geo_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(members.iter().map(|_| None).collect()),
        };

        let mut results = Vec::with_capacity(members.len());
        for member in members {
            let coords: Option<(f64, f64)> = conn
                .query_row(
                    "SELECT longitude, latitude FROM geo_data WHERE key_id = ?1 AND member = ?2",
                    params![key_id, member],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .ok();
            results.push(coords);
        }
        Ok(results)
    }

    /// GEODIST key member1 member2 [M|KM|MI|FT]
    /// Returns distance between two members, or nil if either doesn't exist
    #[cfg(feature = "geo")]
    pub fn geodist(
        &self,
        key: &str,
        member1: &str,
        member2: &str,
        unit: crate::types::GeoUnit,
    ) -> Result<Option<f64>> {
        use rusqlite::params;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = match self.get_geo_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        let get_coords = |member: &str| -> Option<(f64, f64)> {
            conn.query_row(
                "SELECT longitude, latitude FROM geo_data WHERE key_id = ?1 AND member = ?2",
                params![key_id, member],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .ok()
        };

        let (lon1, lat1) = match get_coords(member1) {
            Some(c) => c,
            None => return Ok(None),
        };
        let (lon2, lat2) = match get_coords(member2) {
            Some(c) => c,
            None => return Ok(None),
        };

        let dist_m = Self::haversine(lon1, lat1, lon2, lat2);
        Ok(Some(unit.from_meters(dist_m)))
    }

    /// GEOHASH key member [member ...]
    /// Returns geohash strings for each member
    #[cfg(feature = "geo")]
    pub fn geohash(&self, key: &str, members: &[&str]) -> Result<Vec<Option<String>>> {
        use rusqlite::params;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = match self.get_geo_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(members.iter().map(|_| None).collect()),
        };

        let mut results = Vec::with_capacity(members.len());
        for member in members {
            let hash: Option<String> = conn
                .query_row(
                    "SELECT geohash FROM geo_data WHERE key_id = ?1 AND member = ?2",
                    params![key_id, member],
                    |row| row.get(0),
                )
                .ok();
            results.push(hash);
        }
        Ok(results)
    }

    /// GEOSEARCH key FROMMEMBER member | FROMLONLAT lon lat
    ///            BYRADIUS radius M|KM|MI|FT | BYBOX width height M|KM|MI|FT
    ///            [ASC|DESC] [COUNT n [ANY]] [WITHCOORD] [WITHDIST] [WITHHASH]
    #[cfg(feature = "geo")]
    pub fn geosearch(
        &self,
        key: &str,
        options: &crate::types::GeoSearchOptions,
    ) -> Result<Vec<crate::types::GeoMember>> {
        use rusqlite::params;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = match self.get_geo_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        // Get center coordinates
        let (center_lon, center_lat) = if let Some(ref member) = options.from_member {
            conn.query_row(
                "SELECT longitude, latitude FROM geo_data WHERE key_id = ?1 AND member = ?2",
                params![key_id, member],
                |row| Ok((row.get::<_, f64>(0)?, row.get::<_, f64>(1)?)),
            )
            .map_err(|_| KvError::Other("ERR member not found".to_string()))?
        } else if let Some((lon, lat)) = options.from_lonlat {
            Self::validate_coords(lon, lat)?;
            (lon, lat)
        } else {
            return Err(KvError::Other(
                "ERR FROMMEMBER or FROMLONLAT required".to_string(),
            ));
        };

        // Get search area
        let (radius_m, is_box, box_dims) = if let Some((radius, unit)) = options.by_radius {
            (unit.to_meters(radius), false, (0.0, 0.0))
        } else if let Some((width, height, unit)) = options.by_box {
            // For box, use diagonal/2 as radius for R*Tree pre-filter
            let w_m = unit.to_meters(width);
            let h_m = unit.to_meters(height);
            let radius = (w_m * w_m + h_m * h_m).sqrt() / 2.0;
            (radius, true, (w_m, h_m))
        } else {
            return Err(KvError::Other(
                "ERR BYRADIUS or BYBOX required".to_string(),
            ));
        };

        // Compute bounding box for R*Tree query
        let (min_lon, max_lon, min_lat, max_lat) =
            Self::bounding_box(center_lon, center_lat, radius_m);

        // Query R*Tree for candidates, then join with geo_data
        let mut stmt = conn.prepare(
            "SELECT g.member, g.longitude, g.latitude, g.geohash
             FROM geo_data g
             INNER JOIN geo_rtree r ON g.id = r.id
             WHERE g.key_id = ?1
               AND r.min_lon >= ?2 AND r.max_lon <= ?3
               AND r.min_lat >= ?4 AND r.max_lat <= ?5",
        )?;

        let candidates = stmt.query_map(
            params![key_id, min_lon, max_lon, min_lat, max_lat],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, f64>(1)?,
                    row.get::<_, f64>(2)?,
                    row.get::<_, String>(3)?,
                ))
            },
        )?;

        let mut results: Vec<crate::types::GeoMember> = Vec::new();

        for candidate in candidates {
            let (member, lon, lat, geohash) = candidate?;
            let dist_m = Self::haversine(center_lon, center_lat, lon, lat);

            // Apply precise filter
            let in_range = if is_box {
                // Box filter: check if within box dimensions
                let (box_w_m, box_h_m) = box_dims;
                let dx = Self::haversine(center_lon, center_lat, lon, center_lat);
                let dy = Self::haversine(center_lon, center_lat, center_lon, lat);
                dx <= box_w_m / 2.0 && dy <= box_h_m / 2.0
            } else {
                dist_m <= radius_m
            };

            if in_range {
                results.push(crate::types::GeoMember {
                    member,
                    longitude: lon,
                    latitude: lat,
                    geohash: if options.with_hash {
                        Some(geohash)
                    } else {
                        None
                    },
                    distance: if options.with_dist {
                        // Convert to requested unit (default meters)
                        let unit = options
                            .by_radius
                            .map(|(_, u)| u)
                            .or(options.by_box.map(|(_, _, u)| u))
                            .unwrap_or(crate::types::GeoUnit::Meters);
                        Some(unit.from_meters(dist_m))
                    } else {
                        None
                    },
                });
            }
        }

        // Sort by distance
        results.sort_by(|a, b| {
            let dist_a = Self::haversine(center_lon, center_lat, a.longitude, a.latitude);
            let dist_b = Self::haversine(center_lon, center_lat, b.longitude, b.latitude);
            if options.ascending {
                dist_a.partial_cmp(&dist_b).unwrap_or(std::cmp::Ordering::Equal)
            } else {
                dist_b.partial_cmp(&dist_a).unwrap_or(std::cmp::Ordering::Equal)
            }
        });

        // Apply COUNT limit
        if let Some(count) = options.count {
            results.truncate(count);
        }

        Ok(results)
    }

    /// GEOSEARCHSTORE dest src [options] [STOREDIST]
    /// Store results as sorted set with geohash or distance as score
    #[cfg(feature = "geo")]
    pub fn geosearchstore(
        &self,
        dest: &str,
        src: &str,
        options: &crate::types::GeoSearchOptions,
        store_dist: bool,
    ) -> Result<i64> {
        // Need with_dist and with_hash for score calculation
        let mut opts = options.clone();
        opts.with_dist = true;
        opts.with_hash = true;

        // Search source
        let results = self.geosearch(src, &opts)?;
        let count = results.len() as i64;

        if results.is_empty() {
            // Delete dest if no results
            self.del(&[dest])?;
            return Ok(0);
        }

        // Store as sorted set using ZMember
        let members: Vec<crate::types::ZMember> = results
            .iter()
            .map(|m| {
                let score = if store_dist {
                    m.distance.unwrap_or(0.0)
                } else {
                    // Use geohash as score (convert first 8 chars to integer-ish)
                    let hash = m.geohash.as_deref().unwrap_or("");
                    hash.chars().take(8).fold(0.0, |acc, c| {
                        acc * 32.0 + (c.to_digit(36).unwrap_or(0) as f64)
                    })
                };
                crate::types::ZMember::new(score, m.member.as_bytes().to_vec())
            })
            .collect();

        // Delete existing dest and add new members
        self.del(&[dest])?;
        self.zadd(dest, &members)?;

        Ok(count)
    }

    // ========================================================================
    // HyperLogLog Commands (Probabilistic Cardinality)
    // ========================================================================

    /// HyperLogLog precision: 2^14 = 16384 registers
    const HLL_P: u8 = 14;
    /// Number of registers
    const HLL_M: usize = 1 << 14; // 16384

    /// Hash an element and return (register_index, leading_zeros + 1)
    fn hll_hash(element: &[u8]) -> (usize, u8) {
        // Use std hash for simplicity (deterministic for same input)
        use std::hash::{Hash, Hasher};
        use std::collections::hash_map::DefaultHasher;

        let mut hasher = DefaultHasher::new();
        element.hash(&mut hasher);
        let hash = hasher.finish();

        // First HLL_P bits = register index
        let index = (hash >> (64 - Self::HLL_P)) as usize;
        // Remaining bits for leading zeros calculation
        let w = (hash << Self::HLL_P) | (1 << (Self::HLL_P - 1));
        let leading_zeros = w.leading_zeros() as u8 + 1;
        (index, leading_zeros.min(63)) // Cap at 63 (6 bits max)
    }

    /// Estimate cardinality from registers using HyperLogLog++ algorithm
    fn hll_estimate(registers: &[u8]) -> f64 {
        let m = registers.len() as f64;
        // Alpha constant for bias correction
        let alpha = 0.7213 / (1.0 + 1.079 / m);

        // Harmonic mean
        let sum: f64 = registers.iter().map(|&r| 2f64.powi(-(r as i32))).sum();
        let raw = alpha * m * m / sum;

        // Small range correction (linear counting)
        let zeros = registers.iter().filter(|&&r| r == 0).count() as f64;
        if raw <= 2.5 * m && zeros > 0.0 {
            return m * (m / zeros).ln();
        }

        // Large range correction (not needed for 64-bit hash)
        raw
    }

    /// Create HLL key helper
    fn create_hll_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();
        conn.execute(
            "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1)",
            params![db, key, KeyType::Hll as i32, now],
        )?;
        Ok(conn.last_insert_rowid())
    }

    /// Get or create HLL key helper
    fn get_or_create_hll_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let existing: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match existing {
            Ok((key_id, key_type, expire_at)) => {
                if let Some(exp) = expire_at {
                    if exp <= now {
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        return self.create_hll_key(conn, key);
                    }
                }
                if key_type != KeyType::Hll as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(key_id)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => self.create_hll_key(conn, key),
            Err(e) => Err(e.into()),
        }
    }

    /// Get HLL key_id if it exists and is HLL type
    fn get_hll_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok((key_id, key_type, expire_at)) => {
                if let Some(exp) = expire_at {
                    if exp <= now {
                        return Ok(None);
                    }
                }
                if key_type != KeyType::Hll as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// PFADD key element [element ...] - Add elements to HyperLogLog
    /// Returns true if at least one register was modified
    pub fn pfadd(&self, key: &str, elements: &[&[u8]]) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();
        let key_id = self.get_or_create_hll_key(&conn, key)?;

        // Get or create registers
        let mut registers: Vec<u8> = conn
            .query_row(
                "SELECT registers FROM hll WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .unwrap_or_else(|_| vec![0u8; Self::HLL_M]);

        // Track if any register was updated
        let mut modified = false;

        for element in elements {
            let (index, count) = Self::hll_hash(element);
            if count > registers[index] {
                registers[index] = count;
                modified = true;
            }
        }

        if modified {
            // Update or insert registers
            conn.execute(
                "INSERT INTO hll (key_id, registers) VALUES (?1, ?2)
                 ON CONFLICT(key_id) DO UPDATE SET registers = excluded.registers",
                params![key_id, registers],
            )?;
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(modified)
    }

    /// PFCOUNT key [key ...] - Get cardinality estimate
    /// If multiple keys, returns cardinality of their union
    pub fn pfcount(&self, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        if keys.len() == 1 {
            // Single key - simple case
            let key_id = match self.get_hll_key_id(&conn, keys[0])? {
                Some(id) => id,
                None => return Ok(0),
            };

            let registers: Vec<u8> = conn
                .query_row(
                    "SELECT registers FROM hll WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get(0),
                )
                .unwrap_or_else(|_| vec![0u8; Self::HLL_M]);

            return Ok(Self::hll_estimate(&registers).round() as i64);
        }

        // Multiple keys - merge and estimate
        let mut merged = vec![0u8; Self::HLL_M];

        for key in keys {
            if let Some(key_id) = self.get_hll_key_id(&conn, key)? {
                let registers: Vec<u8> = conn
                    .query_row(
                        "SELECT registers FROM hll WHERE key_id = ?1",
                        params![key_id],
                        |row| row.get(0),
                    )
                    .unwrap_or_else(|_| vec![0u8; Self::HLL_M]);

                for (i, &r) in registers.iter().enumerate() {
                    merged[i] = merged[i].max(r);
                }
            }
        }

        Ok(Self::hll_estimate(&merged).round() as i64)
    }

    /// PFMERGE destkey sourcekey [sourcekey ...] - Merge HLLs into destination
    pub fn pfmerge(&self, dest: &str, sources: &[&str]) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        // Initialize merged registers
        let mut merged = vec![0u8; Self::HLL_M];

        // Merge all source HLLs
        for source in sources {
            if let Some(key_id) = self.get_hll_key_id(&conn, source)? {
                let registers: Vec<u8> = conn
                    .query_row(
                        "SELECT registers FROM hll WHERE key_id = ?1",
                        params![key_id],
                        |row| row.get(0),
                    )
                    .unwrap_or_else(|_| vec![0u8; Self::HLL_M]);

                for (i, &r) in registers.iter().enumerate() {
                    merged[i] = merged[i].max(r);
                }
            }
        }

        // Create or update destination
        let dest_key_id = self.get_or_create_hll_key(&conn, dest)?;

        conn.execute(
            "INSERT INTO hll (key_id, registers) VALUES (?1, ?2)
             ON CONFLICT(key_id) DO UPDATE SET registers = excluded.registers",
            params![dest_key_id, merged],
        )?;
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, dest_key_id],
        )?;

        Ok(())
    }

    // ========================================================================
    // Bloom Filter Commands (Probabilistic Set Membership)
    // ========================================================================

    /// Calculate optimal Bloom filter parameters
    /// Returns (bit_array_size, num_hash_functions)
    fn bf_optimal_params(error_rate: f64, capacity: i64) -> (usize, usize) {
        let n = capacity as f64;
        let p = error_rate;
        // m = -n * ln(p) / (ln(2)^2)
        let m = (-n * p.ln() / (2f64.ln().powi(2))).ceil() as usize;
        // k = (m / n) * ln(2)
        let k = ((m as f64 / n) * 2f64.ln()).ceil() as usize;
        (m.max(8), k.max(1)) // Minimum 1 byte and 1 hash
    }

    /// Get hash indices for an item using double hashing
    fn bf_get_indices(item: &[u8], size: usize, num_hashes: usize) -> Vec<usize> {
        use std::hash::{Hash, Hasher};
        use std::collections::hash_map::DefaultHasher;

        // First hash
        let mut hasher1 = DefaultHasher::new();
        item.hash(&mut hasher1);
        let h1 = hasher1.finish() as usize;

        // Second hash (with salt)
        let mut hasher2 = DefaultHasher::new();
        item.hash(&mut hasher2);
        0x01u8.hash(&mut hasher2);
        let h2 = hasher2.finish() as usize;

        (0..num_hashes)
            .map(|i| (h1.wrapping_add(i.wrapping_mul(h2))) % size)
            .collect()
    }

    /// Create Bloom filter key helper
    fn create_bf_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();
        conn.execute(
            "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1)",
            params![db, key, KeyType::BloomFilter as i32, now],
        )?;
        Ok(conn.last_insert_rowid())
    }

    /// Get Bloom filter key_id if it exists
    fn get_bf_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok((key_id, key_type, expire_at)) => {
                if let Some(exp) = expire_at {
                    if exp <= now {
                        return Ok(None);
                    }
                }
                if key_type != KeyType::BloomFilter as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// BF.RESERVE key error_rate capacity - Create a Bloom filter
    pub fn bf_reserve(&self, key: &str, error_rate: f64, capacity: i64) -> Result<()> {
        if error_rate <= 0.0 || error_rate >= 1.0 {
            return Err(KvError::InvalidArgument("error_rate must be between 0 and 1".into()));
        }
        if capacity <= 0 {
            return Err(KvError::InvalidArgument("capacity must be positive".into()));
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        // Check if key exists
        let existing: std::result::Result<i64, _> = conn.query_row(
            "SELECT id FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| row.get(0),
        );

        if existing.is_ok() {
            return Err(KvError::Other("key already exists".into()));
        }

        // Calculate parameters
        let (size, num_hashes) = Self::bf_optimal_params(error_rate, capacity);
        let byte_size = (size + 7) / 8; // Round up to bytes
        let bits = vec![0u8; byte_size];

        // Create key
        let key_id = self.create_bf_key(&conn, key)?;

        // Create filter
        conn.execute(
            "INSERT INTO bloom_filters (key_id, bits, size, num_hashes, capacity, error_rate, items_added)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0)",
            params![key_id, bits, size as i64, num_hashes as i64, capacity, error_rate],
        )?;

        conn.execute(
            "UPDATE keys SET updated_at = ?1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(())
    }

    /// BF.ADD key item - Add an item to the filter
    /// Returns true if the item was newly added (wasn't already possibly present)
    pub fn bf_add(&self, key: &str, item: &[u8]) -> Result<bool> {
        let results = self.bf_madd(key, &[item])?;
        Ok(results.first().copied().unwrap_or(false))
    }

    /// BF.MADD key item [item ...] - Add multiple items
    /// Returns a vec of bools, true for each newly added item
    pub fn bf_madd(&self, key: &str, items: &[&[u8]]) -> Result<Vec<bool>> {
        // First check if key exists, auto-create if needed
        {
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            if self.get_bf_key_id(&conn, key)?.is_none() {
                drop(conn);
                // Auto-create with default params (1% error, 1000 capacity)
                self.bf_reserve(key, 0.01, 1000)?;
            }
        }

        // Now operate on the filter
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = self.get_bf_key_id(&conn, key)?.ok_or(KvError::NotFound)?;

        // Get filter data
        let (mut bits, size, num_hashes): (Vec<u8>, i64, i64) = conn.query_row(
            "SELECT bits, size, num_hashes FROM bloom_filters WHERE key_id = ?1",
            params![key_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;

        let size = size as usize;
        let num_hashes = num_hashes as usize;
        let mut results = Vec::with_capacity(items.len());
        let mut any_added = false;

        for item in items {
            let indices = Self::bf_get_indices(item, size, num_hashes);

            // Check if already present
            let was_present = indices.iter().all(|&idx| {
                let byte_idx = idx / 8;
                let bit_idx = idx % 8;
                byte_idx < bits.len() && (bits[byte_idx] & (1 << bit_idx)) != 0
            });

            if was_present {
                results.push(false);
            } else {
                // Set all bits
                for idx in indices {
                    let byte_idx = idx / 8;
                    let bit_idx = idx % 8;
                    if byte_idx < bits.len() {
                        bits[byte_idx] |= 1 << bit_idx;
                    }
                }
                results.push(true);
                any_added = true;
            }
        }

        if any_added {
            let added_count = results.iter().filter(|&&x| x).count() as i64;
            conn.execute(
                "UPDATE bloom_filters SET bits = ?1, items_added = items_added + ?2 WHERE key_id = ?3",
                params![bits, added_count, key_id],
            )?;
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(results)
    }

    /// BF.EXISTS key item - Check if item possibly exists
    pub fn bf_exists(&self, key: &str, item: &[u8]) -> Result<bool> {
        let results = self.bf_mexists(key, &[item])?;
        Ok(results.first().copied().unwrap_or(false))
    }

    /// BF.MEXISTS key item [item ...] - Check multiple items
    pub fn bf_mexists(&self, key: &str, items: &[&[u8]]) -> Result<Vec<bool>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_bf_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![false; items.len()]),
        };

        // Get filter data
        let (bits, size, num_hashes): (Vec<u8>, i64, i64) = conn.query_row(
            "SELECT bits, size, num_hashes FROM bloom_filters WHERE key_id = ?1",
            params![key_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;

        let size = size as usize;
        let num_hashes = num_hashes as usize;

        let results: Vec<bool> = items
            .iter()
            .map(|item| {
                let indices = Self::bf_get_indices(item, size, num_hashes);
                indices.iter().all(|&idx| {
                    let byte_idx = idx / 8;
                    let bit_idx = idx % 8;
                    byte_idx < bits.len() && (bits[byte_idx] & (1 << bit_idx)) != 0
                })
            })
            .collect();

        Ok(results)
    }

    /// BF.CARD key - Get estimated number of items added
    pub fn bf_card(&self, key: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_bf_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let items_added: i64 = conn.query_row(
            "SELECT items_added FROM bloom_filters WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        Ok(items_added)
    }

    /// BF.INFO key - Get filter information
    pub fn bf_info(&self, key: &str) -> Result<Option<crate::types::BloomFilterInfo>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_bf_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        let (capacity, size, num_hashes, items_added, error_rate): (i64, i64, i64, i64, f64) = conn.query_row(
            "SELECT capacity, size, num_hashes, items_added, error_rate FROM bloom_filters WHERE key_id = ?1",
            params![key_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
        )?;

        Ok(Some(crate::types::BloomFilterInfo {
            capacity,
            size,
            num_hashes,
            items_added,
            error_rate,
        }))
    }

    // ========================================================================
    // Time Series Commands
    // ========================================================================

    /// Create TimeSeries key helper
    fn create_ts_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();
        conn.execute(
            "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1)",
            params![db, key, KeyType::TimeSeries as i32, now],
        )?;
        Ok(conn.last_insert_rowid())
    }

    /// Get or create TimeSeries key helper
    fn get_or_create_ts_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let existing: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match existing {
            Ok((key_id, key_type, expire_at)) => {
                if let Some(exp) = expire_at {
                    if exp <= now {
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        return self.create_ts_key(conn, key);
                    }
                }
                if key_type != KeyType::TimeSeries as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(key_id)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => self.create_ts_key(conn, key),
            Err(e) => Err(e.into()),
        }
    }

    /// Get TimeSeries key_id if it exists
    fn get_ts_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok((key_id, key_type, expire_at)) => {
                if let Some(exp) = expire_at {
                    if exp <= now {
                        return Ok(None);
                    }
                }
                if key_type != KeyType::TimeSeries as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// TS.ADD key timestamp value - Add a data point
    /// timestamp=0 means use current time; returns the actual timestamp used
    pub fn ts_add(&self, key: &str, timestamp: i64, value: f64) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let ts = if timestamp == 0 { now } else { timestamp };
        let key_id = self.get_or_create_ts_key(&conn, key)?;

        // Insert data point (UPSERT for duplicate timestamps)
        conn.execute(
            "INSERT INTO timeseries (key_id, timestamp, value) VALUES (?1, ?2, ?3)
             ON CONFLICT(key_id, timestamp) DO UPDATE SET value = excluded.value",
            params![key_id, ts, value],
        )?;

        // Update or create metadata
        conn.execute(
            "INSERT INTO timeseries_meta (key_id, total_samples, first_timestamp, last_timestamp)
             VALUES (?1, 1, ?2, ?2)
             ON CONFLICT(key_id) DO UPDATE SET
                total_samples = total_samples + 1,
                first_timestamp = MIN(first_timestamp, excluded.first_timestamp),
                last_timestamp = MAX(last_timestamp, excluded.last_timestamp)",
            params![key_id, ts],
        )?;

        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(ts)
    }

    /// TS.GET key - Get the latest data point
    pub fn ts_get(&self, key: &str) -> Result<Option<(i64, f64)>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_ts_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        let result: std::result::Result<(i64, f64), _> = conn.query_row(
            "SELECT timestamp, value FROM timeseries WHERE key_id = ?1 ORDER BY timestamp DESC LIMIT 1",
            params![key_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        );

        match result {
            Ok((ts, val)) => Ok(Some((ts, val))),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// TS.RANGE key from to - Get data points in range
    /// from=-1 or from=0 means minimum, to=-1 or to=i64::MAX means maximum
    pub fn ts_range(&self, key: &str, from: i64, to: i64) -> Result<Vec<(i64, f64)>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_ts_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        // Handle -1 as "unbounded"
        let from_ts = if from == -1 { 0 } else { from };
        let to_ts = if to == -1 { i64::MAX } else { to };

        let mut stmt = conn.prepare(
            "SELECT timestamp, value FROM timeseries
             WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3
             ORDER BY timestamp ASC"
        )?;

        let results: Vec<(i64, f64)> = stmt
            .query_map(params![key_id, from_ts, to_ts], |row| Ok((row.get(0)?, row.get(1)?)))?
            .filter_map(|r| r.ok())
            .collect();

        Ok(results)
    }

    /// TS.RANGE with aggregation
    /// agg: "avg", "sum", "min", "max", "count", "first", "last"
    /// bucket: aggregation bucket size in milliseconds
    /// from=-1 means minimum, to=-1 means maximum
    pub fn ts_range_agg(
        &self,
        key: &str,
        from: i64,
        to: i64,
        agg: &str,
        bucket: i64,
    ) -> Result<Vec<(i64, f64)>> {
        if bucket <= 0 {
            return Err(KvError::InvalidArgument("bucket must be positive".into()));
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_ts_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        // Handle -1 as "unbounded"
        let from_ts = if from == -1 { 0 } else { from };
        let to_ts = if to == -1 { i64::MAX } else { to };

        // Build aggregation query based on type
        let agg_func = match agg.to_lowercase().as_str() {
            "avg" => "AVG(value)",
            "sum" => "SUM(value)",
            "min" => "MIN(value)",
            "max" => "MAX(value)",
            "count" => "COUNT(*)",
            "first" => "MIN(value)", // SQLite doesn't have FIRST_VALUE easily, use MIN as approximation
            "last" => "MAX(value)",  // Use MAX as approximation
            _ => return Err(KvError::InvalidArgument(format!("unknown aggregation: {}", agg))),
        };

        // For first/last, we need a different approach
        let query = if agg.to_lowercase() == "first" || agg.to_lowercase() == "last" {
            format!(
                "SELECT bucket_ts, {} FROM (
                    SELECT ((timestamp / ?4) * ?4) as bucket_ts, value,
                           ROW_NUMBER() OVER (PARTITION BY (timestamp / ?4) ORDER BY timestamp {}) as rn
                    FROM timeseries
                    WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3
                )
                WHERE rn = 1
                ORDER BY bucket_ts ASC",
                "value",
                if agg.to_lowercase() == "first" { "ASC" } else { "DESC" }
            )
        } else {
            // Align buckets to the first timestamp in the range
            // Formula: bucket_ts = first_ts + ((ts - first_ts) / bucket) * bucket
            format!(
                "WITH range_data AS (
                    SELECT timestamp, value,
                           (SELECT MIN(timestamp) FROM timeseries WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3) as first_ts
                    FROM timeseries
                    WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3
                )
                SELECT first_ts + (((timestamp - first_ts) / ?4) * ?4) as bucket_ts, {}
                FROM range_data
                GROUP BY bucket_ts
                ORDER BY bucket_ts ASC",
                agg_func
            )
        };

        let mut stmt = conn.prepare(&query)?;
        let results: Vec<(i64, f64)> = stmt
            .query_map(params![key_id, from_ts, to_ts, bucket], |row| Ok((row.get(0)?, row.get(1)?)))?
            .filter_map(|r| r.ok())
            .collect();

        Ok(results)
    }

    /// TS.INFO key - Get time series information
    pub fn ts_info(&self, key: &str) -> Result<Option<crate::types::TSInfo>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_ts_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        let result: std::result::Result<(i64, Option<i64>, Option<i64>), _> = conn.query_row(
            "SELECT total_samples, first_timestamp, last_timestamp FROM timeseries_meta WHERE key_id = ?1",
            params![key_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok((total_samples, first_timestamp, last_timestamp)) => {
                Ok(Some(crate::types::TSInfo {
                    total_samples,
                    first_timestamp,
                    last_timestamp,
                }))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                // Key exists but no metadata yet
                Ok(Some(crate::types::TSInfo {
                    total_samples: 0,
                    first_timestamp: None,
                    last_timestamp: None,
                }))
            }
            Err(e) => Err(e.into()),
        }
    }
}


#[cfg(test)]
mod tests;
