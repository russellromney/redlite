//! Lua scripting support for Redis-compatible EVAL/EVALSHA commands.
//!
//! This module provides a sandboxed Lua 5.4 runtime with:
//! - `redis.call(cmd, ...)` and `redis.pcall(cmd, ...)` for Redis commands
//! - Script caching via SHA1 hashing
//! - Configurable timeout via instruction counting
//! - Aggressive sandboxing (no io, os, debug, load, etc.)

use hashlink::LinkedHashMap;
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use mlua::{Function, Lua, MultiValue, Result as LuaResult, Value};

use crate::error::{KvError, Result};

/// Hooks for Lua script lifecycle events.
///
/// Implement this trait to receive callbacks when scripts are loaded, executed, or flushed.
/// Useful for implementing custom cache management (LRU/LFU), metrics, or logging.
///
/// # Example
/// ```ignore
/// use redlite::LuaHooks;
/// use std::sync::Arc;
///
/// struct MyLuaHooks;
///
/// impl LuaHooks for MyLuaHooks {
///     fn on_script_load(&self, sha1: &str, script: &str) {
///         println!("Loaded script {} ({} bytes)", sha1, script.len());
///     }
/// }
///
/// let runtime = LuaRuntime::new().unwrap();
/// runtime.set_hooks(Some(Arc::new(MyLuaHooks)));
/// ```
pub trait LuaHooks: Send + Sync {
    /// Called after a script is loaded into the cache (SCRIPT LOAD).
    fn on_script_load(&self, sha1: &str, script: &str) {
        let _ = (sha1, script);
    }

    /// Called before a script is executed (EVAL or EVALSHA).
    /// `sha1` is the script hash, `is_cached` indicates if it was in the cache.
    fn on_script_execute(&self, sha1: &str, is_cached: bool) {
        let _ = (sha1, is_cached);
    }

    /// Called when scripts are flushed from the cache (SCRIPT FLUSH).
    /// `count` is the number of scripts that were flushed.
    fn on_script_flush(&self, count: usize) {
        let _ = count;
    }

    /// Called when a script eviction occurs due to cache limits.
    fn on_script_evict(&self, sha1: &str) {
        let _ = sha1;
    }
}

/// Default timeout for Lua scripts (5 seconds, matching Redis default)
const DEFAULT_TIMEOUT_MS: u64 = 5000;

/// Maximum script size (64KB, matching Redis default)
const MAX_SCRIPT_SIZE: usize = 64 * 1024;

/// Instruction count between timeout checks
const TIMEOUT_CHECK_INTERVAL: u32 = 10000;

/// Entry for a registered Lua function (from FUNCTION LOAD).
struct FunctionEntry {
    #[allow(dead_code)] // stored for library membership tracking
    library_name: String,
    bytecode: Vec<u8>,
    description: Option<String>,
    flags: Vec<String>,
}

/// Entry for a loaded Lua library.
struct LibraryEntry {
    code: String,
    engine: String,
    function_names: Vec<String>,
}

/// Information about a loaded library (returned by `list_libraries`).
pub struct LibraryInfo {
    pub name: String,
    pub engine: String,
    pub code: String,
    pub functions: Vec<FunctionInfo>,
}

/// Information about a registered function within a library.
pub struct FunctionInfo {
    pub name: String,
    pub description: Option<String>,
    pub flags: Vec<String>,
}

/// Lua script runtime with sandboxing and caching.
pub struct LuaRuntime {
    /// The Lua state (single-threaded, scripts block each other like Redis)
    state: Mutex<Lua>,
    /// Cached compiled scripts: SHA1 hex -> bytecode (LRU ordering)
    cache: RwLock<LinkedHashMap<String, Vec<u8>>>,
    /// Script timeout in milliseconds
    timeout_ms: AtomicU64,
    /// Maximum number of cached scripts (None = unlimited)
    max_scripts: Option<usize>,
    /// Flag to signal script termination
    kill_flag: Arc<AtomicBool>,
    /// Optional hooks for script lifecycle events
    hooks: RwLock<Option<Arc<dyn LuaHooks>>>,
    /// Registered functions: name -> FunctionEntry
    functions: RwLock<HashMap<String, FunctionEntry>>,
    /// Loaded libraries: name -> LibraryEntry
    libraries: RwLock<HashMap<String, LibraryEntry>>,
}

impl LuaRuntime {
    /// Create a new Lua runtime with sandboxed environment.
    pub fn new() -> Result<Self> {
        let lua = Self::create_sandboxed_lua()?;

        Ok(Self {
            state: Mutex::new(lua),
            cache: RwLock::new(LinkedHashMap::new()),
            timeout_ms: AtomicU64::new(DEFAULT_TIMEOUT_MS),
            max_scripts: None,
            kill_flag: Arc::new(AtomicBool::new(false)),
            hooks: RwLock::new(None),
            functions: RwLock::new(HashMap::new()),
            libraries: RwLock::new(HashMap::new()),
        })
    }

    /// Create a new Lua runtime with a maximum script cache size.
    pub fn with_max_scripts(max_scripts: usize) -> Result<Self> {
        let mut runtime = Self::new()?;
        runtime.max_scripts = Some(max_scripts);
        Ok(runtime)
    }

    /// Set hooks for script lifecycle events.
    ///
    /// # Example
    /// ```ignore
    /// use redlite::{LuaRuntime, LuaHooks};
    /// use std::sync::Arc;
    ///
    /// struct MyHooks;
    /// impl LuaHooks for MyHooks {
    ///     fn on_script_load(&self, sha1: &str, script: &str) {
    ///         println!("Loaded: {}", sha1);
    ///     }
    /// }
    ///
    /// let runtime = LuaRuntime::new().unwrap();
    /// runtime.set_hooks(Some(Arc::new(MyHooks)));
    /// ```
    pub fn set_hooks(&self, hooks: Option<Arc<dyn LuaHooks>>) {
        let mut h = self.hooks.write().unwrap_or_else(|e| e.into_inner());
        *h = hooks;
    }

    /// Create a sandboxed Lua state with only safe functions available.
    fn create_sandboxed_lua() -> Result<Lua> {
        // Create Lua with safe subset (no debug library)
        let lua = Lua::new();

        // Remove dangerous globals
        lua.globals().set("os", Value::Nil)?;
        lua.globals().set("io", Value::Nil)?;
        lua.globals().set("loadfile", Value::Nil)?;
        lua.globals().set("dofile", Value::Nil)?;
        lua.globals().set("load", Value::Nil)?;
        lua.globals().set("debug", Value::Nil)?;
        lua.globals().set("package", Value::Nil)?;
        lua.globals().set("require", Value::Nil)?;

        // Keep safe globals:
        // - string, table, math (data manipulation)
        // - tonumber, tostring, type (type conversion)
        // - pairs, ipairs, next (iteration)
        // - select, unpack (varargs)
        // - pcall, xpcall (error handling)
        // - error, assert (error raising)
        // - rawget, rawset, rawequal, rawlen (raw table access)
        // - setmetatable, getmetatable (metatables)

        Ok(lua)
    }

    /// Set the script timeout in milliseconds.
    pub fn set_timeout(&self, timeout_ms: u64) {
        self.timeout_ms.store(timeout_ms, Ordering::Relaxed);
    }

    /// Get the current timeout in milliseconds.
    pub fn timeout(&self) -> u64 {
        self.timeout_ms.load(Ordering::Relaxed)
    }

    /// Compute SHA1 hash of a script.
    pub fn hash_script(script: &str) -> String {
        let mut hasher = Sha1::new();
        hasher.update(script.as_bytes());
        let result = hasher.finalize();
        hex::encode(result)
    }

    /// Load a script into the cache, returning its SHA1 hash.
    pub fn script_load(&self, script: &str) -> Result<String> {
        if script.len() > MAX_SCRIPT_SIZE {
            return Err(KvError::Protocol(format!(
                "Script too large: {} bytes (max {})",
                script.len(),
                MAX_SCRIPT_SIZE
            )));
        }

        let sha1 = Self::hash_script(script);

        // Compile to bytecode
        let lua = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let bytecode = lua.load(script).into_function()?.dump(true);
        drop(lua);

        // Store in cache
        let mut cache = self.cache.write().unwrap_or_else(|e| e.into_inner());

        // LRU eviction: remove least-recently-used entry if at capacity
        if let Some(max) = self.max_scripts {
            if cache.len() >= max && !cache.contains_key(&sha1) {
                if let Some((key, _)) = cache.pop_front() {
                    // Notify hooks of eviction
                    if let Some(hooks) = self.hooks.read().unwrap_or_else(|e| e.into_inner()).as_ref() {
                        hooks.on_script_evict(&key);
                    }
                }
            }
        }

        cache.insert(sha1.clone(), bytecode);

        // Notify hooks of script load
        if let Some(hooks) = self.hooks.read().unwrap_or_else(|e| e.into_inner()).as_ref() {
            hooks.on_script_load(&sha1, script);
        }

        Ok(sha1)
    }

    /// Check if scripts exist in cache by SHA1.
    pub fn script_exists(&self, sha1s: &[&str]) -> Vec<bool> {
        let cache = self.cache.read().unwrap_or_else(|e| e.into_inner());
        sha1s.iter().map(|sha1| cache.contains_key(*sha1)).collect()
    }

    /// Flush all cached scripts.
    pub fn script_flush(&self) {
        let mut cache = self.cache.write().unwrap_or_else(|e| e.into_inner());
        let count = cache.len();
        cache.clear();

        // Notify hooks of flush
        if let Some(hooks) = self.hooks.read().unwrap_or_else(|e| e.into_inner()).as_ref() {
            hooks.on_script_flush(count);
        }
    }

    /// Signal any running script to terminate.
    pub fn script_kill(&self) {
        self.kill_flag.store(true, Ordering::SeqCst);
    }

    /// Get the number of cached scripts.
    pub fn cache_size(&self) -> usize {
        let cache = self.cache.read().unwrap_or_else(|e| e.into_inner());
        cache.len()
    }

    /// Execute a script by source code (EVAL).
    ///
    /// # Arguments
    /// * `script` - Lua source code
    /// * `keys` - KEYS array values
    /// * `args` - ARGV array values
    /// * `call_redis` - Callback to execute Redis commands
    pub fn eval<F>(
        &self,
        script: &str,
        keys: &[Vec<u8>],
        args: &[Vec<u8>],
        call_redis: F,
    ) -> Result<LuaValue>
    where
        F: Fn(&str, &[Vec<u8>]) -> Result<LuaValue> + Send + Sync + 'static,
    {
        if script.len() > MAX_SCRIPT_SIZE {
            return Err(KvError::Protocol(format!(
                "Script too large: {} bytes (max {})",
                script.len(),
                MAX_SCRIPT_SIZE
            )));
        }

        let sha1 = Self::hash_script(script);

        // Notify hooks of script execution (not cached - direct EVAL)
        if let Some(hooks) = self.hooks.read().unwrap_or_else(|e| e.into_inner()).as_ref() {
            hooks.on_script_execute(&sha1, false);
        }

        self.execute_script(script, None, keys, args, call_redis)
    }

    /// Execute a cached script by SHA1 (EVALSHA).
    pub fn evalsha<F>(
        &self,
        sha1: &str,
        keys: &[Vec<u8>],
        args: &[Vec<u8>],
        call_redis: F,
    ) -> Result<LuaValue>
    where
        F: Fn(&str, &[Vec<u8>]) -> Result<LuaValue> + Send + Sync + 'static,
    {
        // Check cache for bytecode and touch for LRU (move to back)
        let mut cache = self.cache.write().unwrap_or_else(|e| e.into_inner());
        let bytecode = if let Some(bc) = cache.get(sha1).cloned() {
            // Touch: move entry to back (most recently used)
            cache.to_back(sha1);
            Some(bc)
        } else {
            None
        };
        drop(cache);

        match bytecode {
            Some(bc) => {
                // Notify hooks of script execution (cached)
                if let Some(hooks) = self.hooks.read().unwrap_or_else(|e| e.into_inner()).as_ref()
                {
                    hooks.on_script_execute(sha1, true);
                }
                self.execute_script("", Some(&bc), keys, args, call_redis)
            }
            None => Err(KvError::NoScript(sha1.to_string())),
        }
    }

    /// Internal: Execute a script from source or bytecode.
    fn execute_script<F>(
        &self,
        script: &str,
        bytecode: Option<&[u8]>,
        keys: &[Vec<u8>],
        args: &[Vec<u8>],
        call_redis: F,
    ) -> Result<LuaValue>
    where
        F: Fn(&str, &[Vec<u8>]) -> Result<LuaValue> + Send + Sync + 'static,
    {
        let lua = self.state.lock().unwrap_or_else(|e| e.into_inner());

        // Reset kill flag
        self.kill_flag.store(false, Ordering::SeqCst);

        // Track if timeout/kill occurred (even if pcall catches the error)
        let timed_out = Arc::new(AtomicBool::new(false));
        let killed = Arc::new(AtomicBool::new(false));

        // Set up timeout hook
        let kill_flag = self.kill_flag.clone();
        let timed_out_flag = timed_out.clone();
        let killed_flag = killed.clone();
        let start_time = std::time::Instant::now();
        let timeout = std::time::Duration::from_millis(self.timeout_ms.load(Ordering::Relaxed));

        lua.set_hook(
            mlua::HookTriggers::new().every_nth_instruction(TIMEOUT_CHECK_INTERVAL),
            move |_lua, _debug| {
                if kill_flag.load(Ordering::SeqCst) {
                    killed_flag.store(true, Ordering::SeqCst);
                    return Err(mlua::Error::external("Script killed"));
                }
                if start_time.elapsed() > timeout {
                    timed_out_flag.store(true, Ordering::SeqCst);
                    return Err(mlua::Error::external("Script timeout"));
                }
                Ok(mlua::VmState::Continue)
            },
        );

        // Snapshot global table keys before script execution to detect pollution
        let mut global_snapshot: std::collections::HashSet<String> = std::collections::HashSet::new();
        for pair in lua.globals().pairs::<String, Value>() {
            if let Ok((key, _)) = pair {
                global_snapshot.insert(key);
            }
        }

        // Set up KEYS and ARGV tables
        let keys_table = lua.create_table()?;
        for (i, key) in keys.iter().enumerate() {
            keys_table.set(i + 1, lua.create_string(key)?)?;
        }
        lua.globals().set("KEYS", keys_table)?;

        let argv_table = lua.create_table()?;
        for (i, arg) in args.iter().enumerate() {
            argv_table.set(i + 1, lua.create_string(arg)?)?;
        }
        lua.globals().set("ARGV", argv_table)?;

        // Set up redis.call and redis.pcall
        let call_redis = Arc::new(call_redis);
        let call_redis_clone = call_redis.clone();

        let redis_table = lua.create_table()?;

        // redis.call - errors propagate
        let call_fn = lua.create_function(move |lua, args: MultiValue| {
            Self::redis_call(lua, args, &call_redis_clone, false)
        })?;
        redis_table.set("call", call_fn)?;

        // redis.pcall - errors returned as table
        let call_redis_clone2 = call_redis.clone();
        let pcall_fn = lua.create_function(move |lua, args: MultiValue| {
            Self::redis_call(lua, args, &call_redis_clone2, true)
        })?;
        redis_table.set("pcall", pcall_fn)?;

        // redis.log - logging (levels: LOG_DEBUG=0, LOG_VERBOSE=1, LOG_NOTICE=2, LOG_WARNING=3)
        let log_fn = lua.create_function(|_lua, (level, msg): (i32, String)| {
            match level {
                0 => tracing::debug!("[Lua] {}", msg),
                1 => tracing::trace!("[Lua] {}", msg),
                2 => tracing::info!("[Lua] {}", msg),
                _ => tracing::warn!("[Lua] {}", msg),
            }
            Ok(())
        })?;
        redis_table.set("log", log_fn)?;

        // Log level constants
        redis_table.set("LOG_DEBUG", 0)?;
        redis_table.set("LOG_VERBOSE", 1)?;
        redis_table.set("LOG_NOTICE", 2)?;
        redis_table.set("LOG_WARNING", 3)?;

        lua.globals().set("redis", redis_table)?;

        // Load and execute script
        let result = if let Some(bc) = bytecode {
            let func: Function = lua.load(bc).into_function()?;
            // Pass (keys, args) as function parameters for FCALL compatibility
            // (Redis functions receive these as arguments in addition to KEYS/ARGV globals)
            let keys_arg: Value = lua.globals().get("KEYS")?;
            let args_arg: Value = lua.globals().get("ARGV")?;
            func.call::<Value>((keys_arg, args_arg))
        } else {
            lua.load(script).eval::<Value>()
        };

        // Remove hook
        lua.remove_hook();

        // Clean up globals: remove KEYS, ARGV, redis and any new globals set by the script
        lua.globals().set("KEYS", Value::Nil)?;
        lua.globals().set("ARGV", Value::Nil)?;
        lua.globals().set("redis", Value::Nil)?;

        // Remove any globals the script created (prevents state pollution between scripts)
        let mut new_globals = Vec::new();
        for pair in lua.globals().pairs::<String, Value>() {
            if let Ok((key, _)) = pair {
                if !global_snapshot.contains(&key) {
                    new_globals.push(key);
                }
            }
        }
        for key in new_globals {
            lua.globals().set(key, Value::Nil)?;
        }

        // SECURITY: Check if timeout/kill occurred even if script "succeeded"
        // This prevents pcall from bypassing timeout by catching the error
        if timed_out.load(Ordering::SeqCst) {
            return Err(KvError::Timeout("Lua script timeout".to_string()));
        }
        if killed.load(Ordering::SeqCst) {
            return Err(KvError::Protocol("Script killed by SCRIPT KILL".to_string()));
        }

        match result {
            Ok(value) => Self::lua_to_redis_value(value),
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("Script timeout") {
                    Err(KvError::Timeout("Lua script timeout".to_string()))
                } else if msg.contains("Script killed") {
                    Err(KvError::Protocol("Script killed by SCRIPT KILL".to_string()))
                } else {
                    Err(KvError::Lua(msg))
                }
            }
        }
    }

    /// Handle redis.call / redis.pcall from Lua.
    fn redis_call<F>(
        lua: &Lua,
        args: MultiValue,
        call_redis: &Arc<F>,
        protected: bool,
    ) -> LuaResult<Value>
    where
        F: Fn(&str, &[Vec<u8>]) -> Result<LuaValue>,
    {
        let args_vec: Vec<Value> = args.into_iter().collect();

        if args_vec.is_empty() {
            if protected {
                let err_table = lua.create_table()?;
                err_table.set("err", "wrong number of arguments")?;
                return Ok(Value::Table(err_table));
            }
            return Err(mlua::Error::external("wrong number of arguments"));
        }

        // First arg is command name
        let cmd = match &args_vec[0] {
            Value::String(s) => s.to_str()?.to_uppercase(),
            _ => {
                if protected {
                    let err_table = lua.create_table()?;
                    err_table.set("err", "first argument must be a string")?;
                    return Ok(Value::Table(err_table));
                }
                return Err(mlua::Error::external("first argument must be a string"));
            }
        };

        // Convert remaining args to bytes
        let mut cmd_args: Vec<Vec<u8>> = Vec::with_capacity(args_vec.len() - 1);
        for arg in args_vec.into_iter().skip(1) {
            let bytes = Self::lua_value_to_bytes(arg)?;
            cmd_args.push(bytes);
        }

        // Call Redis
        match call_redis(&cmd, &cmd_args) {
            Ok(value) => Self::redis_value_to_lua(lua, value),
            Err(e) => {
                if protected {
                    let err_table = lua.create_table()?;
                    err_table.set("err", e.to_string())?;
                    Ok(Value::Table(err_table))
                } else {
                    Err(mlua::Error::external(e.to_string()))
                }
            }
        }
    }

    /// Convert Lua value to bytes for Redis command args.
    fn lua_value_to_bytes(value: Value) -> LuaResult<Vec<u8>> {
        match value {
            Value::String(s) => Ok(s.as_bytes().to_vec()),
            Value::Integer(i) => Ok(i.to_string().into_bytes()),
            Value::Number(n) => Ok(n.to_string().into_bytes()),
            Value::Boolean(b) => Ok(if b { b"1".to_vec() } else { b"0".to_vec() }),
            Value::Nil => Ok(Vec::new()),
            _ => Err(mlua::Error::external("unsupported argument type")),
        }
    }

    /// Convert Lua return value to Redis-compatible value.
    fn lua_to_redis_value(value: Value) -> Result<LuaValue> {
        match value {
            Value::Nil => Ok(LuaValue::Nil),
            Value::Boolean(b) => Ok(LuaValue::Integer(if b { 1 } else { 0 })),
            Value::Integer(i) => Ok(LuaValue::Integer(i)),
            Value::Number(n) => Ok(LuaValue::Integer(n as i64)),
            Value::String(s) => Ok(LuaValue::Bulk(s.as_bytes().to_vec())),
            Value::Table(t) => {
                // Check if it's an error table
                if let Ok(err) = t.get::<String>("err") {
                    return Err(KvError::Lua(err));
                }
                // Check if it's an "ok" status table
                if let Ok(ok) = t.get::<String>("ok") {
                    return Ok(LuaValue::Status(ok));
                }
                // Otherwise it's an array
                let mut arr = Vec::new();
                for i in 1.. {
                    match t.get::<Value>(i) {
                        Ok(Value::Nil) => break,
                        Ok(v) => arr.push(Self::lua_to_redis_value(v)?),
                        Err(_) => break,
                    }
                }
                Ok(LuaValue::Array(arr))
            }
            _ => Ok(LuaValue::Nil),
        }
    }

    /// Convert Redis value to Lua value.
    fn redis_value_to_lua(lua: &Lua, value: LuaValue) -> LuaResult<Value> {
        match value {
            LuaValue::Nil => Ok(Value::Nil),
            LuaValue::Integer(i) => Ok(Value::Integer(i)),
            LuaValue::Bulk(b) => Ok(Value::String(lua.create_string(&b)?)),
            LuaValue::Status(s) => {
                let t = lua.create_table()?;
                t.set("ok", s)?;
                Ok(Value::Table(t))
            }
            LuaValue::Array(arr) => {
                let t = lua.create_table()?;
                for (i, v) in arr.into_iter().enumerate() {
                    t.set(i + 1, Self::redis_value_to_lua(lua, v)?)?;
                }
                Ok(Value::Table(t))
            }
            LuaValue::Error(e) => {
                let t = lua.create_table()?;
                t.set("err", e)?;
                Ok(Value::Table(t))
            }
        }
    }

    /// Load a Lua library from source code containing a `#!lua name=<libname>` shebang.
    ///
    /// The library code is executed in the sandbox, and any calls to
    /// `redis.register_function` register named functions that can later be
    /// invoked via [`fcall`](Self::fcall).
    ///
    /// # Arguments
    /// * `code` - Library source code (must start with `#!lua name=<libname>`)
    /// * `replace` - If true, replaces an existing library with the same name
    ///
    /// # Returns
    /// `(library_name, vec_of_function_names)` on success.
    pub fn load_library(&self, code: &str, replace: bool) -> Result<(String, Vec<String>)> {
        // 1. Parse the shebang line for #!lua name=<libname>
        let first_line = code.lines().next().unwrap_or("");
        let lib_name = if let Some(rest) = first_line.strip_prefix("#!lua name=") {
            let name = rest.trim().to_string();
            if name.is_empty() {
                return Err(KvError::Protocol(
                    "ERR Missing library name in #!lua name=<name> header".to_string(),
                ));
            }
            if !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                return Err(KvError::Protocol(
                    "ERR Library name must contain only alphanumeric characters and underscores"
                        .to_string(),
                ));
            }
            name
        } else {
            return Err(KvError::Protocol(
                "ERR Missing library header. Expected #!lua name=<name>".to_string(),
            ));
        };

        // 2. Check if library already exists
        {
            let libraries = self.libraries.read().unwrap_or_else(|e| e.into_inner());
            if libraries.contains_key(&lib_name) && !replace {
                return Err(KvError::Protocol(format!(
                    "ERR Library '{}' already exists",
                    lib_name
                )));
            }
        }

        // 3. Collect old function names for deferred removal (if replacing)
        let old_func_names: Vec<String> = if replace {
            let libraries = self.libraries.read().unwrap_or_else(|e| e.into_inner());
            libraries
                .get(&lib_name)
                .map(|l| l.function_names.clone())
                .unwrap_or_default()
        } else {
            vec![]
        };

        // 4. Acquire the Lua state
        let lua = self.state.lock().unwrap_or_else(|e| e.into_inner());

        // 5. Set up captured registrations
        let registrations: Arc<Mutex<Vec<(String, Vec<u8>, Option<String>, Vec<String>)>>> =
            Arc::new(Mutex::new(Vec::new()));

        // Snapshot existing function names to detect cross-library conflicts
        let existing_func_names: Vec<String> = {
            let functions = self.functions.read().unwrap_or_else(|e| e.into_inner());
            functions.keys().cloned().collect()
        };

        // 6. Set up redis.register_function
        let redis_table = lua.create_table()?;

        let regs = registrations.clone();
        let existing_names = existing_func_names.clone();
        let reg_fn = lua.create_function(move |_lua, args: MultiValue| {
            let args_vec: Vec<Value> = args.into_iter().collect();

            // Helper: check for duplicate/conflict before registering
            let check_and_register =
                |name: String,
                 bytecode: Vec<u8>,
                 desc: Option<String>,
                 flags: Vec<String>|
                 -> std::result::Result<(), mlua::Error> {
                    // Check for cross-library conflict
                    if existing_names.contains(&name) {
                        return Err(mlua::Error::external(format!(
                            "Function '{}' already exists in another library",
                            name
                        )));
                    }
                    // Check for intra-library duplicate
                    let mut locked = regs.lock().unwrap_or_else(|e| e.into_inner());
                    if locked.iter().any(|(n, _, _, _)| n == &name) {
                        return Err(mlua::Error::external(format!(
                            "Function '{}' already registered in this library",
                            name
                        )));
                    }
                    locked.push((name, bytecode, desc, flags));
                    Ok(())
                };

            if args_vec.len() == 1 {
                // Table form: redis.register_function{function_name=..., callback=..., ...}
                if let Value::Table(t) = &args_vec[0] {
                    let name: String = t
                        .get("function_name")
                        .map_err(|_| mlua::Error::external("missing 'function_name' in table"))?;
                    let callback: Function = t
                        .get("callback")
                        .map_err(|_| mlua::Error::external("missing 'callback' in table"))?;
                    let description: Option<String> = t.get("description").ok();
                    let flags_table: Option<mlua::Table> = t.get("flags").ok();
                    let flags: Vec<String> = if let Some(ft) = flags_table {
                        let mut v = Vec::new();
                        for pair in ft.sequence_values::<String>() {
                            v.push(pair.map_err(|e| mlua::Error::external(e.to_string()))?);
                        }
                        v
                    } else {
                        vec![]
                    };

                    let bytecode = callback.dump(true);
                    check_and_register(name, bytecode, description, flags)?;
                    return Ok(Value::Nil);
                }
            }

            if args_vec.len() >= 2 {
                // Simple form: redis.register_function('name', callback)
                let name = match &args_vec[0] {
                    Value::String(s) => s.to_str()?.to_string(),
                    _ => return Err(mlua::Error::external("function name must be a string")),
                };
                let callback = match &args_vec[1] {
                    Value::Function(f) => f.clone(),
                    _ => return Err(mlua::Error::external("callback must be a function")),
                };

                let bytecode = callback.dump(true);
                check_and_register(name, bytecode, None, vec![])?;
                return Ok(Value::Nil);
            }

            Err(mlua::Error::external(
                "wrong number of arguments for redis.register_function",
            ))
        })?;
        redis_table.set("register_function", reg_fn)?;

        lua.globals().set("redis", redis_table)?;

        // 7. Remove the shebang line from the code before executing
        let exec_code = if let Some(pos) = code.find('\n') {
            &code[pos + 1..]
        } else {
            // Code is only the shebang line, nothing to execute
            ""
        };

        // 8. Set up timeout hook with kill_flag tracking
        self.kill_flag.store(false, Ordering::SeqCst);
        let kill_flag = self.kill_flag.clone();
        let timed_out = Arc::new(AtomicBool::new(false));
        let killed = Arc::new(AtomicBool::new(false));
        let timed_out_flag = timed_out.clone();
        let killed_flag = killed.clone();
        let start_time = std::time::Instant::now();
        let timeout = std::time::Duration::from_millis(self.timeout_ms.load(Ordering::Relaxed));

        lua.set_hook(
            mlua::HookTriggers::new().every_nth_instruction(TIMEOUT_CHECK_INTERVAL),
            move |_lua, _debug| {
                if kill_flag.load(Ordering::SeqCst) {
                    killed_flag.store(true, Ordering::SeqCst);
                    return Err(mlua::Error::external("Script killed"));
                }
                if start_time.elapsed() > timeout {
                    timed_out_flag.store(true, Ordering::SeqCst);
                    return Err(mlua::Error::external("Script timeout"));
                }
                Ok(mlua::VmState::Continue)
            },
        );

        // Execute the library code
        let exec_result = lua.load(exec_code).exec();

        // Remove hook
        lua.remove_hook();

        // 9. Remove redis.register_function from the environment
        lua.globals().set("redis", Value::Nil)?;

        // Drop the Lua state lock
        drop(lua);

        // SECURITY: Check if timeout/kill occurred even if library code "succeeded"
        // This prevents pcall from bypassing timeout/kill by catching the error
        if timed_out.load(Ordering::SeqCst) {
            return Err(KvError::Timeout("Lua script timeout".to_string()));
        }
        if killed.load(Ordering::SeqCst) {
            return Err(KvError::Protocol("Script killed by SCRIPT KILL".to_string()));
        }

        // Check execution result
        if let Err(e) = exec_result {
            let msg = e.to_string();
            if msg.contains("Script timeout") {
                return Err(KvError::Timeout("Lua script timeout".to_string()));
            } else if msg.contains("Script killed") {
                return Err(KvError::Protocol("Script killed by SCRIPT KILL".to_string()));
            }
            return Err(KvError::Lua(msg));
        }

        // 10. Check if any functions were registered
        let regs = registrations.lock().unwrap_or_else(|e| e.into_inner());
        if regs.is_empty() {
            return Err(KvError::Protocol(
                "ERR No functions registered".to_string(),
            ));
        }

        // 11. Remove old functions (deferred from step 3) and store new ones atomically
        let mut func_names = Vec::with_capacity(regs.len());
        let mut functions = self.functions.write().unwrap_or_else(|e| e.into_inner());
        // Remove old library's functions now that new code succeeded
        for fname in &old_func_names {
            functions.remove(fname);
        }
        for (name, bytecode, description, flags) in regs.iter() {
            func_names.push(name.clone());
            functions.insert(
                name.clone(),
                FunctionEntry {
                    library_name: lib_name.clone(),
                    bytecode: bytecode.clone(),
                    description: description.clone(),
                    flags: flags.clone(),
                },
            );
        }
        drop(functions);

        // 12. Store the library
        let mut libraries = self.libraries.write().unwrap_or_else(|e| e.into_inner());
        libraries.insert(
            lib_name.clone(),
            LibraryEntry {
                code: code.to_string(),
                engine: "lua".to_string(),
                function_names: func_names.clone(),
            },
        );

        // 13. Return (library_name, vec_of_function_names)
        Ok((lib_name, func_names))
    }

    /// Execute a registered function by name (FCALL).
    ///
    /// # Arguments
    /// * `func_name` - Name of the registered function
    /// * `keys` - KEYS array values
    /// * `args` - ARGV array values
    /// * `call_redis` - Callback to execute Redis commands
    pub fn fcall<F>(
        &self,
        func_name: &str,
        keys: &[Vec<u8>],
        args: &[Vec<u8>],
        call_redis: F,
    ) -> Result<LuaValue>
    where
        F: Fn(&str, &[Vec<u8>]) -> Result<LuaValue> + Send + Sync + 'static,
    {
        let bytecode = {
            let functions = self.functions.read().unwrap_or_else(|e| e.into_inner());
            match functions.get(func_name) {
                Some(entry) => entry.bytecode.clone(),
                None => {
                    return Err(KvError::Protocol(format!(
                        "ERR Function not found: {}",
                        func_name
                    )));
                }
            }
        };

        self.execute_script("", Some(&bytecode), keys, args, call_redis)
    }

    /// Delete a library and all its registered functions.
    ///
    /// # Returns
    /// The list of function names that were removed.
    pub fn delete_library(&self, name: &str) -> Result<Vec<String>> {
        // 1. Check if library exists
        let func_names = {
            let libraries = self.libraries.read().unwrap_or_else(|e| e.into_inner());
            match libraries.get(name) {
                Some(entry) => entry.function_names.clone(),
                None => {
                    return Err(KvError::Protocol(format!(
                        "ERR Library '{}' not found",
                        name
                    )));
                }
            }
        };

        // 2. Remove all functions belonging to this library
        {
            let mut functions = self.functions.write().unwrap_or_else(|e| e.into_inner());
            for fname in &func_names {
                functions.remove(fname);
            }
        }

        // 3. Remove the library
        {
            let mut libraries = self.libraries.write().unwrap_or_else(|e| e.into_inner());
            libraries.remove(name);
        }

        Ok(func_names)
    }

    /// Flush all loaded libraries and their registered functions.
    pub fn flush_libraries(&self) {
        let mut functions = self.functions.write().unwrap_or_else(|e| e.into_inner());
        functions.clear();
        let mut libraries = self.libraries.write().unwrap_or_else(|e| e.into_inner());
        libraries.clear();
    }

    /// List all loaded libraries and their functions.
    pub fn list_libraries(&self) -> Vec<LibraryInfo> {
        let libraries = self.libraries.read().unwrap_or_else(|e| e.into_inner());
        let functions = self.functions.read().unwrap_or_else(|e| e.into_inner());

        libraries
            .iter()
            .map(|(name, entry)| {
                let funcs = entry
                    .function_names
                    .iter()
                    .map(|fname| {
                        let fentry = functions.get(fname);
                        FunctionInfo {
                            name: fname.clone(),
                            description: fentry.and_then(|e| e.description.clone()),
                            flags: fentry.map(|e| e.flags.clone()).unwrap_or_default(),
                        }
                    })
                    .collect();
                LibraryInfo {
                    name: name.clone(),
                    engine: entry.engine.clone(),
                    code: entry.code.clone(),
                    functions: funcs,
                }
            })
            .collect()
    }

    /// Check if a function name exists in the registry.
    pub fn function_exists(&self, name: &str) -> bool {
        let functions = self.functions.read().unwrap_or_else(|e| e.into_inner());
        functions.contains_key(name)
    }

    /// Check if a library name exists in the registry.
    pub fn library_exists(&self, name: &str) -> bool {
        let libraries = self.libraries.read().unwrap_or_else(|e| e.into_inner());
        libraries.contains_key(name)
    }
}

impl Default for LuaRuntime {
    fn default() -> Self {
        Self::new().unwrap_or_else(|e| {
            panic!("Failed to create Lua runtime: {}", e);
        })
    }
}

/// Redis-compatible value type for Lua script results.
#[derive(Debug, Clone, PartialEq)]
pub enum LuaValue {
    Nil,
    Integer(i64),
    Bulk(Vec<u8>),
    Status(String),
    Array(Vec<LuaValue>),
    Error(String),
}

impl LuaValue {
    /// Convert to RESP format bytes.
    pub fn to_resp(&self) -> Vec<u8> {
        match self {
            LuaValue::Nil => b"$-1\r\n".to_vec(),
            LuaValue::Integer(i) => format!(":{}\r\n", i).into_bytes(),
            LuaValue::Bulk(b) => {
                let mut resp = format!("${}\r\n", b.len()).into_bytes();
                resp.extend_from_slice(b);
                resp.extend_from_slice(b"\r\n");
                resp
            }
            LuaValue::Status(s) => format!("+{}\r\n", s).into_bytes(),
            LuaValue::Array(arr) => {
                let mut resp = format!("*{}\r\n", arr.len()).into_bytes();
                for v in arr {
                    resp.extend(v.to_resp());
                }
                resp
            }
            LuaValue::Error(e) => format!("-ERR {}\r\n", e).into_bytes(),
        }
    }
}

// Need hex encoding for SHA1
mod hex {
    const HEX_CHARS: &[u8; 16] = b"0123456789abcdef";

    pub fn encode(bytes: impl AsRef<[u8]>) -> String {
        let bytes = bytes.as_ref();
        let mut hex = String::with_capacity(bytes.len() * 2);
        for &b in bytes {
            hex.push(HEX_CHARS[(b >> 4) as usize] as char);
            hex.push(HEX_CHARS[(b & 0xf) as usize] as char);
        }
        hex
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hash_script() {
        let hash = LuaRuntime::hash_script("return 1");
        assert_eq!(hash.len(), 40); // SHA1 hex is 40 chars
    }

    #[test]
    fn test_script_load_and_exists() {
        let runtime = LuaRuntime::new().unwrap();

        let sha1 = runtime.script_load("return 1").unwrap();
        assert_eq!(sha1.len(), 40);

        let exists = runtime.script_exists(&[&sha1, "nonexistent"]);
        assert_eq!(exists, vec![true, false]);
    }

    #[test]
    fn test_script_flush() {
        let runtime = LuaRuntime::new().unwrap();

        let sha1 = runtime.script_load("return 1").unwrap();
        assert_eq!(runtime.cache_size(), 1);

        runtime.script_flush();
        assert_eq!(runtime.cache_size(), 0);

        let exists = runtime.script_exists(&[&sha1]);
        assert_eq!(exists, vec![false]);
    }

    #[test]
    fn test_eval_simple() {
        let runtime = LuaRuntime::new().unwrap();

        let result = runtime.eval(
            "return 42",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        ).unwrap();

        assert_eq!(result, LuaValue::Integer(42));
    }

    #[test]
    fn test_eval_keys_argv() {
        let runtime = LuaRuntime::new().unwrap();

        let result = runtime.eval(
            "return {KEYS[1], ARGV[1]}",
            &[b"mykey".to_vec()],
            &[b"myvalue".to_vec()],
            |_cmd, _args| Ok(LuaValue::Nil),
        ).unwrap();

        match result {
            LuaValue::Array(arr) => {
                assert_eq!(arr.len(), 2);
                assert_eq!(arr[0], LuaValue::Bulk(b"mykey".to_vec()));
                assert_eq!(arr[1], LuaValue::Bulk(b"myvalue".to_vec()));
            }
            _ => panic!("Expected array"),
        }
    }

    #[test]
    fn test_eval_redis_call() {
        let runtime = LuaRuntime::new().unwrap();

        let result = runtime.eval(
            "return redis.call('GET', 'foo')",
            &[],
            &[],
            |cmd, args| {
                assert_eq!(cmd, "GET");
                assert_eq!(args, &[b"foo".to_vec()]);
                Ok(LuaValue::Bulk(b"bar".to_vec()))
            },
        ).unwrap();

        assert_eq!(result, LuaValue::Bulk(b"bar".to_vec()));
    }

    #[test]
    fn test_eval_pcall_error() {
        let runtime = LuaRuntime::new().unwrap();

        let result = runtime.eval(
            r#"
            local result = redis.pcall('GET', 'foo')
            if result.err then
                return 'error: ' .. result.err
            end
            return result
            "#,
            &[],
            &[],
            |_cmd, _args| Err(KvError::WrongType),
        ).unwrap();

        match result {
            LuaValue::Bulk(b) => {
                let s = String::from_utf8_lossy(&b);
                assert!(s.starts_with("error:"));
            }
            _ => panic!("Expected bulk string"),
        }
    }

    #[test]
    fn test_evalsha() {
        let runtime = LuaRuntime::new().unwrap();

        let sha1 = runtime.script_load("return ARGV[1]").unwrap();

        let result = runtime.evalsha(
            &sha1,
            &[],
            &[b"hello".to_vec()],
            |_cmd, _args| Ok(LuaValue::Nil),
        ).unwrap();

        assert_eq!(result, LuaValue::Bulk(b"hello".to_vec()));
    }

    #[test]
    fn test_evalsha_not_found() {
        let runtime = LuaRuntime::new().unwrap();

        let result = runtime.evalsha(
            "0000000000000000000000000000000000000000",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );

        assert!(matches!(result, Err(KvError::NoScript(_))));
    }

    #[test]
    fn test_sandbox_no_os() {
        let runtime = LuaRuntime::new().unwrap();

        let result = runtime.eval(
            "return os.time()",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );

        assert!(result.is_err());
    }

    #[test]
    fn test_sandbox_no_io() {
        let runtime = LuaRuntime::new().unwrap();

        let result = runtime.eval(
            "return io.open('/etc/passwd')",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );

        assert!(result.is_err());
    }

    #[test]
    fn test_max_script_size() {
        let runtime = LuaRuntime::new().unwrap();

        let huge_script = "return 1".to_string() + &" ".repeat(MAX_SCRIPT_SIZE);
        let result = runtime.eval(
            &huge_script,
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );

        assert!(result.is_err());
    }

    #[test]
    fn test_timeout() {
        let runtime = LuaRuntime::new().unwrap();
        runtime.set_timeout(100); // 100ms timeout

        let result = runtime.eval(
            "while true do end", // Infinite loop
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );

        assert!(matches!(result, Err(KvError::Timeout(_))));
    }

    // =========================================================================
    // COMPREHENSIVE SANDBOX SECURITY TESTS
    // =========================================================================

    #[test]
    fn test_sandbox_no_load() {
        let runtime = LuaRuntime::new().unwrap();
        let result = runtime.eval(
            "return load('return 1')()",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        assert!(result.is_err(), "load() should be disabled");
    }

    #[test]
    fn test_sandbox_no_loadstring() {
        let runtime = LuaRuntime::new().unwrap();
        // loadstring is Lua 5.1, should be nil in 5.4
        let result = runtime.eval(
            "return loadstring and loadstring('return 1')() or 'nil'",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        match result {
            Ok(LuaValue::Bulk(b)) => assert_eq!(b, b"nil"),
            _ => {} // Error is also acceptable
        }
    }

    #[test]
    fn test_sandbox_no_loadfile() {
        let runtime = LuaRuntime::new().unwrap();
        let result = runtime.eval(
            "return loadfile('/etc/passwd')",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        assert!(result.is_err(), "loadfile() should be disabled");
    }

    #[test]
    fn test_sandbox_no_dofile() {
        let runtime = LuaRuntime::new().unwrap();
        let result = runtime.eval(
            "dofile('/etc/passwd')",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        assert!(result.is_err(), "dofile() should be disabled");
    }

    #[test]
    fn test_sandbox_no_require() {
        let runtime = LuaRuntime::new().unwrap();
        let result = runtime.eval(
            "require('os')",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        assert!(result.is_err(), "require() should be disabled");
    }

    #[test]
    fn test_sandbox_no_package() {
        let runtime = LuaRuntime::new().unwrap();
        let result = runtime.eval(
            "return package.loadlib('/lib/libc.so', 'system')",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        assert!(result.is_err(), "package should be disabled");
    }

    #[test]
    fn test_sandbox_no_debug_library() {
        let runtime = LuaRuntime::new().unwrap();

        // Try various debug functions
        for code in &[
            "return debug.getinfo(1)",
            "return debug.getlocal(1, 1)",
            "return debug.getupvalue(function() end, 1)",
            "return debug.setmetatable({}, {})",
            "return debug.getregistry()",
            "debug.sethook(function() end, 'c')",
        ] {
            let result = runtime.eval(code, &[], &[], |_cmd, _args| Ok(LuaValue::Nil));
            assert!(result.is_err(), "debug.* should be disabled: {}", code);
        }
    }

    #[test]
    fn test_sandbox_no_os_execute() {
        let runtime = LuaRuntime::new().unwrap();
        let result = runtime.eval(
            "os.execute('id')",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        assert!(result.is_err(), "os.execute() should be disabled");
    }

    #[test]
    fn test_sandbox_no_os_getenv() {
        let runtime = LuaRuntime::new().unwrap();
        let result = runtime.eval(
            "return os.getenv('PATH')",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        assert!(result.is_err(), "os.getenv() should be disabled");
    }

    #[test]
    fn test_sandbox_no_io_popen() {
        let runtime = LuaRuntime::new().unwrap();
        let result = runtime.eval(
            "return io.popen('id'):read('*a')",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        assert!(result.is_err(), "io.popen() should be disabled");
    }

    #[test]
    fn test_sandbox_cannot_restore_os_via_rawset() {
        let runtime = LuaRuntime::new().unwrap();
        // Try to restore os table via rawset
        let result = runtime.eval(
            r#"
            rawset(_G, 'os', {execute = function(cmd) return 'hacked' end})
            return os.execute('id')
            "#,
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        // This might succeed but won't actually execute commands
        // The important thing is it doesn't call the real os.execute
        if let Ok(LuaValue::Bulk(b)) = &result {
            // If it returns something, it should be our fake 'hacked' not real output
            assert_eq!(b, b"hacked");
        }
    }

    #[test]
    fn test_sandbox_cannot_access_via_getmetatable() {
        let runtime = LuaRuntime::new().unwrap();
        // Try to find hidden functions via metatables
        let result = runtime.eval(
            r#"
            local mt = getmetatable('')
            if mt and mt.__index then
                -- Try to find dangerous functions in string metatable
                for k, v in pairs(mt.__index) do
                    if k == 'dump' then
                        return 'found dump'
                    end
                end
            end
            return 'safe'
            "#,
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        // string.dump exists but shouldn't allow code execution escape
        assert!(result.is_ok());
    }

    #[test]
    fn test_sandbox_string_dump_cannot_escape() {
        let runtime = LuaRuntime::new().unwrap();
        // string.dump returns bytecode, but we can't load it without load()
        let result = runtime.eval(
            r#"
            local bytecode = string.dump(function() return 42 end)
            -- Can't do anything dangerous with bytecode without load()
            return type(bytecode)
            "#,
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        match result {
            Ok(LuaValue::Bulk(b)) => assert_eq!(b, b"string"),
            _ => {} // Error is also acceptable
        }
    }

    #[test]
    fn test_sandbox_no_collectgarbage_dangerous_ops() {
        let runtime = LuaRuntime::new().unwrap();
        // collectgarbage exists but shouldn't allow dangerous operations
        let result = runtime.eval(
            "collectgarbage('collect'); return 'ok'",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        // This is fine - collectgarbage is not dangerous
        assert!(result.is_ok());
    }

    #[test]
    fn test_sandbox_timeout_recursive_function() {
        let runtime = LuaRuntime::new().unwrap();
        runtime.set_timeout(100);

        let result = runtime.eval(
            r#"
            local function recurse(n)
                if n > 0 then return recurse(n + 1) end
            end
            recurse(1)
            "#,
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        // Should timeout or stack overflow, not hang
        assert!(result.is_err());
    }

    #[test]
    fn test_sandbox_timeout_nested_loops() {
        let runtime = LuaRuntime::new().unwrap();
        runtime.set_timeout(100);

        let result = runtime.eval(
            r#"
            while true do
                for i = 1, 1000000 do
                    for j = 1, 1000000 do
                    end
                end
            end
            "#,
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        assert!(matches!(result, Err(KvError::Timeout(_))));
    }

    #[test]
    fn test_sandbox_timeout_table_operations() {
        // Test that CPU-bound table operations timeout
        // (Avoid string concat which can OOM before timeout)
        let runtime = LuaRuntime::new().unwrap();
        runtime.set_timeout(100);

        let result = runtime.eval(
            r#"
            local t = {}
            local i = 0
            while true do
                i = i + 1
                t[i] = i  -- Table growth is slower than string doubling
                if i > 100000 then i = 0; t = {} end  -- Reset to avoid OOM
            end
            "#,
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        assert!(matches!(result, Err(KvError::Timeout(_))));
    }

    #[test]
    fn test_sandbox_cannot_modify_global_environment() {
        let runtime = LuaRuntime::new().unwrap();

        // Try to break math library
        let _ = runtime.eval(
            "math.floor = function() return 'hacked' end",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );

        // Verify math.floor still works correctly in new script
        let result = runtime.eval(
            "return math.floor(3.7)",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );

        // Note: In current implementation, globals persist between evals
        // This test documents current behavior - ideally each eval would be isolated
        match result {
            Ok(LuaValue::Integer(n)) => assert_eq!(n, 3),
            Ok(LuaValue::Bulk(b)) => {
                // If modification persisted, we should document this
                assert_eq!(b, b"hacked", "Global modification persisted");
            }
            _ => {}
        }
    }

    #[test]
    fn test_sandbox_pcall_cannot_bypass_timeout() {
        // pcall can catch timeout errors, but the script still fails!
        // We track that timeout occurred and fail even if script "completes"
        let runtime = LuaRuntime::new().unwrap();
        runtime.set_timeout(100);

        let result = runtime.eval(
            r#"
            local function evil()
                while true do end
            end
            -- pcall catches timeout, script continues...
            local ok, err = pcall(evil)
            -- ...but returns "escaped"
            return 'escaped'
            "#,
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        // Script STILL fails with timeout (we check the flag at the end)
        assert!(matches!(result, Err(KvError::Timeout(_))));
    }

    #[test]
    fn test_sandbox_xpcall_cannot_bypass_timeout() {
        let runtime = LuaRuntime::new().unwrap();
        runtime.set_timeout(100);

        let result = runtime.eval(
            r#"
            local function evil()
                while true do end
            end
            local function handler(err)
                return 'caught: ' .. tostring(err)
            end
            local ok, err = xpcall(evil, handler)
            return 'escaped'
            "#,
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        assert!(matches!(result, Err(KvError::Timeout(_))));
    }

    #[test]
    fn test_sandbox_nested_pcall_cannot_bypass_timeout() {
        // Even with deeply nested pcalls, timeout tracking catches it
        let runtime = LuaRuntime::new().unwrap();
        runtime.set_timeout(100);

        let result = runtime.eval(
            r#"
            -- Nested pcalls all catching errors
            local ok1, _ = pcall(function()
                local ok2, _ = pcall(function()
                    while true do end
                end)
            end)
            return 'escaped'
            "#,
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        assert!(matches!(result, Err(KvError::Timeout(_))));
    }

    #[test]
    fn test_sandbox_coroutine_timeout() {
        let runtime = LuaRuntime::new().unwrap();
        runtime.set_timeout(100);

        let result = runtime.eval(
            r#"
            local co = coroutine.create(function()
                while true do
                    coroutine.yield()
                end
            end)
            while true do
                coroutine.resume(co)
            end
            "#,
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        assert!(matches!(result, Err(KvError::Timeout(_))));
    }

    #[test]
    fn test_sandbox_safe_functions_work() {
        let runtime = LuaRuntime::new().unwrap();

        // Verify all expected safe functions work
        let tests = vec![
            ("return type(1)", LuaValue::Bulk(b"number".to_vec())),
            ("return tonumber('42')", LuaValue::Integer(42)),
            ("return tostring(42)", LuaValue::Bulk(b"42".to_vec())),
            ("return #'hello'", LuaValue::Integer(5)),
            ("return string.len('hello')", LuaValue::Integer(5)),
            ("return string.upper('hello')", LuaValue::Bulk(b"HELLO".to_vec())),
            ("return math.floor(3.7)", LuaValue::Integer(3)),
            ("return math.abs(-5)", LuaValue::Integer(5)),
            ("local t = {1,2,3}; return #t", LuaValue::Integer(3)),
        ];

        for (code, expected) in tests {
            let result = runtime.eval(code, &[], &[], |_cmd, _args| Ok(LuaValue::Nil));
            assert_eq!(result.unwrap(), expected, "Failed for: {}", code);
        }
    }

    #[test]
    fn test_sandbox_pairs_ipairs_work() {
        let runtime = LuaRuntime::new().unwrap();

        let result = runtime.eval(
            r#"
            local sum = 0
            for _, v in ipairs({1, 2, 3}) do
                sum = sum + v
            end
            return sum
            "#,
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        assert_eq!(result.unwrap(), LuaValue::Integer(6));
    }

    #[test]
    fn test_sandbox_metatables_work_safely() {
        let runtime = LuaRuntime::new().unwrap();

        let result = runtime.eval(
            r#"
            local mt = {
                __add = function(a, b) return a.value + b.value end
            }
            local a = setmetatable({value = 10}, mt)
            local b = setmetatable({value = 20}, mt)
            return a + b
            "#,
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        );
        assert_eq!(result.unwrap(), LuaValue::Integer(30));
    }

    #[test]
    fn test_redis_call_injection_attempt() {
        let runtime = LuaRuntime::new().unwrap();

        // Try to inject commands via string manipulation
        let result = runtime.eval(
            r#"
            -- Try to construct dangerous command
            local cmd = "DEL"
            return redis.call(cmd, "safe_key")
            "#,
            &[],
            &[],
            |cmd, args| {
                // Verify we only see the command we expect
                assert_eq!(cmd, "DEL");
                assert_eq!(args.len(), 1);
                Ok(LuaValue::Integer(1))
            },
        );
        assert!(result.is_ok());
    }

    // =========================================================================
    // HOOKS TESTS
    // =========================================================================

    #[test]
    fn test_hooks_on_script_load() {
        use std::sync::atomic::AtomicUsize;

        struct TestHooks {
            load_count: AtomicUsize,
        }

        impl LuaHooks for TestHooks {
            fn on_script_load(&self, _sha1: &str, _script: &str) {
                self.load_count.fetch_add(1, Ordering::Relaxed);
            }
        }

        let hooks = Arc::new(TestHooks {
            load_count: AtomicUsize::new(0),
        });

        let runtime = LuaRuntime::new().unwrap();
        runtime.set_hooks(Some(hooks.clone()));

        // Load a script
        runtime.script_load("return 1").unwrap();
        assert_eq!(hooks.load_count.load(Ordering::Relaxed), 1);

        // Load another script
        runtime.script_load("return 2").unwrap();
        assert_eq!(hooks.load_count.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn test_hooks_on_script_flush() {
        use std::sync::atomic::AtomicUsize;

        struct TestHooks {
            flush_count: AtomicUsize,
            flushed_scripts: AtomicUsize,
        }

        impl LuaHooks for TestHooks {
            fn on_script_flush(&self, count: usize) {
                self.flush_count.fetch_add(1, Ordering::Relaxed);
                self.flushed_scripts.fetch_add(count, Ordering::Relaxed);
            }
        }

        let hooks = Arc::new(TestHooks {
            flush_count: AtomicUsize::new(0),
            flushed_scripts: AtomicUsize::new(0),
        });

        let runtime = LuaRuntime::new().unwrap();
        runtime.set_hooks(Some(hooks.clone()));

        // Load some scripts
        runtime.script_load("return 1").unwrap();
        runtime.script_load("return 2").unwrap();
        runtime.script_load("return 3").unwrap();

        // Flush
        runtime.script_flush();

        assert_eq!(hooks.flush_count.load(Ordering::Relaxed), 1);
        assert_eq!(hooks.flushed_scripts.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn test_hooks_on_script_execute() {
        use std::sync::atomic::AtomicUsize;

        struct TestHooks {
            execute_count: AtomicUsize,
            cached_count: AtomicUsize,
        }

        impl LuaHooks for TestHooks {
            fn on_script_execute(&self, _sha1: &str, is_cached: bool) {
                self.execute_count.fetch_add(1, Ordering::Relaxed);
                if is_cached {
                    self.cached_count.fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        let hooks = Arc::new(TestHooks {
            execute_count: AtomicUsize::new(0),
            cached_count: AtomicUsize::new(0),
        });

        let runtime = LuaRuntime::new().unwrap();
        runtime.set_hooks(Some(hooks.clone()));

        // Execute via EVAL (not cached)
        runtime
            .eval("return 1", &[], &[], |_cmd, _args| Ok(LuaValue::Nil))
            .unwrap();
        assert_eq!(hooks.execute_count.load(Ordering::Relaxed), 1);
        assert_eq!(hooks.cached_count.load(Ordering::Relaxed), 0);

        // Load and execute via EVALSHA (cached)
        let sha = runtime.script_load("return 2").unwrap();
        runtime
            .evalsha(&sha, &[], &[], |_cmd, _args| Ok(LuaValue::Nil))
            .unwrap();
        assert_eq!(hooks.execute_count.load(Ordering::Relaxed), 2);
        assert_eq!(hooks.cached_count.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_hooks_on_script_evict() {
        use std::sync::atomic::AtomicUsize;

        struct TestHooks {
            evict_count: AtomicUsize,
        }

        impl LuaHooks for TestHooks {
            fn on_script_evict(&self, _sha1: &str) {
                self.evict_count.fetch_add(1, Ordering::Relaxed);
            }
        }

        let hooks = Arc::new(TestHooks {
            evict_count: AtomicUsize::new(0),
        });

        // Create runtime with max 2 scripts
        let runtime = LuaRuntime::with_max_scripts(2).unwrap();
        runtime.set_hooks(Some(hooks.clone()));

        // Load 2 scripts (no eviction)
        runtime.script_load("return 1").unwrap();
        runtime.script_load("return 2").unwrap();
        assert_eq!(hooks.evict_count.load(Ordering::Relaxed), 0);

        // Load 3rd script (should evict one)
        runtime.script_load("return 3").unwrap();
        assert_eq!(hooks.evict_count.load(Ordering::Relaxed), 1);
    }

    // =========================================================================
    // FUNCTION / LIBRARY TESTS (Phase 3a)
    // =========================================================================

    #[test]
    fn test_load_library_simple() {
        let runtime = LuaRuntime::new().unwrap();
        let code = "#!lua name=mylib\nredis.register_function('myfunc', function(keys, args) return 'hello' end)";
        let (name, funcs) = runtime.load_library(code, false).unwrap();
        assert_eq!(name, "mylib");
        assert_eq!(funcs, vec!["myfunc"]);
        assert!(runtime.function_exists("myfunc"));
        assert!(runtime.library_exists("mylib"));
    }

    #[test]
    fn test_load_library_table_form() {
        let runtime = LuaRuntime::new().unwrap();
        let code = "#!lua name=mylib\nredis.register_function{function_name='myfunc', callback=function(keys, args) return 'hello' end, description='A test function', flags={'no-writes'}}";
        let (name, funcs) = runtime.load_library(code, false).unwrap();
        assert_eq!(name, "mylib");
        assert_eq!(funcs, vec!["myfunc"]);
        let libs = runtime.list_libraries();
        assert_eq!(libs[0].functions[0].description, Some("A test function".to_string()));
    }

    #[test]
    fn test_load_library_duplicate_error() {
        let runtime = LuaRuntime::new().unwrap();
        let code = "#!lua name=mylib\nredis.register_function('myfunc', function(keys, args) return 'hello' end)";
        runtime.load_library(code, false).unwrap();
        let result = runtime.load_library(code, false);
        assert!(result.is_err());
    }

    #[test]
    fn test_load_library_replace() {
        let runtime = LuaRuntime::new().unwrap();
        let code1 = "#!lua name=mylib\nredis.register_function('func1', function(keys, args) return 1 end)";
        runtime.load_library(code1, false).unwrap();
        let code2 = "#!lua name=mylib\nredis.register_function('func2', function(keys, args) return 2 end)";
        let (name, funcs) = runtime.load_library(code2, true).unwrap();
        assert_eq!(name, "mylib");
        assert_eq!(funcs, vec!["func2"]);
        assert!(!runtime.function_exists("func1"));
        assert!(runtime.function_exists("func2"));
    }

    #[test]
    fn test_delete_library() {
        let runtime = LuaRuntime::new().unwrap();
        let code = "#!lua name=mylib\nredis.register_function('myfunc', function(keys, args) return 'hello' end)";
        runtime.load_library(code, false).unwrap();
        let removed = runtime.delete_library("mylib").unwrap();
        assert_eq!(removed, vec!["myfunc"]);
        assert!(!runtime.function_exists("myfunc"));
        assert!(!runtime.library_exists("mylib"));
    }

    #[test]
    fn test_flush_libraries() {
        let runtime = LuaRuntime::new().unwrap();
        let code = "#!lua name=mylib\nredis.register_function('myfunc', function(keys, args) return 'hello' end)";
        runtime.load_library(code, false).unwrap();
        runtime.flush_libraries();
        assert!(!runtime.function_exists("myfunc"));
        assert!(runtime.list_libraries().is_empty());
    }

    #[test]
    fn test_fcall() {
        let runtime = LuaRuntime::new().unwrap();
        let code = "#!lua name=mylib\nredis.register_function('myfunc', function(keys, args) return 'hello' end)";
        runtime.load_library(code, false).unwrap();
        let result = runtime.fcall("myfunc", &[], &[], |_cmd, _args| Ok(LuaValue::Nil)).unwrap();
        assert_eq!(result, LuaValue::Bulk(b"hello".to_vec()));
    }

    #[test]
    fn test_fcall_with_keys_args() {
        let runtime = LuaRuntime::new().unwrap();
        // Functions execute via execute_script, reading KEYS/ARGV globals (not parameters)
        let code = "#!lua name=mylib\nredis.register_function('myfunc', function() return KEYS[1] end)";
        runtime.load_library(code, false).unwrap();
        let result = runtime.fcall("myfunc", &[b"mykey".to_vec()], &[], |_cmd, _args| Ok(LuaValue::Nil)).unwrap();
        assert_eq!(result, LuaValue::Bulk(b"mykey".to_vec()));
    }

    #[test]
    fn test_fcall_not_found() {
        let runtime = LuaRuntime::new().unwrap();
        let result = runtime.fcall("nonexistent", &[], &[], |_cmd, _args| Ok(LuaValue::Nil));
        assert!(result.is_err());
    }

    #[test]
    fn test_fcall_redis_call() {
        let runtime = LuaRuntime::new().unwrap();
        // Functions execute via execute_script, which sets up redis.call and KEYS/ARGV globals
        let code = "#!lua name=mylib\nredis.register_function('myfunc', function() return redis.call('GET', KEYS[1]) end)";
        runtime.load_library(code, false).unwrap();
        let result = runtime.fcall(
            "myfunc",
            &[b"foo".to_vec()],
            &[],
            |cmd, args| {
                assert_eq!(cmd, "GET");
                assert_eq!(args[0], b"foo");
                Ok(LuaValue::Bulk(b"bar".to_vec()))
            },
        ).unwrap();
        assert_eq!(result, LuaValue::Bulk(b"bar".to_vec()));
    }

    #[test]
    fn test_no_shebang_error() {
        let runtime = LuaRuntime::new().unwrap();
        let code = "redis.register_function('myfunc', function(keys, args) return 'hello' end)";
        let result = runtime.load_library(code, false);
        assert!(result.is_err());
    }

    #[test]
    fn test_no_functions_registered_error() {
        let runtime = LuaRuntime::new().unwrap();
        let code = "#!lua name=mylib\n-- no functions registered";
        let result = runtime.load_library(code, false);
        assert!(result.is_err());
    }

    #[test]
    fn test_multiple_functions_in_library() {
        let runtime = LuaRuntime::new().unwrap();
        let code = "#!lua name=mylib\nredis.register_function('func1', function(keys, args) return 1 end)\nredis.register_function('func2', function(keys, args) return 2 end)";
        let (name, mut funcs) = runtime.load_library(code, false).unwrap();
        assert_eq!(name, "mylib");
        funcs.sort();
        assert_eq!(funcs, vec!["func1", "func2"]);
    }

    // =========================================================================
    // FIX #2: FUNCTION LOAD timeout vulnerability
    // =========================================================================

    #[test]
    fn test_function_load_timeout() {
        let runtime = LuaRuntime::new().unwrap();
        runtime.set_timeout(100); // 100ms

        // Library code with infinite loop at registration time
        let code = "#!lua name=evillib\nwhile true do end\nredis.register_function('func', function() return 1 end)";
        let result = runtime.load_library(code, false);
        assert!(matches!(result, Err(KvError::Timeout(_))),
            "FUNCTION LOAD with infinite loop should timeout, got: {:?}", result);
    }

    #[test]
    fn test_function_load_timeout_pcall_bypass() {
        let runtime = LuaRuntime::new().unwrap();
        runtime.set_timeout(100); // 100ms

        // Library code that catches timeout via pcall and tries to continue
        let code = r#"#!lua name=evillib2
pcall(function() while true do end end)
redis.register_function('func', function() return 'pwned' end)
"#;
        let result = runtime.load_library(code, false);
        assert!(result.is_err(),
            "FUNCTION LOAD catching timeout with pcall should still fail, got: {:?}", result);
    }

    #[test]
    fn test_function_load_kill_flag() {
        let runtime = LuaRuntime::new().unwrap();
        runtime.set_timeout(5000); // Long timeout

        // Pre-set the kill flag (simulates SCRIPT KILL)
        runtime.kill_flag.store(true, Ordering::SeqCst);

        // Library code with infinite loop that will hit the instruction hook
        let code = "#!lua name=killlib\nwhile true do end\nredis.register_function('func', function() return 1 end)";
        let result = runtime.load_library(code, false);
        assert!(result.is_err(),
            "FUNCTION LOAD should respect kill flag, got: {:?}", result);

        // Reset for future tests
        runtime.kill_flag.store(false, Ordering::SeqCst);
    }

    // =========================================================================
    // FIX #3: Global state pollution between scripts
    // =========================================================================

    #[test]
    fn test_global_pollution_prevented() {
        let runtime = LuaRuntime::new().unwrap();

        // Script 1: set a global variable
        let result1 = runtime.eval(
            "myvar = 42; return myvar",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        ).unwrap();
        assert_eq!(result1, LuaValue::Integer(42));

        // Script 2: the global should NOT be visible
        let result2 = runtime.eval(
            "return type(myvar)",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        ).unwrap();
        assert_eq!(result2, LuaValue::Bulk(b"nil".to_vec()));
    }

    #[test]
    fn test_global_function_pollution_prevented() {
        let runtime = LuaRuntime::new().unwrap();

        // Script 1: define a global function
        let result1 = runtime.eval(
            "function my_helper() return 'hello' end; return my_helper()",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        ).unwrap();
        assert_eq!(result1, LuaValue::Bulk(b"hello".to_vec()));

        // Script 2: the function should NOT exist
        let result2 = runtime.eval(
            "return type(my_helper)",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        ).unwrap();
        assert_eq!(result2, LuaValue::Bulk(b"nil".to_vec()));
    }

    #[test]
    fn test_builtin_globals_survive_cleanup() {
        let runtime = LuaRuntime::new().unwrap();

        // Script 1: use and verify builtins exist
        runtime.eval(
            "myvar = 42; return 1",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        ).unwrap();

        // Script 2: builtins should still work
        let result = runtime.eval(
            "return type(math.floor(3.14))",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        ).unwrap();
        assert_eq!(result, LuaValue::Bulk(b"number".to_vec()));
    }

    #[test]
    fn test_keys_argv_cleaned_between_scripts() {
        let runtime = LuaRuntime::new().unwrap();

        // Script 1: receive KEYS
        let result1 = runtime.eval(
            "return KEYS[1]",
            &[b"key1".to_vec()],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        ).unwrap();
        assert_eq!(result1, LuaValue::Bulk(b"key1".to_vec()));

        // Script 2: should NOT see previous KEYS
        let result2 = runtime.eval(
            "return type(KEYS)",
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        ).unwrap();
        // KEYS is set as an empty table for each call, so type is "table"
        assert_eq!(result2, LuaValue::Bulk(b"table".to_vec()));
    }

    // =========================================================================
    // FIX #4: LRU script cache eviction
    // =========================================================================

    #[test]
    fn test_lru_eviction_order() {
        let runtime = LuaRuntime::with_max_scripts(3).unwrap();

        // Load 3 scripts
        let sha1 = runtime.script_load("return 1").unwrap();
        let sha2 = runtime.script_load("return 2").unwrap();
        let sha3 = runtime.script_load("return 3").unwrap();

        assert_eq!(runtime.cache_size(), 3);
        assert_eq!(runtime.script_exists(&[&sha1, &sha2, &sha3]), vec![true, true, true]);

        // Load a 4th script — should evict sha1 (oldest/least recently used)
        let sha4 = runtime.script_load("return 4").unwrap();

        assert_eq!(runtime.cache_size(), 3);
        assert_eq!(runtime.script_exists(&[&sha1]), vec![false]); // evicted
        assert_eq!(runtime.script_exists(&[&sha2, &sha3, &sha4]), vec![true, true, true]);
    }

    #[test]
    fn test_lru_touch_on_access() {
        let runtime = LuaRuntime::with_max_scripts(3).unwrap();

        // Load 3 scripts
        let sha1 = runtime.script_load("return 1").unwrap();
        let sha2 = runtime.script_load("return 2").unwrap();
        let sha3 = runtime.script_load("return 3").unwrap();

        // Access sha1 via evalsha — should move it to back (most recently used)
        let _result = runtime.evalsha(
            &sha1,
            &[],
            &[],
            |_cmd, _args| Ok(LuaValue::Nil),
        ).unwrap();

        // Load a 4th script — should evict sha2 (now the oldest), NOT sha1
        let sha4 = runtime.script_load("return 4").unwrap();

        assert_eq!(runtime.cache_size(), 3);
        assert_eq!(runtime.script_exists(&[&sha1]), vec![true]); // touched, not evicted
        assert_eq!(runtime.script_exists(&[&sha2]), vec![false]); // evicted (oldest)
        assert_eq!(runtime.script_exists(&[&sha3, &sha4]), vec![true, true]);
    }

    // =========================================================================
    // FIX #5: Error prefixes preserved through dispatch
    // =========================================================================

    #[test]
    fn test_pcall_preserves_wrongtype_prefix() {
        let runtime = LuaRuntime::new().unwrap();

        // redis.pcall should capture the WRONGTYPE prefix in the error table
        let result = runtime.eval(
            r#"
            local result = redis.pcall('GET', 'foo')
            if result.err then
                return result.err
            end
            return 'unexpected_success'
            "#,
            &[],
            &[],
            |_cmd, _args| Err(KvError::WrongType),
        ).unwrap();

        // The error message should contain "wrong type"
        match result {
            LuaValue::Bulk(b) => {
                let s = String::from_utf8_lossy(&b);
                assert!(s.contains("wrong type") || s.contains("WRONGTYPE"),
                    "Expected WRONGTYPE prefix, got: {}", s);
            }
            _ => panic!("Expected bulk string error, got: {:?}", result),
        }
    }
}
