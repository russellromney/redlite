use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;

use crate::db::Db;
#[cfg(feature = "lua")]
use crate::lua::LuaRuntime;
use crate::resp::{RespReader, RespValue};

mod commands;
mod connection;
mod pubsub;
use commands::*;
use connection::{ConnectionInfo, ConnectionPool, ConnectionType};
use pubsub::{
    cmd_psubscribe, cmd_publish, cmd_pubsub, cmd_punsubscribe, cmd_subscribe, cmd_unsubscribe,
    cmd_unwatch, cmd_watch, receive_pubsub_message, ConnectionState, PubSubMessage,
};

/// Global pause state for CLIENT PAUSE
struct PauseState {
    paused: AtomicBool,
    pause_until_ms: std::sync::Mutex<i64>,
}

impl PauseState {
    fn new() -> Self {
        Self {
            paused: AtomicBool::new(false),
            pause_until_ms: std::sync::Mutex::new(0),
        }
    }

    fn is_paused(&self) -> bool {
        if !self.paused.load(Ordering::SeqCst) {
            return false;
        }
        let until = *self.pause_until_ms.lock().unwrap_or_else(|e| e.into_inner());
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        if now >= until {
            self.paused.store(false, Ordering::SeqCst);
            false
        } else {
            true
        }
    }

    fn pause(&self, ms: i64) {
        let until = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64
            + ms;
        *self.pause_until_ms.lock().unwrap_or_else(|e| e.into_inner()) = until;
        self.paused.store(true, Ordering::SeqCst);
    }
}

pub struct Server {
    db: Db,
    notifier: Arc<RwLock<HashMap<String, broadcast::Sender<()>>>>,
    pubsub_channels: Arc<RwLock<HashMap<String, broadcast::Sender<PubSubMessage>>>>,
    password: Option<Arc<String>>,
    connection_pool: ConnectionPool,
    pause_state: Arc<PauseState>,
    #[cfg(feature = "lua")]
    lua_runtime: Arc<LuaRuntime>,
}

impl Server {
    pub fn new(db: Db, password: Option<String>) -> std::result::Result<Self, crate::error::KvError> {
        #[cfg(feature = "lua")]
        let lua_runtime = {
            let rt = Arc::new(LuaRuntime::new()?);
            // Load persisted Lua libraries from the database
            if let Ok(libs) = db.list_lua_libraries() {
                for (name, _engine, code, _funcs) in libs {
                    if let Err(e) = rt.load_library(&code, false) {
                        tracing::warn!("Failed to load persisted Lua library '{}': {}", name, e);
                    }
                }
            }
            rt
        };

        Ok(Self {
            db,
            notifier: Arc::new(RwLock::new(HashMap::new())),
            pubsub_channels: Arc::new(RwLock::new(HashMap::new())),
            password: password.map(Arc::new),
            connection_pool: ConnectionPool::new(),
            pause_state: Arc::new(PauseState::new()),
            #[cfg(feature = "lua")]
            lua_runtime,
        })
    }

    pub async fn run(&self, addr: &str) -> std::io::Result<()> {
        let listener = TcpListener::bind(addr).await?;
        tracing::info!("Redlite listening on {}", addr);

        loop {
            let (socket, peer_addr) = listener.accept().await?;
            tracing::debug!("Connection from {}", peer_addr);

            // Create a new session for this connection
            let session = self.db.session();

            // Clone notifier and pubsub channels for this connection
            let notifier = Arc::clone(&self.notifier);
            let pubsub_channels = Arc::clone(&self.pubsub_channels);
            let password = self.password.clone();
            let pool = self.connection_pool.clone_handle();
            let pause_state = Arc::clone(&self.pause_state);
            #[cfg(feature = "lua")]
            let lua_runtime = Arc::clone(&self.lua_runtime);

            tokio::spawn(async move {
                if let Err(e) = handle_connection(
                    socket,
                    session,
                    notifier,
                    pubsub_channels,
                    password,
                    pool,
                    pause_state,
                    peer_addr,
                    #[cfg(feature = "lua")]
                    lua_runtime,
                )
                .await
                {
                    tracing::error!("Connection error: {}", e);
                }
            });
        }
    }
}

/// Connection handler for multi-tenant scenarios.
///
/// Unlike `Server` which binds to a port and manages its own listener,
/// `ConnectionHandler` allows external code to handle the listening and
/// routing, then delegate individual connections here.
///
/// This is useful for:
/// - Multi-tenant setups where tenant routing happens first
/// - Proxy servers that need to identify the tenant before handing off
/// - Custom authentication flows
///
/// # Example
///
/// ```ignore
/// let handler = ConnectionHandler::new(None);
///
/// // In your accept loop:
/// let tenant_db = get_tenant_db(tenant_id).await?;
/// let session = tenant_db.session();
/// let handler_clone = handler.clone();
///
/// tokio::spawn(async move {
///     handler_clone.handle(socket, session, peer_addr).await
/// });
/// ```
pub struct ConnectionHandler {
    notifier: Arc<RwLock<HashMap<String, broadcast::Sender<()>>>>,
    pubsub_channels: Arc<RwLock<HashMap<String, broadcast::Sender<PubSubMessage>>>>,
    password: Option<Arc<String>>,
    connection_pool: ConnectionPool,
    pause_state: Arc<PauseState>,
    #[cfg(feature = "lua")]
    lua_runtime: Arc<LuaRuntime>,
}

impl Clone for ConnectionHandler {
    fn clone(&self) -> Self {
        Self {
            notifier: Arc::clone(&self.notifier),
            pubsub_channels: Arc::clone(&self.pubsub_channels),
            password: self.password.clone(),
            connection_pool: self.connection_pool.clone_handle(),
            pause_state: Arc::clone(&self.pause_state),
            #[cfg(feature = "lua")]
            lua_runtime: Arc::clone(&self.lua_runtime),
        }
    }
}

impl ConnectionHandler {
    /// Create a new connection handler with optional password authentication.
    pub fn new(password: Option<String>) -> std::result::Result<Self, crate::error::KvError> {
        Ok(Self {
            notifier: Arc::new(RwLock::new(HashMap::new())),
            pubsub_channels: Arc::new(RwLock::new(HashMap::new())),
            password: password.map(Arc::new),
            connection_pool: ConnectionPool::new(),
            pause_state: Arc::new(PauseState::new()),
            #[cfg(feature = "lua")]
            lua_runtime: Arc::new(LuaRuntime::new()?),
        })
    }

    /// Handle a single connection with the given database session.
    ///
    /// This is the main entry point for processing Redis commands on a connection.
    /// The caller is responsible for:
    /// 1. Accepting the TCP connection
    /// 2. Any pre-connection authentication/routing (e.g., tenant identification)
    /// 3. Obtaining the correct Db instance for this connection
    ///
    /// # Arguments
    ///
    /// * `socket` - The TCP stream for this connection
    /// * `db` - The database session to use (typically from `Db::session()`)
    /// * `peer_addr` - The peer address for logging and connection tracking
    pub async fn handle(
        &self,
        socket: TcpStream,
        db: Db,
        peer_addr: SocketAddr,
    ) -> std::io::Result<()> {
        handle_connection(
            socket,
            db,
            Arc::clone(&self.notifier),
            Arc::clone(&self.pubsub_channels),
            self.password.clone(),
            self.connection_pool.clone_handle(),
            Arc::clone(&self.pause_state),
            peer_addr,
            #[cfg(feature = "lua")]
            Arc::clone(&self.lua_runtime),
        )
        .await
    }

    /// Load persisted Lua libraries from a database into the runtime.
    ///
    /// Call this after creating the handler if you want persisted FUNCTION
    /// libraries to be available immediately. For `Server`, this happens
    /// automatically in `Server::new()`.
    #[cfg(feature = "lua")]
    pub fn load_libraries_from_db(&self, db: &Db) {
        if let Ok(libs) = db.list_lua_libraries() {
            for (name, _engine, code, _funcs) in libs {
                if let Err(e) = self.lua_runtime.load_library(&code, false) {
                    tracing::warn!("Failed to load persisted Lua library '{}': {}", name, e);
                }
            }
        }
    }

    /// Get the connection pool for connection tracking.
    pub fn connection_pool(&self) -> &ConnectionPool {
        &self.connection_pool
    }
}

async fn handle_connection(
    socket: TcpStream,
    mut db: Db,
    notifier: Arc<RwLock<HashMap<String, broadcast::Sender<()>>>>,
    pubsub_channels: Arc<RwLock<HashMap<String, broadcast::Sender<PubSubMessage>>>>,
    password: Option<Arc<String>>,
    pool: ConnectionPool,
    pause_state: Arc<PauseState>,
    peer_addr: SocketAddr,
    #[cfg(feature = "lua")] lua_runtime: Arc<LuaRuntime>,
) -> std::io::Result<()> {
    // Attach notifier to database for server mode
    db.with_notifier(notifier);

    // Register this connection
    let conn_id = pool.next_id();
    let conn_info = ConnectionInfo::new(conn_id, peer_addr);
    let conn_handle = pool.register(conn_info);

    // Use a guard to ensure cleanup on exit
    struct ConnectionGuard<'a> {
        pool: &'a ConnectionPool,
        id: u64,
    }
    impl Drop for ConnectionGuard<'_> {
        fn drop(&mut self) {
            self.pool.unregister(self.id);
            tracing::debug!("Connection {} unregistered", self.id);
        }
    }
    let _guard = ConnectionGuard {
        pool: &pool,
        id: conn_id,
    };

    let (reader, mut writer) = socket.into_split();
    let mut reader = RespReader::new(reader);
    let mut state = ConnectionState::new_normal();
    // If no password is configured, start authenticated
    let mut authenticated = password.is_none();

    loop {
        // Check for CLIENT PAUSE
        while pause_state.is_paused() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        if state.is_subscribed() {
            // Update connection type to PubSub
            if let Ok(mut info) = conn_handle.write() {
                info.connection_type = ConnectionType::PubSub;
            }

            // Subscription mode: handle commands and messages with tokio::select!
            tokio::select! {
                cmd_result = reader.read_command() => {
                    match cmd_result? {
                        Some(args) => {
                            // Update connection tracking
                            if let Ok(mut info) = conn_handle.write() {
                                info.touch();
                                info.increment_command_count();
                            }

                            let response = execute_subscription_command(
                                &mut state,
                                &args,
                                &pubsub_channels,
                            ).await;
                            writer.write_all(&response.encode()).await?;
                            writer.flush().await?;

                            // Update sub counts
                            if let Ok(mut info) = conn_handle.write() {
                                info.sub_count = state.subscription_count();
                                info.psub_count = state.pattern_subscription_count();
                            }

                            // Check for QUIT
                            if !args.is_empty() {
                                let cmd = String::from_utf8_lossy(&args[0]).to_uppercase();
                                if cmd == "QUIT" {
                                    break;
                                }
                            }
                        }
                        None => break,
                    }
                }
                msg = receive_pubsub_message(&mut state) => {
                    if let Some(resp) = msg {
                        writer.write_all(&resp.encode()).await?;
                        writer.flush().await?;
                    }
                }
            }
        } else {
            // Normal mode: standard command processing
            match reader.read_command().await? {
                Some(args) => {
                    // Update connection tracking
                    if let Ok(mut info) = conn_handle.write() {
                        info.touch();
                        info.increment_command_count();
                    }

                    let response = execute_normal_command(
                        &mut state,
                        &mut db,
                        &args,
                        &pubsub_channels,
                        &mut authenticated,
                        &password,
                        &conn_handle,
                        &pool,
                        &pause_state,
                        #[cfg(feature = "lua")]
                        &lua_runtime,
                    )
                    .await;
                    writer.write_all(&response.encode()).await?;
                    writer.flush().await?;

                    // Update connection info after command
                    if let Ok(mut info) = conn_handle.write() {
                        info.db = db.current_db();
                        info.multi_count = if state.in_transaction() { 1 } else { -1 };
                    }

                    // Check for QUIT
                    if !args.is_empty() {
                        let cmd = String::from_utf8_lossy(&args[0]).to_uppercase();
                        if cmd == "QUIT" {
                            break;
                        }
                    }
                }
                None => break, // EOF
            }
        }
    }

    Ok(())
}

/// Execute a command in normal mode (non-subscription)
async fn execute_normal_command(
    state: &mut ConnectionState,
    db: &mut Db,
    args: &[Vec<u8>],
    pubsub_channels: &Arc<RwLock<HashMap<String, broadcast::Sender<PubSubMessage>>>>,
    authenticated: &mut bool,
    password: &Option<Arc<String>>,
    conn_handle: &Arc<RwLock<ConnectionInfo>>,
    pool: &ConnectionPool,
    pause_state: &Arc<PauseState>,
    #[cfg(feature = "lua")] lua_runtime: &Arc<LuaRuntime>,
) -> RespValue {
    if args.is_empty() {
        return RespValue::error("empty command");
    }

    let cmd = String::from_utf8_lossy(&args[0]).to_uppercase();
    let cmd_args = &args[1..];

    // Handle AUTH and HELLO commands (always allowed, even pre-auth)
    if cmd == "AUTH" {
        return cmd_auth(cmd_args, authenticated, password);
    }
    if cmd == "HELLO" {
        return cmd_hello(cmd_args);
    }

    // Check authentication for all other commands (except QUIT)
    if !*authenticated && cmd != "QUIT" {
        return RespValue::error("NOAUTH Authentication required.");
    }

    // Handle transaction commands
    if let ConnectionState::Transaction { .. } = state {
        match cmd.as_str() {
            "MULTI" => return RespValue::error("ERR MULTI calls can not be nested"),
            "DISCARD" => return execute_transaction_command(state, None, &cmd, cmd_args).await,
            "EXEC" => return execute_transaction_command(state, Some(db), &cmd, cmd_args).await,
            "WATCH" => return RespValue::error("ERR WATCH inside MULTI is not allowed"),
            "UNWATCH" => return RespValue::ok(), // UNWATCH inside MULTI is a silent no-op (Redis behavior)
            "BLPOP" | "BRPOP" | "BRPOPLPUSH" | "BZPOPMIN" | "BZPOPMAX" | "BLMOVE" => {
                return RespValue::error("ERR blocking commands not allowed in transaction")
            }
            "SUBSCRIBE" | "PSUBSCRIBE" | "UNSUBSCRIBE" | "PUNSUBSCRIBE" => {
                return RespValue::error("ERR pub/sub commands not allowed in transaction")
            }
            _ => {
                // Queue the command for later execution
                return queue_command(state, &cmd, cmd_args);
            }
        }
    }

    // Handle WATCH/UNWATCH commands
    match cmd.as_str() {
        "WATCH" => {
            let db_ref = db;
            return cmd_watch(state, cmd_args, |key| db_ref.get_version(key).unwrap_or(0));
        }
        "UNWATCH" => return cmd_unwatch(state),
        _ => {}
    }

    // Handle pub/sub commands
    match cmd.as_str() {
        "SUBSCRIBE" => cmd_subscribe(state, cmd_args, pubsub_channels),
        "PSUBSCRIBE" => cmd_psubscribe(state, cmd_args, pubsub_channels),
        "PUBLISH" => cmd_publish(cmd_args, pubsub_channels),
        "PUBSUB" => cmd_pubsub(cmd_args, pubsub_channels, pool),
        "MULTI" => cmd_multi(state),
        #[cfg(feature = "lua")]
        "EVAL" => cmd_eval(db, cmd_args, lua_runtime, false),
        #[cfg(feature = "lua")]
        "EVAL_RO" => cmd_eval(db, cmd_args, lua_runtime, true),
        #[cfg(feature = "lua")]
        "EVALSHA" => cmd_evalsha(db, cmd_args, lua_runtime, false),
        #[cfg(feature = "lua")]
        "EVALSHA_RO" => cmd_evalsha(db, cmd_args, lua_runtime, true),
        #[cfg(feature = "lua")]
        "SCRIPT" => cmd_script(cmd_args, lua_runtime),
        #[cfg(feature = "lua")]
        "FCALL" => cmd_fcall(db, cmd_args, lua_runtime, false),
        #[cfg(feature = "lua")]
        "FCALL_RO" => cmd_fcall(db, cmd_args, lua_runtime, true),
        #[cfg(feature = "lua")]
        "FUNCTION" => cmd_function(db, cmd_args, lua_runtime),
        _ => execute_command(db, args, conn_handle, pool, pause_state).await,
    }
}

/// Execute a command in subscription mode (restricted command set)
async fn execute_subscription_command(
    state: &mut ConnectionState,
    args: &[Vec<u8>],
    pubsub_channels: &Arc<RwLock<HashMap<String, broadcast::Sender<PubSubMessage>>>>,
) -> RespValue {
    if args.is_empty() {
        return RespValue::error("empty command");
    }

    let cmd = String::from_utf8_lossy(&args[0]).to_uppercase();
    let cmd_args = &args[1..];

    match cmd.as_str() {
        "SUBSCRIBE" => cmd_subscribe(state, cmd_args, pubsub_channels),
        "UNSUBSCRIBE" => cmd_unsubscribe(state, cmd_args),
        "PSUBSCRIBE" => cmd_psubscribe(state, cmd_args, pubsub_channels),
        "PUNSUBSCRIBE" => cmd_punsubscribe(state, cmd_args),
        "PING" => {
            // PING in subscription mode returns array format
            if cmd_args.is_empty() {
                RespValue::Array(Some(vec![
                    RespValue::from_string("pong".to_string()),
                    RespValue::BulkString(Some(Vec::new())), // Empty string, not null (Redis behavior)
                ]))
            } else {
                RespValue::Array(Some(vec![
                    RespValue::from_string("pong".to_string()),
                    RespValue::from_bytes(cmd_args[0].clone()),
                ]))
            }
        }
        "QUIT" => RespValue::ok(),
        _ => RespValue::error(format!(
            "only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT are allowed in this context"
        )),
    }
}

async fn execute_command(
    db: &mut Db,
    args: &[Vec<u8>],
    conn_handle: &Arc<RwLock<ConnectionInfo>>,
    pool: &ConnectionPool,
    pause_state: &Arc<PauseState>,
) -> RespValue {
    if args.is_empty() {
        return RespValue::error("empty command");
    }

    let cmd = String::from_utf8_lossy(&args[0]).to_uppercase();
    let cmd_args = &args[1..];

    match cmd.as_str() {
        // Server commands
        "PING" => cmd_ping(cmd_args),
        "ECHO" => cmd_echo(cmd_args),
        "COMMAND" => cmd_command(cmd_args),
        "QUIT" => RespValue::ok(),
        "SELECT" => cmd_select(db, cmd_args),
        "CLIENT" => cmd_client(cmd_args, conn_handle, pool, pause_state),
        "DBSIZE" => cmd_dbsize(db),
        "FLUSHDB" => cmd_flushdb(db),
        "FLUSHALL" => cmd_flushall(db),
        "INFO" => cmd_info(db, cmd_args),
        "CONFIG" => cmd_config(db, cmd_args),
        "MEMORY" => cmd_memory(db, cmd_args),
        "TIME" => cmd_time(),
        "RANDOMKEY" => cmd_randomkey(db),
        "OBJECT" => cmd_object(db, cmd_args),
        // String commands
        "GET" => cmd_get(db, cmd_args),
        "SET" => cmd_set(db, cmd_args),
        "DEL" => cmd_del(db, cmd_args),
        "UNLINK" => cmd_unlink(db, cmd_args),
        "TOUCH" => cmd_touch(db, cmd_args),
        "TYPE" => cmd_type(db, cmd_args),
        "TTL" => cmd_ttl(db, cmd_args),
        "PTTL" => cmd_pttl(db, cmd_args),
        "EXISTS" => cmd_exists(db, cmd_args),
        "EXPIRE" => cmd_expire(db, cmd_args),
        "PEXPIRE" => cmd_pexpire(db, cmd_args),
        "EXPIREAT" => cmd_expireat(db, cmd_args),
        "PEXPIREAT" => cmd_pexpireat(db, cmd_args),
        "PERSIST" => cmd_persist(db, cmd_args),
        "EXPIRETIME" => cmd_expiretime(db, cmd_args),
        "PEXPIRETIME" => cmd_pexpiretime(db, cmd_args),
        "COPY" => cmd_copy(db, cmd_args),
        "RENAME" => cmd_rename(db, cmd_args),
        "RENAMENX" => cmd_renamenx(db, cmd_args),
        "KEYS" => cmd_keys(db, cmd_args),
        "SCAN" => cmd_scan(db, cmd_args),
        "HSCAN" => cmd_hscan(db, cmd_args),
        "SSCAN" => cmd_sscan(db, cmd_args),
        "ZSCAN" => cmd_zscan(db, cmd_args),
        // String operations
        "INCR" => cmd_incr(db, cmd_args),
        "DECR" => cmd_decr(db, cmd_args),
        "INCRBY" => cmd_incrby(db, cmd_args),
        "DECRBY" => cmd_decrby(db, cmd_args),
        "INCRBYFLOAT" => cmd_incrbyfloat(db, cmd_args),
        "MGET" => cmd_mget(db, cmd_args),
        "MSET" => cmd_mset(db, cmd_args),
        "APPEND" => cmd_append(db, cmd_args),
        "STRLEN" => cmd_strlen(db, cmd_args),
        "GETRANGE" => cmd_getrange(db, cmd_args),
        "SETRANGE" => cmd_setrange(db, cmd_args),
        "GETEX" => cmd_getex(db, cmd_args),
        "GETDEL" => cmd_getdel(db, cmd_args),
        "SETEX" => cmd_setex(db, cmd_args),
        "PSETEX" => cmd_psetex(db, cmd_args),
        "SETNX" => cmd_setnx(db, cmd_args),
        "GETSET" => cmd_getset(db, cmd_args),
        "MSETNX" => cmd_msetnx(db, cmd_args),
        "SUBSTR" => cmd_substr(db, cmd_args),
        // Bitmap operations
        "SETBIT" => cmd_setbit(db, cmd_args),
        "GETBIT" => cmd_getbit(db, cmd_args),
        "BITCOUNT" => cmd_bitcount(db, cmd_args),
        "BITOP" => cmd_bitop(db, cmd_args),
        "BITPOS" => cmd_bitpos(db, cmd_args),
        "BITFIELD" => cmd_bitfield(db, cmd_args),
        "BITFIELD_RO" => cmd_bitfield_ro(db, cmd_args),
        // Hash operations
        "HSET" => cmd_hset(db, cmd_args),
        "HGET" => cmd_hget(db, cmd_args),
        "HMGET" => cmd_hmget(db, cmd_args),
        "HGETALL" => cmd_hgetall(db, cmd_args),
        "HDEL" => cmd_hdel(db, cmd_args),
        "HEXISTS" => cmd_hexists(db, cmd_args),
        "HKEYS" => cmd_hkeys(db, cmd_args),
        "HVALS" => cmd_hvals(db, cmd_args),
        "HLEN" => cmd_hlen(db, cmd_args),
        "HINCRBY" => cmd_hincrby(db, cmd_args),
        "HINCRBYFLOAT" => cmd_hincrbyfloat(db, cmd_args),
        "HSETNX" => cmd_hsetnx(db, cmd_args),
        "HMSET" => cmd_hmset(db, cmd_args),
        "HRANDFIELD" => cmd_hrandfield(db, cmd_args),
        "HSTRLEN" => cmd_hstrlen(db, cmd_args),
        // Hash field TTL operations (Redis 7.4+)
        "HEXPIRE" => cmd_hexpire(db, cmd_args),
        "HPEXPIRE" => cmd_hpexpire(db, cmd_args),
        "HEXPIREAT" => cmd_hexpireat(db, cmd_args),
        "HPEXPIREAT" => cmd_hpexpireat(db, cmd_args),
        "HTTL" => cmd_httl(db, cmd_args),
        "HPTTL" => cmd_hpttl(db, cmd_args),
        "HEXPIRETIME" => cmd_hexpiretime(db, cmd_args),
        "HPEXPIRETIME" => cmd_hpexpiretime(db, cmd_args),
        "HPERSIST" => cmd_hpersist(db, cmd_args),
        "HGETDEL" => cmd_hgetdel(db, cmd_args),
        "HGETEX" => cmd_hgetex(db, cmd_args),
        "HSETEX" => cmd_hsetex(db, cmd_args),
        // List operations
        "LPUSH" => cmd_lpush(db, cmd_args),
        "RPUSH" => cmd_rpush(db, cmd_args),
        "LPOP" => cmd_lpop(db, cmd_args),
        "RPOP" => cmd_rpop(db, cmd_args),
        "BLPOP" => cmd_blpop(db, cmd_args).await,
        "BRPOP" => cmd_brpop(db, cmd_args).await,
        "LLEN" => cmd_llen(db, cmd_args),
        "LRANGE" => cmd_lrange(db, cmd_args),
        "LINDEX" => cmd_lindex(db, cmd_args),
        "LSET" => cmd_lset(db, cmd_args),
        "LTRIM" => cmd_ltrim(db, cmd_args),
        "LREM" => cmd_lrem(db, cmd_args),
        "LINSERT" => cmd_linsert(db, cmd_args),
        "LPUSHX" => cmd_lpushx(db, cmd_args),
        "RPUSHX" => cmd_rpushx(db, cmd_args),
        "LPOS" => cmd_lpos(db, cmd_args),
        "LMOVE" => cmd_lmove(db, cmd_args),
        "BLMOVE" => cmd_blmove(db, cmd_args).await,
        "RPOPLPUSH" => cmd_rpoplpush(db, cmd_args),
        "BRPOPLPUSH" => cmd_brpoplpush(db, cmd_args).await,
        "LMPOP" => cmd_lmpop(db, cmd_args),
        // Set operations
        "SADD" => cmd_sadd(db, cmd_args),
        "SREM" => cmd_srem(db, cmd_args),
        "SMEMBERS" => cmd_smembers(db, cmd_args),
        "SISMEMBER" => cmd_sismember(db, cmd_args),
        "SCARD" => cmd_scard(db, cmd_args),
        "SPOP" => cmd_spop(db, cmd_args),
        "SRANDMEMBER" => cmd_srandmember(db, cmd_args),
        "SDIFF" => cmd_sdiff(db, cmd_args),
        "SINTER" => cmd_sinter(db, cmd_args),
        "SUNION" => cmd_sunion(db, cmd_args),
        "SMOVE" => cmd_smove(db, cmd_args),
        "SDIFFSTORE" => cmd_sdiffstore(db, cmd_args),
        "SINTERSTORE" => cmd_sinterstore(db, cmd_args),
        "SUNIONSTORE" => cmd_sunionstore(db, cmd_args),
        "SMISMEMBER" => cmd_smismember(db, cmd_args),
        "SINTERCARD" => cmd_sintercard(db, cmd_args),
        // Sorted set operations
        "ZADD" => cmd_zadd(db, cmd_args),
        "ZREM" => cmd_zrem(db, cmd_args),
        "ZSCORE" => cmd_zscore(db, cmd_args),
        "ZRANK" => cmd_zrank(db, cmd_args),
        "ZREVRANK" => cmd_zrevrank(db, cmd_args),
        "ZCARD" => cmd_zcard(db, cmd_args),
        "ZRANGE" => cmd_zrange(db, cmd_args),
        "ZREVRANGE" => cmd_zrevrange(db, cmd_args),
        "ZRANGEBYSCORE" => cmd_zrangebyscore(db, cmd_args),
        "ZCOUNT" => cmd_zcount(db, cmd_args),
        "ZINCRBY" => cmd_zincrby(db, cmd_args),
        "ZREMRANGEBYRANK" => cmd_zremrangebyrank(db, cmd_args),
        "ZREMRANGEBYSCORE" => cmd_zremrangebyscore(db, cmd_args),
        "ZINTERSTORE" => cmd_zinterstore(db, cmd_args),
        "ZUNIONSTORE" => cmd_zunionstore(db, cmd_args),
        "ZUNION" => cmd_zunion(db, cmd_args),
        "ZINTER" => cmd_zinter(db, cmd_args),
        "ZDIFF" => cmd_zdiff(db, cmd_args),
        "ZDIFFSTORE" => cmd_zdiffstore(db, cmd_args),
        "ZRANGESTORE" => cmd_zrangestore(db, cmd_args),
        "ZREVRANGEBYLEX" => cmd_zrevrangebylex(db, cmd_args),
        "ZRANDMEMBER" => cmd_zrandmember(db, cmd_args),
        "ZPOPMIN" => cmd_zpopmin(db, cmd_args),
        "ZPOPMAX" => cmd_zpopmax(db, cmd_args),
        "ZREVRANGEBYSCORE" => cmd_zrevrangebyscore(db, cmd_args),
        "ZRANGEBYLEX" => cmd_zrangebylex(db, cmd_args),
        "ZLEXCOUNT" => cmd_zlexcount(db, cmd_args),
        "ZREMRANGEBYLEX" => cmd_zremrangebylex(db, cmd_args),
        "BZPOPMIN" => cmd_bzpopmin(db, cmd_args).await,
        "BZPOPMAX" => cmd_bzpopmax(db, cmd_args).await,
        "ZMSCORE" => cmd_zmscore(db, cmd_args),
        "ZMPOP" => cmd_zmpop(db, cmd_args),
        // Custom commands
        "VACUUM" => cmd_vacuum(db),
        "KEYINFO" => cmd_keyinfo(db, cmd_args),
        "AUTOVACUUM" => cmd_autovacuum(db, cmd_args),
        "HISTORY" => cmd_history(db, cmd_args),
        "FTS" => cmd_fts(db, cmd_args),

        // JSON commands (Session 51 - RedisJSON-compatible)
        "JSON.SET" => cmd_json_set(db, cmd_args),
        "JSON.GET" => cmd_json_get(db, cmd_args),
        "JSON.DEL" | "JSON.FORGET" => cmd_json_del(db, cmd_args),
        "JSON.TYPE" => cmd_json_type(db, cmd_args),
        "JSON.MGET" => cmd_json_mget(db, cmd_args),
        "JSON.MSET" => cmd_json_mset(db, cmd_args),
        "JSON.MERGE" => cmd_json_merge(db, cmd_args),
        "JSON.CLEAR" => cmd_json_clear(db, cmd_args),
        "JSON.TOGGLE" => cmd_json_toggle(db, cmd_args),
        "JSON.NUMINCRBY" => cmd_json_numincrby(db, cmd_args),
        "JSON.NUMMULTBY" => cmd_json_nummultby(db, cmd_args),
        "JSON.RESP" => cmd_json_resp(db, cmd_args),
        "JSON.STRAPPEND" => cmd_json_strappend(db, cmd_args),
        "JSON.STRLEN" => cmd_json_strlen(db, cmd_args),
        "JSON.ARRAPPEND" => cmd_json_arrappend(db, cmd_args),
        "JSON.ARRINDEX" => cmd_json_arrindex(db, cmd_args),
        "JSON.ARRINSERT" => cmd_json_arrinsert(db, cmd_args),
        "JSON.ARRLEN" => cmd_json_arrlen(db, cmd_args),
        "JSON.ARRPOP" => cmd_json_arrpop(db, cmd_args),
        "JSON.ARRTRIM" => cmd_json_arrtrim(db, cmd_args),
        "JSON.OBJKEYS" => cmd_json_objkeys(db, cmd_args),
        "JSON.OBJLEN" => cmd_json_objlen(db, cmd_args),
        // RediSearch-compatible commands (Session 23)
        "FT.CREATE" => cmd_ft_create(db, cmd_args),
        "FT.DROPINDEX" => cmd_ft_dropindex(db, cmd_args),
        "FT._LIST" => cmd_ft_list(db),
        "FT.INFO" => cmd_ft_info(db, cmd_args),
        "FT.ALTER" => cmd_ft_alter(db, cmd_args),
        "FT.SEARCH" => cmd_ft_search(db, cmd_args),
        "FT.AGGREGATE" => cmd_ft_aggregate(db, cmd_args),
        "FT.ALIASADD" => cmd_ft_aliasadd(db, cmd_args),
        "FT.ALIASDEL" => cmd_ft_aliasdel(db, cmd_args),
        "FT.ALIASUPDATE" => cmd_ft_aliasupdate(db, cmd_args),
        "FT.SYNUPDATE" => cmd_ft_synupdate(db, cmd_args),
        "FT.SYNDUMP" => cmd_ft_syndump(db, cmd_args),
        "FT.SUGADD" => cmd_ft_sugadd(db, cmd_args),
        "FT.SUGGET" => cmd_ft_sugget(db, cmd_args),
        "FT.SUGDEL" => cmd_ft_sugdel(db, cmd_args),
        "FT.SUGLEN" => cmd_ft_suglen(db, cmd_args),
        "FT.EXPLAIN" => cmd_ft_explain(db, cmd_args),
        "FT.PROFILE" => cmd_ft_profile(db, cmd_args),
        // Redis 8 Vector commands (V* commands)
        "VADD" => cmd_vadd(db, cmd_args),
        "VSIM" => cmd_vsim(db, cmd_args),
        "VREM" => cmd_vrem(db, cmd_args),
        "VCARD" => cmd_vcard(db, cmd_args),
        "VDIM" => cmd_vdim(db, cmd_args),
        "VINFO" => cmd_vinfo(db, cmd_args),
        "VEMB" => cmd_vemb(db, cmd_args),
        "VGETATTR" => cmd_vgetattr(db, cmd_args),
        "VSETATTR" => cmd_vsetattr(db, cmd_args),
        "VRANDMEMBER" => cmd_vrandmember(db, cmd_args),
        "VGET" => cmd_vget(db, cmd_args),
        "VIDS" => cmd_vids(db, cmd_args),
        "VEXISTS" => cmd_vexists(db, cmd_args),
        // Bloom filter commands (BF.* commands)
        "BF.RESERVE" => cmd_bf_reserve(db, cmd_args),
        "BF.ADD" => cmd_bf_add(db, cmd_args),
        "BF.EXISTS" => cmd_bf_exists(db, cmd_args),
        "BF.MADD" => cmd_bf_madd(db, cmd_args),
        "BF.MEXISTS" => cmd_bf_mexists(db, cmd_args),
        "BF.INFO" => cmd_bf_info(db, cmd_args),
        "BF.CARD" => cmd_bf_card(db, cmd_args),
        // HyperLogLog commands
        "PFADD" => cmd_pfadd(db, cmd_args),
        "PFCOUNT" => cmd_pfcount(db, cmd_args),
        "PFMERGE" => cmd_pfmerge(db, cmd_args),
        // TimeSeries commands (TS.* commands)
        "TS.CREATE" => cmd_ts_create(db, cmd_args),
        "TS.ALTER" => cmd_ts_alter(db, cmd_args),
        "TS.ADD" => cmd_ts_add(db, cmd_args),
        "TS.MADD" => cmd_ts_madd(db, cmd_args),
        "TS.INCRBY" => cmd_ts_incrby(db, cmd_args),
        "TS.DECRBY" => cmd_ts_decrby(db, cmd_args),
        "TS.DEL" => cmd_ts_del(db, cmd_args),
        "TS.GET" => cmd_ts_get(db, cmd_args),
        "TS.MGET" => cmd_ts_mget(db, cmd_args),
        "TS.RANGE" => cmd_ts_range(db, cmd_args),
        "TS.REVRANGE" => cmd_ts_revrange(db, cmd_args),
        "TS.MRANGE" => cmd_ts_mrange(db, cmd_args),
        "TS.MREVRANGE" => cmd_ts_mrevrange(db, cmd_args),
        "TS.QUERYINDEX" => cmd_ts_queryindex(db, cmd_args),
        "TS.INFO" => cmd_ts_info(db, cmd_args),
        "TS.CREATERULE" => cmd_ts_createrule(db, cmd_args),
        "TS.DELETERULE" => cmd_ts_deleterule(db, cmd_args),
        // Geo commands (GEO* commands)
        "GEOADD" => cmd_geoadd(db, cmd_args),
        "GEOPOS" => cmd_geopos(db, cmd_args),
        "GEODIST" => cmd_geodist(db, cmd_args),
        "GEOHASH" => cmd_geohash(db, cmd_args),
        "GEOSEARCH" => cmd_geosearch(db, cmd_args),
        "GEOSEARCHSTORE" => cmd_geosearchstore(db, cmd_args),
        "GEORADIUS" => cmd_georadius(db, cmd_args),
        "GEORADIUS_RO" => cmd_georadius_ro(db, cmd_args),
        "GEORADIUSBYMEMBER" => cmd_georadiusbymember(db, cmd_args),
        "GEORADIUSBYMEMBER_RO" => cmd_georadiusbymember_ro(db, cmd_args),
        // Stream commands
        "XADD" => cmd_xadd(db, cmd_args),
        "XLEN" => cmd_xlen(db, cmd_args),
        "XRANGE" => cmd_xrange(db, cmd_args),
        "XREVRANGE" => cmd_xrevrange(db, cmd_args),
        "XREAD" => cmd_xread(db, cmd_args).await,
        "XTRIM" => cmd_xtrim(db, cmd_args),
        "XDEL" => cmd_xdel(db, cmd_args),
        "XINFO" => cmd_xinfo(db, cmd_args),
        // Stream consumer group commands (Session 14)
        "XGROUP" => cmd_xgroup(db, cmd_args),
        "XREADGROUP" => cmd_xreadgroup(db, cmd_args).await,
        "XACK" => cmd_xack(db, cmd_args),
        "XPENDING" => cmd_xpending(db, cmd_args),
        "XCLAIM" => cmd_xclaim(db, cmd_args),
        "XAUTOCLAIM" => cmd_xautoclaim(db, cmd_args),
        "XSETID" => cmd_xsetid(db, cmd_args),
        _ => RespValue::error(format!("unknown command '{}'", cmd)),
    }
}

