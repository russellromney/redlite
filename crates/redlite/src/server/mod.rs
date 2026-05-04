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

/// Event fired after each command executes, for audit/observability hooks.
pub struct CommandEvent {
    /// The command name (uppercase), e.g. "SET", "GET", "HGETALL"
    pub command: String,
    /// Raw argument bytes (excluding the command itself)
    pub args: Vec<Vec<u8>>,
    /// Execution duration in microseconds
    pub duration_micros: u64,
    /// Whether the response was an error
    pub is_error: bool,
}

/// Hook called after each command executes. Implementations must be fast
/// and non-blocking (e.g. send to a channel). Called on the connection's
/// tokio task, so blocking here blocks the connection.
pub trait CommandHook: Send + Sync {
    fn on_command(&self, event: CommandEvent);
}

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
                    None, // No pre-negotiated protocol
                    None, // No command hook for standalone Server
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
    command_hook: Option<Arc<dyn CommandHook>>,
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
            command_hook: self.command_hook.clone(),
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
            command_hook: None,
            #[cfg(feature = "lua")]
            lua_runtime: Arc::new(LuaRuntime::new()?),
        })
    }

    /// Set a command hook that fires after every command executes.
    /// Used for audit logging, metrics, etc. Builder-style.
    pub fn with_command_hook(mut self, hook: Arc<dyn CommandHook>) -> Self {
        self.command_hook = Some(hook);
        self
    }

    /// Set a command hook on an existing handler (setter-style).
    pub fn set_command_hook(&mut self, hook: Arc<dyn CommandHook>) {
        self.command_hook = Some(hook);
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
    /// * `initial_protocol` - Optional RESP protocol version (2 or 3) that was negotiated
    ///   before handing the connection to redlite. If None, defaults to RESP2.
    ///   This is useful when the caller (e.g., an engine or proxy) has already handled
    ///   the HELLO command and negotiated the protocol version.
    pub async fn handle(
        &self,
        socket: TcpStream,
        db: Db,
        peer_addr: SocketAddr,
        initial_protocol: Option<u8>,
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
            initial_protocol,
            self.command_hook.clone(),
            #[cfg(feature = "lua")]
            Arc::clone(&self.lua_runtime),
        )
        .await
    }

    /// Number of active TCP connections using this handler.
    pub fn active_connections(&self) -> usize {
        self.connection_pool.len()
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
    initial_protocol: Option<u8>,
    command_hook: Option<Arc<dyn CommandHook>>,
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
    // Use the negotiated protocol version (default to RESP2 if not specified)
    let mut resp_version: u8 = initial_protocol.unwrap_or(2);

    // If a protocol was pre-negotiated, update the connection info to match
    if let Some(proto) = initial_protocol {
        if let Ok(mut info) = conn_handle.write() {
            info.resp_version = proto;
        }
    }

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
                            writer.write_all(&response.encode_for_protocol(resp_version)).await?;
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
                        writer.write_all(&resp.encode_for_protocol(resp_version)).await?;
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

                    let cmd_start = std::time::Instant::now();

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

                    // Fire command hook (audit, metrics, etc.)
                    if let Some(ref hook) = command_hook {
                        let command = if args.is_empty() {
                            String::new()
                        } else {
                            String::from_utf8_lossy(&args[0]).to_uppercase()
                        };
                        let is_error = matches!(&response, RespValue::Error(_));
                        hook.on_command(CommandEvent {
                            command,
                            args: args[1..].to_vec(),
                            duration_micros: cmd_start.elapsed().as_micros() as u64,
                            is_error,
                        });
                    }

                    // Sync resp_version from conn_handle (may have changed via HELLO)
                    if let Ok(info) = conn_handle.read() {
                        resp_version = info.resp_version;
                    }
                    writer.write_all(&response.encode_for_protocol(resp_version)).await?;
                    writer.flush().await?;

                    // Update connection info after command
                    if let Ok(mut info) = conn_handle.write() {
                        info.db = db.current_db();
                        info.multi_count = if state.in_transaction() { 1 } else { -1 };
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
        let (resp, _version) = cmd_hello(cmd_args, conn_handle, authenticated, password);
        return resp;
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
                // Check if command is recognized; if not, flag the transaction for EXECABORT
                if !is_known_transaction_command(&cmd) {
                    if let ConnectionState::Transaction { command_errors, .. } = state {
                        *command_errors = true;
                    }
                    return RespValue::error(format!(
                        "ERR unknown command '{}', with args beginning with: ",
                        cmd
                    ));
                }
                // Queue the command for later execution
                return queue_command(state, &cmd, cmd_args);
            }
        }
    }

    // Handle WATCH/UNWATCH commands
    match cmd.as_str() {
        "WATCH" => {
            let db_ref = db;
            return cmd_watch(state, cmd_args, |key| {
                let version = db_ref.get_version(key).unwrap_or(0);
                (version, version > 0)
            });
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
        "UNSUBSCRIBE" => cmd_unsubscribe(state, cmd_args, pubsub_channels),
        "PSUBSCRIBE" => cmd_psubscribe(state, cmd_args, pubsub_channels),
        "PUNSUBSCRIBE" => cmd_punsubscribe(state, cmd_args, pubsub_channels),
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
        // CLIENT needs real connection state (not available in transactions)
        "CLIENT" => cmd_client(cmd_args, conn_handle, pool, pause_state),
        // Blocking commands (async, not allowed in transactions)
        "BLPOP" => cmd_blpop(db, cmd_args).await,
        "BRPOP" => cmd_brpop(db, cmd_args).await,
        "BLMOVE" => cmd_blmove(db, cmd_args).await,
        "BRPOPLPUSH" => cmd_brpoplpush(db, cmd_args).await,
        "BZPOPMIN" => cmd_bzpopmin(db, cmd_args).await,
        "BZPOPMAX" => cmd_bzpopmax(db, cmd_args).await,
        // All other commands go through shared dispatch
        _ => match dispatch_db_command(&cmd, cmd_args, db).await {
            Some(result) => result,
            None => RespValue::error(format!("unknown command '{}'", cmd)),
        },
    }
}

