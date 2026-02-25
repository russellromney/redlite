//! Server commands

use crate::db::Db;
use crate::resp::RespValue;
use crate::server::connection::{ConnectionInfo, ConnectionPool, ConnectionType};
use crate::server::PauseState;
#[cfg(feature = "lua")]
use crate::error::KvError;
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock};
#[cfg(feature = "lua")]
use crate::lua::{LuaRuntime, LuaValue};

// Simple glob match for CONFIG GET patterns
fn config_glob_match(pattern: &str, text: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    let pat = pattern.as_bytes();
    let txt = text.as_bytes();
    let mut pi = 0;
    let mut ti = 0;
    let mut star_pi = usize::MAX;
    let mut star_ti = 0;

    while ti < txt.len() {
        if pi < pat.len() && (pat[pi] == b'?' || pat[pi] == txt[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < pat.len() && pat[pi] == b'*' {
            star_pi = pi;
            star_ti = ti;
            pi += 1;
        } else if star_pi != usize::MAX {
            pi = star_pi + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < pat.len() && pat[pi] == b'*' {
        pi += 1;
    }
    pi == pat.len()
}

// --- Server commands ---

pub(crate) fn cmd_auth(
    args: &[Vec<u8>],
    authenticated: &mut bool,
    password: &Option<Arc<String>>,
) -> RespValue {
    // Redis AUTH command supports:
    // AUTH <password>
    // AUTH <username> <password> (Redis 6+, we only support default user)
    if args.is_empty() || args.len() > 2 {
        return RespValue::error("ERR wrong number of arguments for 'auth' command");
    }

    // Get the password from args (last argument if 2 args, first if 1 arg)
    let provided_password = if args.len() == 2 {
        // AUTH <username> <password> - only accept "default" user
        let username = String::from_utf8_lossy(&args[0]);
        if !username.eq_ignore_ascii_case("default") {
            return RespValue::error("WRONGPASS invalid username-password pair or user is disabled.");
        }
        &args[1]
    } else {
        &args[0]
    };

    match password {
        Some(expected) => {
            let provided = String::from_utf8_lossy(provided_password);
            if provided == **expected {
                *authenticated = true;
                RespValue::ok()
            } else {
                *authenticated = false;
                RespValue::error("WRONGPASS invalid username-password pair or user is disabled.")
            }
        }
        None => {
            // No password configured, but client sent AUTH anyway
            // Redis returns OK in this case for compatibility
            *authenticated = true;
            RespValue::ok()
        }
    }
}

// Lua scripting commands
#[cfg(feature = "lua")]
pub(crate) fn cmd_eval(db: &mut Db, args: &[Vec<u8>], lua_runtime: &Arc<LuaRuntime>, read_only: bool) -> RespValue {
    // EVAL script numkeys key [key ...] arg [arg ...]
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'eval' command");
    }

    let script = match std::str::from_utf8(&args[0]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid script encoding"),
    };

    let numkeys: usize = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    if args.len() < 2 + numkeys {
        return RespValue::error("wrong number of arguments for 'eval' command");
    }

    let keys: Vec<Vec<u8>> = args[2..2 + numkeys].to_vec();
    let argv: Vec<Vec<u8>> = args[2 + numkeys..].to_vec();

    // Create a closure that executes Redis commands via shared dispatch
    let db_mutex = std::sync::Mutex::new(db.clone());
    let call_redis = move |cmd: &str, cmd_args: &[Vec<u8>]| -> crate::error::Result<LuaValue> {
        let mut db = db_mutex.lock().unwrap_or_else(|e| e.into_inner());
        execute_redis_command_for_lua(&mut db, cmd, cmd_args, read_only)
    };

    match lua_runtime.eval(script, &keys, &argv, call_redis) {
        Ok(value) => lua_value_to_resp(value),
        Err(e) => RespValue::error(e.to_string()),
    }
}

#[cfg(feature = "lua")]
pub(crate) fn cmd_evalsha(db: &mut Db, args: &[Vec<u8>], lua_runtime: &Arc<LuaRuntime>, read_only: bool) -> RespValue {
    // EVALSHA sha1 numkeys key [key ...] arg [arg ...]
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'evalsha' command");
    }

    let sha1 = match std::str::from_utf8(&args[0]) {
        Ok(s) => s.to_lowercase(),
        Err(_) => return RespValue::error("invalid sha1 encoding"),
    };

    let numkeys: usize = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    if args.len() < 2 + numkeys {
        return RespValue::error("wrong number of arguments for 'evalsha' command");
    }

    let keys: Vec<Vec<u8>> = args[2..2 + numkeys].to_vec();
    let argv: Vec<Vec<u8>> = args[2 + numkeys..].to_vec();

    let db_mutex = std::sync::Mutex::new(db.clone());
    let call_redis = move |cmd: &str, cmd_args: &[Vec<u8>]| -> crate::error::Result<LuaValue> {
        let mut db = db_mutex.lock().unwrap_or_else(|e| e.into_inner());
        execute_redis_command_for_lua(&mut db, cmd, cmd_args, read_only)
    };

    match lua_runtime.evalsha(&sha1, &keys, &argv, call_redis) {
        Ok(value) => lua_value_to_resp(value),
        Err(KvError::NoScript(sha)) => {
            RespValue::error(format!("NOSCRIPT No matching script. Use EVAL. ({})", sha))
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

#[cfg(feature = "lua")]
pub(crate) fn cmd_script(args: &[Vec<u8>], lua_runtime: &Arc<LuaRuntime>) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'script' command");
    }

    let subcmd = String::from_utf8_lossy(&args[0]).to_uppercase();

    match subcmd.as_str() {
        "HELP" => return RespValue::Array(Some(vec![
            RespValue::from_string("SCRIPT <subcommand> [<arg> ...]. Subcommands are:".to_string()),
            RespValue::from_string("EXISTS <sha1> [<sha1> ...]".to_string()),
            RespValue::from_string("    Check existence of scripts in the script cache.".to_string()),
            RespValue::from_string("FLUSH".to_string()),
            RespValue::from_string("    Remove all scripts from the script cache.".to_string()),
            RespValue::from_string("KILL".to_string()),
            RespValue::from_string("    Kill the currently executing Lua script.".to_string()),
            RespValue::from_string("LOAD <script>".to_string()),
            RespValue::from_string("    Load the specified Lua script into the script cache.".to_string()),
            RespValue::from_string("HELP".to_string()),
            RespValue::from_string("    Print this help message.".to_string()),
        ])),
        "LOAD" => {
            if args.len() < 2 {
                return RespValue::error("wrong number of arguments for 'script load' command");
            }
            let script = match std::str::from_utf8(&args[1]) {
                Ok(s) => s,
                Err(_) => return RespValue::error("invalid script encoding"),
            };
            match lua_runtime.script_load(script) {
                Ok(sha1) => RespValue::BulkString(Some(sha1.into_bytes())),
                Err(e) => RespValue::error(e.to_string()),
            }
        }
        "EXISTS" => {
            if args.len() < 2 {
                return RespValue::error("wrong number of arguments for 'script exists' command");
            }
            let sha1s: Vec<&str> = args[1..]
                .iter()
                .filter_map(|a| std::str::from_utf8(a).ok())
                .collect();
            let results = lua_runtime.script_exists(&sha1s);
            RespValue::Array(Some(
                results
                    .into_iter()
                    .map(|exists| RespValue::Integer(if exists { 1 } else { 0 }))
                    .collect(),
            ))
        }
        "FLUSH" => {
            lua_runtime.script_flush();
            RespValue::ok()
        }
        "KILL" => {
            lua_runtime.script_kill();
            RespValue::ok()
        }
        _ => RespValue::error(format!("unknown subcommand '{}'", subcmd)),
    }
}

#[cfg(feature = "lua")]
fn lua_value_to_resp(value: LuaValue) -> RespValue {
    match value {
        LuaValue::Nil => RespValue::null(),
        LuaValue::Integer(i) => RespValue::Integer(i),
        LuaValue::Bulk(b) => RespValue::BulkString(Some(b)),
        LuaValue::Status(s) => RespValue::SimpleString(s),
        LuaValue::Array(arr) => {
            RespValue::Array(Some(arr.into_iter().map(lua_value_to_resp).collect()))
        }
        LuaValue::Error(e) => RespValue::error(e),
    }
}

/// Convert a RespValue (from command dispatch) to a LuaValue for redis.call/pcall.
#[cfg(feature = "lua")]
fn resp_value_to_lua_value(resp: RespValue) -> LuaValue {
    match resp {
        RespValue::SimpleString(s) => LuaValue::Status(s),
        RespValue::Error(e) => LuaValue::Error(e),
        RespValue::Integer(i) => LuaValue::Integer(i),
        RespValue::BulkString(Some(b)) => LuaValue::Bulk(b),
        RespValue::BulkString(None) => LuaValue::Nil,
        RespValue::Array(Some(arr)) => {
            LuaValue::Array(arr.into_iter().map(resp_value_to_lua_value).collect())
        }
        RespValue::Array(None) => LuaValue::Nil,
        RespValue::Batch(responses) => {
            LuaValue::Array(responses.into_iter().map(resp_value_to_lua_value).collect())
        }
        // RESP3 types → Lua equivalents
        RespValue::Null => LuaValue::Nil,
        RespValue::Boolean(b) => LuaValue::Integer(if b { 1 } else { 0 }),
        RespValue::Double(f) => LuaValue::Bulk(format!("{}", f).into_bytes()),
        RespValue::Map(pairs) => {
            let flat: Vec<LuaValue> = pairs
                .into_iter()
                .flat_map(|(k, v)| {
                    vec![resp_value_to_lua_value(k), resp_value_to_lua_value(v)]
                })
                .collect();
            LuaValue::Array(flat)
        }
        RespValue::Set(items) | RespValue::Push(items) => {
            LuaValue::Array(items.into_iter().map(resp_value_to_lua_value).collect())
        }
        RespValue::VerbatimString { data, .. } => LuaValue::Bulk(data),
    }
}

/// Commands that are allowed in read-only mode (EVAL_RO, EVALSHA_RO)
#[cfg(feature = "lua")]
const READ_ONLY_COMMANDS: &[&str] = &[
    // String reads
    "GET", "MGET", "STRLEN", "GETRANGE",
    // Hash reads
    "HGET", "HMGET", "HEXISTS", "HGETALL", "HKEYS", "HVALS", "HLEN",
    "HRANDFIELD", "HSTRLEN",
    // List reads
    "LRANGE", "LLEN", "LINDEX", "LPOS",
    // Set reads
    "SMEMBERS", "SISMEMBER", "SCARD", "SINTER", "SUNION", "SDIFF",
    "SRANDMEMBER", "SMISMEMBER", "SINTERCARD",
    // Sorted set reads
    "ZRANGE", "ZREVRANGE", "ZSCORE", "ZCARD", "ZRANK", "ZREVRANK",
    "ZCOUNT", "ZRANGEBYSCORE", "ZREVRANGEBYSCORE", "ZRANGEBYLEX",
    "ZREVRANGEBYLEX", "ZLEXCOUNT", "ZRANDMEMBER", "ZMSCORE",
    // Key reads
    "EXISTS", "TYPE", "TTL", "PTTL", "KEYS", "DBSIZE", "SCAN",
    "HSCAN", "SSCAN", "ZSCAN", "EXPIRETIME", "PEXPIRETIME",
    // JSON reads
    "JSON.GET", "JSON.TYPE", "JSON.MGET", "JSON.STRLEN", "JSON.ARRLEN",
    "JSON.ARRINDEX", "JSON.OBJKEYS", "JSON.OBJLEN", "JSON.RESP",
    // Search reads
    "FT.SEARCH", "FT.AGGREGATE", "FT._LIST", "FT.INFO", "FT.EXPLAIN",
    "FT.PROFILE", "FT.SYNDUMP", "FT.SUGGET", "FT.SUGLEN",
    // Stream reads
    "XLEN", "XRANGE", "XREVRANGE", "XINFO", "XPENDING",
    // TimeSeries reads
    "TS.GET", "TS.RANGE", "TS.REVRANGE", "TS.MRANGE", "TS.MREVRANGE",
    "TS.MGET", "TS.QUERYINDEX", "TS.INFO",
    // Bloom/HLL reads
    "BF.EXISTS", "BF.MEXISTS", "BF.INFO", "BF.CARD", "PFCOUNT",
    // Vector reads
    "VSIM", "VCARD", "VDIM", "VINFO", "VEMB", "VGETATTR", "VRANDMEMBER",
    "VGET", "VIDS", "VEXISTS",
    // Geo reads
    "GEOPOS", "GEODIST", "GEOHASH", "GEOSEARCH",
    "GEORADIUS_RO", "GEORADIUSBYMEMBER_RO",
    // Bitmap reads
    "GETBIT", "BITCOUNT", "BITPOS", "BITFIELD_RO",
    // Server reads
    "PING", "ECHO", "TIME", "INFO", "COMMAND", "OBJECT", "MEMORY",
    // Custom reads
    "KEYINFO",
];

#[cfg(feature = "lua")]
fn execute_redis_command_for_lua(db: &mut Db, cmd: &str, args: &[Vec<u8>], read_only: bool) -> crate::error::Result<LuaValue> {
    use super::transactions::dispatch_db_command_sync;

    // Check read-only mode
    if read_only && !READ_ONLY_COMMANDS.contains(&cmd) {
        return Err(KvError::Protocol(format!(
            "Write commands are not allowed from scripts called with EVAL_RO or EVALSHA_RO. Command: {}",
            cmd
        )));
    }

    // Reject blocking commands in Lua context
    match cmd {
        "XREAD" | "XREADGROUP" | "BLPOP" | "BRPOP" | "BLMOVE" | "BRPOPLPUSH"
        | "BZPOPMIN" | "BZPOPMAX" | "BLMPOP" | "BZMPOP" | "WAIT" | "SUBSCRIBE"
        | "PSUBSCRIBE" | "UNSUBSCRIBE" | "PUNSUBSCRIBE" => {
            return Err(KvError::Protocol(format!(
                "This Redis command is not allowed from script: {}",
                cmd
            )));
        }
        _ => {}
    }

    // Route through the shared dispatch (all ~210 commands)
    match dispatch_db_command_sync(cmd, args, db) {
        Some(resp) => {
            // Convert RespValue::Error to Err for redis.call (raises Lua error)
            match resp {
                RespValue::Error(e) => Err(KvError::Protocol(e)),
                other => Ok(resp_value_to_lua_value(other)),
            }
        }
        None => Err(KvError::InvalidArgument(format!(
            "unknown command '{}'",
            cmd
        ))),
    }
}

pub(crate) fn cmd_ping(args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        RespValue::pong()
    } else {
        RespValue::BulkString(Some(args[0].clone()))
    }
}

pub(crate) fn cmd_echo(args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'echo' command");
    }
    RespValue::BulkString(Some(args[0].clone()))
}

pub(crate) fn cmd_command(args: &[Vec<u8>]) -> RespValue {
    // Handle subcommands: COMMAND DOCS, COMMAND COUNT, etc.
    if let Some(sub) = args.first() {
        let sub_cmd = String::from_utf8_lossy(sub).to_uppercase();
        match sub_cmd.as_str() {
            "HELP" => return RespValue::Array(Some(vec![
                RespValue::from_string("COMMAND <subcommand> [<arg> ...]. Subcommands are:".to_string()),
                RespValue::from_string("COUNT".to_string()),
                RespValue::from_string("    Return the total number of commands in this server.".to_string()),
                RespValue::from_string("DOCS [<command-name> ...]".to_string()),
                RespValue::from_string("    Return documentary information about commands.".to_string()),
                RespValue::from_string("INFO [<command-name> ...]".to_string()),
                RespValue::from_string("    Return details about the specified commands.".to_string()),
                RespValue::from_string("HELP".to_string()),
                RespValue::from_string("    Print this help message.".to_string()),
            ])),
            "DOCS" => return RespValue::Array(Some(vec![])),
            "COUNT" => return RespValue::Integer(35),
            "INFO" => {
                // COMMAND INFO <cmd-name...> — return info for requested commands
                // For simplicity, return empty entries for unknown commands
                if args.len() < 2 {
                    return RespValue::error("wrong number of arguments for 'command|info' command");
                }
                // Fall through to build full table, then filter
            }
            _ => return RespValue::error(format!(
                "unknown subcommand or wrong number of arguments for 'command|{}' command",
                sub_cmd.to_lowercase()
            )),
        }
    }

    // Return basic info for core commands: [name, arity, [flags], first_key, last_key, step]
    let commands: Vec<(&str, i64, &[&str], i64, i64, i64)> = vec![
        ("get", 2, &["readonly", "fast"][..], 1, 1, 1),
        ("set", -3, &["write", "denyoom"], 1, 1, 1),
        ("del", -2, &["write"], 1, -1, 1),
        ("exists", -2, &["readonly", "fast"], 1, -1, 1),
        ("ping", -1, &["fast"], 0, 0, 0),
        ("mget", -2, &["readonly", "fast"], 1, -1, 1),
        ("mset", -3, &["write", "denyoom"], 1, -1, 2),
        ("msetnx", -3, &["write", "denyoom"], 1, -1, 2),
        ("hget", 3, &["readonly", "fast"], 1, 1, 1),
        ("hset", -4, &["write", "denyoom", "fast"], 1, 1, 1),
        ("lpush", -3, &["write", "denyoom", "fast"], 1, 1, 1),
        ("rpush", -3, &["write", "denyoom", "fast"], 1, 1, 1),
        ("lpop", -2, &["write", "fast"], 1, 1, 1),
        ("rpop", -2, &["write", "fast"], 1, 1, 1),
        ("sadd", -3, &["write", "denyoom", "fast"], 1, 1, 1),
        ("srem", -3, &["write", "fast"], 1, 1, 1),
        ("smembers", 2, &["readonly"], 1, 1, 1),
        ("zadd", -4, &["write", "denyoom", "fast"], 1, 1, 1),
        ("zrange", -4, &["readonly"], 1, 1, 1),
        ("zrank", 3, &["readonly", "fast"], 1, 1, 1),
        ("subscribe", -2, &["pubsub"], 0, 0, 0),
        ("publish", 3, &["pubsub", "fast"], 0, 0, 0),
        ("multi", 1, &["fast"], 0, 0, 0),
        ("exec", 1, &["slow"], 0, 0, 0),
        ("info", -1, &["fast"], 0, 0, 0),
        ("select", 2, &["fast"], 0, 0, 0),
        ("keys", 2, &["readonly"], 0, 0, 0),
        ("scan", -2, &["readonly"], 0, 0, 0),
        ("type", 2, &["readonly", "fast"], 1, 1, 1),
        ("ttl", 2, &["readonly", "fast"], 1, 1, 1),
        ("expire", 3, &["write", "fast"], 1, 1, 1),
        ("incr", 2, &["write", "denyoom", "fast"], 1, 1, 1),
        ("decr", 2, &["write", "denyoom", "fast"], 1, 1, 1),
        ("append", 3, &["write", "denyoom", "fast"], 1, 1, 1),
    ];

    let make_entry = |(name, arity, flags, first, last, step): &(&str, i64, &[&str], i64, i64, i64)| {
        RespValue::Array(Some(vec![
            RespValue::BulkString(Some(name.as_bytes().to_vec())),
            RespValue::Integer(*arity),
            RespValue::Array(Some(
                flags.iter()
                    .map(|f| RespValue::BulkString(Some(f.as_bytes().to_vec())))
                    .collect()
            )),
            RespValue::Integer(*first),
            RespValue::Integer(*last),
            RespValue::Integer(*step),
        ]))
    };

    // COMMAND INFO <name...> — filter to requested commands
    if args.first().map(|s| String::from_utf8_lossy(s).to_uppercase()) == Some("INFO".into()) {
        let requested: Vec<String> = args[1..].iter()
            .map(|a| String::from_utf8_lossy(a).to_lowercase())
            .collect();
        let entries: Vec<RespValue> = requested.iter().map(|req| {
            commands.iter()
                .find(|(name, ..)| *name == req.as_str())
                .map(|c| make_entry(c))
                .unwrap_or(RespValue::BulkString(None)) // nil for unknown commands
        }).collect();
        return RespValue::Array(Some(entries));
    }

    let entries: Vec<RespValue> = commands.iter().map(|c| make_entry(c)).collect();
    RespValue::Array(Some(entries))
}

/// HELLO [protover [AUTH username password] [SETNAME clientname]]
/// Returns (response, negotiated_protocol_version).
pub(crate) fn cmd_hello(
    args: &[Vec<u8>],
    conn_handle: &Arc<RwLock<ConnectionInfo>>,
    authenticated: &mut bool,
    password: &Option<Arc<String>>,
) -> (RespValue, u8) {
    let mut proto: u8 = 2;

    if !args.is_empty() {
        let proto_version: i64 = match std::str::from_utf8(&args[0])
            .ok()
            .and_then(|s| s.parse().ok())
        {
            Some(v) => v,
            None => {
                return (
                    RespValue::error("Protocol version is not an integer or out of range"),
                    2,
                )
            }
        };

        if proto_version == 3 {
            proto = 3;
        } else if proto_version == 2 || proto_version == 0 {
            proto = 2;
        } else {
            return (
                RespValue::Error("NOPROTO unsupported protocol version".to_string()),
                2,
            );
        }

        // Parse sub-arguments: AUTH username password, SETNAME clientname
        let mut i = 1;
        while i < args.len() {
            let keyword = String::from_utf8_lossy(&args[i]).to_uppercase();
            match keyword.as_str() {
                "AUTH" => {
                    if i + 2 >= args.len() {
                        return (
                            RespValue::error("wrong number of arguments for 'HELLO' command"),
                            proto,
                        );
                    }
                    // args[i+1] is username (ignored — we use default), args[i+2] is password
                    let pw = &args[i + 2];
                    if let Some(expected) = password {
                        if pw == expected.as_bytes() {
                            *authenticated = true;
                        } else {
                            return (
                                RespValue::error_raw("WRONGPASS invalid username-password pair or user is disabled."),
                                proto,
                            );
                        }
                    } else {
                        *authenticated = true;
                    }
                    i += 3;
                }
                "SETNAME" => {
                    if i + 1 >= args.len() {
                        return (
                            RespValue::error("wrong number of arguments for 'HELLO' command"),
                            proto,
                        );
                    }
                    let name = String::from_utf8_lossy(&args[i + 1]).to_string();
                    if let Ok(mut info) = conn_handle.write() {
                        info.name = Some(name);
                    }
                    i += 2;
                }
                _ => {
                    return (
                        RespValue::error(format!("Unrecognized HELLO option: {}", keyword)),
                        proto,
                    );
                }
            }
        }
    }

    // Update connection's protocol version
    if let Ok(mut info) = conn_handle.write() {
        info.resp_version = proto;
    }

    let conn_id = conn_handle
        .read()
        .map(|info| info.id as i64)
        .unwrap_or(1);

    if proto == 3 {
        // RESP3: return a Map
        (
            RespValue::Map(vec![
                (RespValue::from("server"), RespValue::from("redlite")),
                (RespValue::from("version"), RespValue::from("7.0.0")),
                (RespValue::from("proto"), RespValue::Integer(3)),
                (RespValue::from("id"), RespValue::Integer(conn_id)),
                (RespValue::from("mode"), RespValue::from("standalone")),
                (RespValue::from("role"), RespValue::from("master")),
                (RespValue::from("modules"), RespValue::Array(Some(vec![]))),
            ]),
            3,
        )
    } else {
        // RESP2: flat key-value array
        (
            RespValue::Array(Some(vec![
                RespValue::BulkString(Some(b"server".to_vec())),
                RespValue::BulkString(Some(b"redlite".to_vec())),
                RespValue::BulkString(Some(b"version".to_vec())),
                RespValue::BulkString(Some(b"7.0.0".to_vec())),
                RespValue::BulkString(Some(b"proto".to_vec())),
                RespValue::Integer(2),
                RespValue::BulkString(Some(b"id".to_vec())),
                RespValue::Integer(conn_id),
                RespValue::BulkString(Some(b"mode".to_vec())),
                RespValue::BulkString(Some(b"standalone".to_vec())),
                RespValue::BulkString(Some(b"role".to_vec())),
                RespValue::BulkString(Some(b"master".to_vec())),
                RespValue::BulkString(Some(b"modules".to_vec())),
                RespValue::Array(Some(vec![])),
            ])),
            2,
        )
    }
}

pub(crate) fn cmd_select(db: &mut Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'select' command");
    }

    let db_index: i32 = match std::str::from_utf8(&args[0])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(i) => i,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    match db.select(db_index) {
        Ok(()) => RespValue::ok(),
        Err(_) => RespValue::error("DB index is out of range"),
    }
}

pub(crate) fn cmd_dbsize(db: &Db) -> RespValue {
    match db.dbsize() {
        Ok(count) => RespValue::Integer(count),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_flushdb(db: &Db) -> RespValue {
    match db.flushdb() {
        Ok(()) => RespValue::ok(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_info(db: &Db, args: &[Vec<u8>]) -> RespValue {
    let section: Option<String> = if args.is_empty() {
        None
    } else {
        std::str::from_utf8(&args[0]).ok().map(|s| s.to_lowercase())
    };
    let sec = section.as_deref();

    let mut info = String::new();

    // Server section
    if sec.is_none() || sec == Some("server") || sec == Some("all") {
        info.push_str("# Server\r\n");
        info.push_str("redis_version:7.0.0-redlite\r\n");
        info.push_str("redis_mode:standalone\r\n");
        info.push_str("os:sqlite-backed\r\n");
        info.push_str("tcp_port:6379\r\n");
        info.push_str("\r\n");
    }

    // Clients section
    if sec.is_none() || sec == Some("clients") || sec == Some("all") {
        info.push_str("# Clients\r\n");
        info.push_str("connected_clients:1\r\n");
        info.push_str("blocked_clients:0\r\n");
        info.push_str("\r\n");
    }

    // Memory section
    if sec.is_none() || sec == Some("memory") || sec == Some("all") {
        info.push_str("# Memory\r\n");
        let used = db.total_memory_usage().unwrap_or(0);
        info.push_str(&format!("used_memory:{}\r\n", used));
        if used >= 1048576 {
            info.push_str(&format!("used_memory_human:{:.2}M\r\n", used as f64 / 1048576.0));
        } else {
            info.push_str(&format!("used_memory_human:{:.2}K\r\n", used as f64 / 1024.0));
        }
        info.push_str("used_memory_peak:0\r\n");
        info.push_str("\r\n");
    }

    // Stats section
    if sec.is_none() || sec == Some("stats") || sec == Some("all") {
        info.push_str("# Stats\r\n");
        info.push_str("total_connections_received:0\r\n");
        info.push_str("total_commands_processed:0\r\n");
        info.push_str("keyspace_hits:0\r\n");
        info.push_str("keyspace_misses:0\r\n");
        info.push_str("\r\n");
    }

    // Replication section
    if sec.is_none() || sec == Some("replication") || sec == Some("all") {
        info.push_str("# Replication\r\n");
        info.push_str("role:master\r\n");
        info.push_str("connected_slaves:0\r\n");
        info.push_str("\r\n");
    }

    // CPU section
    if sec.is_none() || sec == Some("cpu") || sec == Some("all") {
        info.push_str("# CPU\r\n");
        info.push_str("used_cpu_sys:0.0\r\n");
        info.push_str("used_cpu_user:0.0\r\n");
        info.push_str("\r\n");
    }

    // Persistence section
    if sec.is_none() || sec == Some("persistence") || sec == Some("all") {
        info.push_str("# Persistence\r\n");
        info.push_str("loading:0\r\n");
        info.push_str("rdb_changes_since_last_save:0\r\n");
        info.push_str("aof_enabled:0\r\n");
        info.push_str("\r\n");
    }

    // Keyspace section
    if sec.is_none() || sec == Some("keyspace") || sec == Some("all") {
        info.push_str("# Keyspace\r\n");
        if let Ok(count) = db.dbsize() {
            let db_num = db.current_db();
            info.push_str(&format!("db{}:keys={},expires=0\r\n", db_num, count));
        }
        info.push_str("\r\n");
    }

    RespValue::BulkString(Some(info.into_bytes()))
}

pub(crate) fn cmd_config(_db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'config' command");
    }

    let subcommand = match std::str::from_utf8(&args[0]) {
        Ok(s) => s.to_uppercase(),
        Err(_) => return RespValue::error("invalid subcommand"),
    };

    match subcommand.as_str() {
        "HELP" => return RespValue::Array(Some(vec![
            RespValue::from_string("CONFIG <subcommand> [<arg> [value] ...]. Subcommands are:".to_string()),
            RespValue::from_string("GET <pattern>".to_string()),
            RespValue::from_string("    Return configuration parameters matching the glob-like pattern.".to_string()),
            RespValue::from_string("RESETSTAT".to_string()),
            RespValue::from_string("    Reset the stats returned by the INFO command.".to_string()),
            RespValue::from_string("REWRITE".to_string()),
            RespValue::from_string("    Rewrite the configuration file.".to_string()),
            RespValue::from_string("SET <parameter> <value>".to_string()),
            RespValue::from_string("    Set configuration parameters.".to_string()),
            RespValue::from_string("HELP".to_string()),
            RespValue::from_string("    Print this help message.".to_string()),
        ])),
        "GET" => {
            if args.len() < 2 {
                return RespValue::error("wrong number of arguments for 'config get' command");
            }
            let pattern = match std::str::from_utf8(&args[1]) {
                Ok(p) => p.to_lowercase(),
                Err(_) => return RespValue::error("invalid pattern"),
            };

            let configs: &[(&str, &str)] = &[
                ("save", ""),
                ("appendonly", "no"),
                ("maxmemory", "0"),
                ("databases", "16"),
                ("hz", "10"),
                ("dir", "."),
                ("dbfilename", "redlite.db"),
                ("bind", ""),
                ("maxclients", "10000"),
                ("tcp-keepalive", "300"),
                ("timeout", "0"),
                ("loglevel", "notice"),
            ];

            let mut pairs = Vec::new();
            for (key, value) in configs {
                if config_glob_match(&pattern, key) {
                    pairs.push((
                        RespValue::BulkString(Some(key.as_bytes().to_vec())),
                        RespValue::BulkString(Some(value.as_bytes().to_vec())),
                    ));
                }
            }

            RespValue::Map(pairs)
        }
        "SET" => {
            if args.len() < 3 {
                return RespValue::error("wrong number of arguments for 'config set' command");
            }
            // Accept but ignore CONFIG SET for compatibility
            RespValue::ok()
        }
        "RESETSTAT" => RespValue::ok(),
        "REWRITE" => RespValue::ok(),
        _ => RespValue::error(format!("unknown config subcommand: {}", subcommand)),
    }
}

pub(crate) fn cmd_memory(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'memory' command");
    }

    let subcommand = match std::str::from_utf8(&args[0]) {
        Ok(s) => s.to_uppercase(),
        Err(_) => return RespValue::error("invalid subcommand"),
    };

    match subcommand.as_str() {
        "HELP" => return RespValue::Array(Some(vec![
            RespValue::from_string("MEMORY <subcommand> [<arg> ...]. Subcommands are:".to_string()),
            RespValue::from_string("STATS".to_string()),
            RespValue::from_string("    Return information about server memory usage.".to_string()),
            RespValue::from_string("USAGE <key>".to_string()),
            RespValue::from_string("    Return memory usage of a key in bytes.".to_string()),
            RespValue::from_string("HELP".to_string()),
            RespValue::from_string("    Print this help message.".to_string()),
        ])),
        "STATS" => {
            let total_memory = db.total_memory_usage().unwrap_or(0);
            let key_count = db.dbsize().unwrap_or(0);

            let result = vec![
                RespValue::BulkString(Some(b"total.allocated".to_vec())),
                RespValue::Integer(total_memory as i64),
                RespValue::BulkString(Some(b"keys.count".to_vec())),
                RespValue::Integer(key_count as i64),
            ];

            RespValue::Array(Some(result))
        }
        "USAGE" => {
            if args.len() != 2 {
                return RespValue::error("wrong number of arguments for 'memory usage' command");
            }

            let key = match std::str::from_utf8(&args[1]) {
                Ok(k) => k,
                Err(_) => return RespValue::error("invalid key"),
            };

            // Get key_id first
            match db.get_key_id(key) {
                Ok(Some(key_id)) => match db.calculate_key_memory(key_id) {
                    Ok(memory) => RespValue::Integer(memory as i64),
                    Err(_) => RespValue::null(),
                },
                Ok(None) => RespValue::null(),
                Err(_) => RespValue::error("ERR memory usage failed"),
            }
        }
        _ => RespValue::error(&format!("ERR unknown MEMORY subcommand '{}'", subcommand)),
    }
}

pub(crate) fn cmd_client(
    args: &[Vec<u8>],
    conn_handle: &Arc<RwLock<ConnectionInfo>>,
    pool: &ConnectionPool,
    pause_state: &Arc<PauseState>,
) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'client' command");
    }

    let subcommand = match std::str::from_utf8(&args[0]) {
        Ok(s) => s.to_uppercase(),
        Err(_) => return RespValue::error("invalid subcommand"),
    };

    match subcommand.as_str() {
        "HELP" => RespValue::Array(Some(vec![
            RespValue::from_string("CLIENT <subcommand> [<arg> [value] ...]. Subcommands are:".to_string()),
            RespValue::from_string("GETNAME".to_string()),
            RespValue::from_string("    Return the name of the current connection.".to_string()),
            RespValue::from_string("ID".to_string()),
            RespValue::from_string("    Return the unique client ID of the current connection.".to_string()),
            RespValue::from_string("INFO".to_string()),
            RespValue::from_string("    Return information about the current connection.".to_string()),
            RespValue::from_string("KILL <option> <value> [<option> <value> ...]".to_string()),
            RespValue::from_string("    Kill connections. Options: ID <id>.".to_string()),
            RespValue::from_string("LIST [TYPE <normal|pubsub|master|replica>] [ID <id> [<id> ...]]".to_string()),
            RespValue::from_string("    Return information about client connections.".to_string()),
            RespValue::from_string("NO-EVICT <ON|OFF>".to_string()),
            RespValue::from_string("    Set client eviction mode for the current connection.".to_string()),
            RespValue::from_string("PAUSE <timeout>".to_string()),
            RespValue::from_string("    Suspend all clients for the specified time (in ms).".to_string()),
            RespValue::from_string("REPLY <ON|OFF|SKIP>".to_string()),
            RespValue::from_string("    Control the replies sent to the current connection.".to_string()),
            RespValue::from_string("SETINFO <LIB-NAME|LIB-VER> <value>".to_string()),
            RespValue::from_string("    Set client library info (name or version).".to_string()),
            RespValue::from_string("SETNAME <name>".to_string()),
            RespValue::from_string("    Set the name of the current connection.".to_string()),
            RespValue::from_string("UNPAUSE".to_string()),
            RespValue::from_string("    Resume all clients paused by CLIENT PAUSE.".to_string()),
            RespValue::from_string("HELP".to_string()),
            RespValue::from_string("    Print this help message.".to_string()),
        ])),
        "SETNAME" => {
            if args.len() != 2 {
                return RespValue::error("wrong number of arguments for 'client|setname' command");
            }
            let name = match std::str::from_utf8(&args[1]) {
                Ok(s) => s.to_string(),
                Err(_) => return RespValue::error(
                    "ERR Client names cannot contain spaces, newlines or other special characters",
                ),
            };
            // Validate name: no spaces or special characters
            if name.contains(' ') || name.contains('\n') || name.contains('\r') {
                return RespValue::error(
                    "ERR Client names cannot contain spaces, newlines or other special characters",
                );
            }
            if let Ok(mut info) = conn_handle.write() {
                info.name = if name.is_empty() { None } else { Some(name) };
            }
            RespValue::ok()
        }
        "GETNAME" => {
            if args.len() != 1 {
                return RespValue::error("wrong number of arguments for 'client|getname' command");
            }
            if let Ok(info) = conn_handle.read() {
                match &info.name {
                    Some(name) => RespValue::BulkString(Some(name.as_bytes().to_vec())),
                    None => RespValue::null(),
                }
            } else {
                RespValue::null()
            }
        }
        "LIST" => {
            // Parse optional filters: TYPE <type> or ID <id> [<id>...]
            let mut filter_type: Option<ConnectionType> = None;
            let mut filter_ids: Option<Vec<u64>> = None;
            let mut i = 1;

            while i < args.len() {
                let arg = String::from_utf8_lossy(&args[i]).to_uppercase();
                match arg.as_str() {
                    "TYPE" => {
                        if i + 1 >= args.len() {
                            return RespValue::error("ERR syntax error");
                        }
                        let type_str = String::from_utf8_lossy(&args[i + 1]).to_uppercase();
                        filter_type = match type_str.as_str() {
                            "NORMAL" => Some(ConnectionType::Normal),
                            "PUBSUB" => Some(ConnectionType::PubSub),
                            "MASTER" => Some(ConnectionType::Master),
                            "REPLICA" | "SLAVE" => Some(ConnectionType::Replica),
                            _ => {
                                return RespValue::error(format!(
                                    "ERR Unknown client type '{}' in CLIENT LIST TYPE",
                                    type_str
                                ))
                            }
                        };
                        i += 2;
                    }
                    "ID" => {
                        let mut ids = Vec::new();
                        i += 1;
                        while i < args.len() {
                            let id_str = String::from_utf8_lossy(&args[i]);
                            // Check if this looks like another keyword
                            if id_str.to_uppercase() == "TYPE" {
                                break;
                            }
                            match id_str.parse::<u64>() {
                                Ok(id) => ids.push(id),
                                Err(_) => return RespValue::error("ERR Invalid client ID"),
                            }
                            i += 1;
                        }
                        if ids.is_empty() {
                            return RespValue::error("ERR syntax error");
                        }
                        filter_ids = Some(ids);
                    }
                    _ => return RespValue::error("ERR syntax error"),
                }
            }

            let list = pool.format_list(filter_type, filter_ids.as_deref());
            // Add trailing newline for Redis compatibility
            let output = if list.is_empty() {
                String::new()
            } else {
                format!("{}\n", list)
            };
            RespValue::BulkString(Some(output.into_bytes()))
        }
        "ID" => {
            if let Ok(info) = conn_handle.read() {
                RespValue::Integer(info.id as i64)
            } else {
                RespValue::Integer(-1)
            }
        }
        "KILL" => {
            // CLIENT KILL [ID id] [TYPE type] [ADDR addr:port] [SKIPME yes/no]
            // For now, we implement CLIENT KILL ID <id>
            if args.len() < 3 {
                return RespValue::error("ERR syntax error");
            }
            let sub = String::from_utf8_lossy(&args[1]).to_uppercase();
            if sub != "ID" {
                return RespValue::error("ERR syntax error. Try CLIENT KILL ID <id>");
            }
            let id_str = String::from_utf8_lossy(&args[2]);
            match id_str.parse::<u64>() {
                Ok(id) => {
                    // Check if connection exists
                    if pool.get(id).is_some() {
                        // Mark it for disconnection (remove from pool)
                        pool.unregister(id);
                        RespValue::Integer(1)
                    } else {
                        RespValue::error("ERR No such client")
                    }
                }
                Err(_) => RespValue::error("ERR Invalid client ID"),
            }
        }
        "PAUSE" => {
            if args.len() != 2 {
                return RespValue::error("wrong number of arguments for 'client|pause' command");
            }
            let timeout_str = String::from_utf8_lossy(&args[1]);
            match timeout_str.parse::<i64>() {
                Ok(ms) if ms >= 0 => {
                    pause_state.pause(ms);
                    RespValue::ok()
                }
                Ok(_) => RespValue::error("ERR timeout is negative"),
                Err(_) => RespValue::error("ERR timeout is not an integer or out of range"),
            }
        }
        "UNPAUSE" => {
            // Unpause all clients
            pause_state.paused.store(false, Ordering::SeqCst);
            RespValue::ok()
        }
        "INFO" => {
            // Return info about current connection
            if let Ok(info) = conn_handle.read() {
                RespValue::BulkString(Some(info.format_list_entry().into_bytes()))
            } else {
                RespValue::error("ERR unable to get client info")
            }
        }
        "NO-EVICT" => {
            // Stub for compatibility - we don't support eviction
            RespValue::ok()
        }
        "REPLY" => {
            // Stub for compatibility - always ON
            RespValue::ok()
        }
        "SETINFO" => {
            if args.len() != 3 {
                return RespValue::error("wrong number of arguments for 'client|setinfo' command");
            }
            let attr = String::from_utf8_lossy(&args[1]).to_uppercase();
            let value = String::from_utf8_lossy(&args[2]).to_string();
            if let Ok(mut info) = conn_handle.write() {
                match attr.as_str() {
                    "LIB-NAME" | "lib-name" => { info.lib_name = Some(value); }
                    "LIB-VER" | "lib-ver" => { info.lib_ver = Some(value); }
                    _ => return RespValue::error(format!("Unrecognized option '{}'", String::from_utf8_lossy(&args[1]))),
                }
            }
            RespValue::ok()
        }
        _ => RespValue::error(format!(
            "ERR Unknown subcommand or wrong number of arguments for '{}'",
            subcommand
        )),
    }
}

/// UNLINK key [key ...] — Async delete (alias for DEL in single-threaded context)
pub(crate) fn cmd_unlink(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'unlink' command");
    }

    let keys: Vec<&str> = args.iter().filter_map(|a| std::str::from_utf8(a).ok()).collect();
    if keys.len() != args.len() {
        return RespValue::error("invalid key");
    }

    match db.del(&keys) {
        Ok(count) => RespValue::Integer(count),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// FLUSHALL — Flush all databases
pub(crate) fn cmd_flushall(db: &Db) -> RespValue {
    match db.flushall() {
        Ok(()) => RespValue::ok(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// RANDOMKEY — Return a random key from the current database
pub(crate) fn cmd_randomkey(db: &Db) -> RespValue {
    match db.randomkey() {
        Ok(Some(key)) => RespValue::BulkString(Some(key.into_bytes())),
        Ok(None) => RespValue::null(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// TOUCH key [key ...] — Alters last access time of keys, returns count of existing keys
pub(crate) fn cmd_touch(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'touch' command");
    }

    let keys: Vec<&str> = args.iter().filter_map(|a| std::str::from_utf8(a).ok()).collect();
    if keys.len() != args.len() {
        return RespValue::error("invalid key");
    }
    match db.touch(&keys) {
        Ok(count) => RespValue::Integer(count),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// OBJECT subcommand [arguments] — Inspect Redis objects
pub(crate) fn cmd_object(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'object' command");
    }

    let subcommand = String::from_utf8_lossy(&args[0]).to_uppercase();
    match subcommand.as_str() {
        "HELP" => RespValue::Array(Some(vec![
            RespValue::from_string("OBJECT subcommand [arg [arg ...]]".to_string()),
            RespValue::from_string("ENCODING <key> - Return the encoding of the object".to_string()),
            RespValue::from_string("REFCOUNT <key> - Return the reference count".to_string()),
            RespValue::from_string("IDLETIME <key> - Return the idle time".to_string()),
        ])),
        "ENCODING" => {
            if args.len() < 2 {
                return RespValue::error("wrong number of arguments for 'object|encoding' command");
            }
            let key = match std::str::from_utf8(&args[1]) {
                Ok(k) => k,
                Err(_) => return RespValue::error("invalid key"),
            };
            match db.key_type(key) {
                Ok(Some(t)) => {
                    let encoding = match t.as_str() {
                        "string" => "embstr",
                        "list" => "listpack",
                        "set" => "listpack",
                        "zset" => "skiplist",
                        "hash" => "listpack",
                        "stream" => "stream",
                        "ReJSON-RL" => "raw",
                        "hll" => "raw",
                        "bloom" => "raw",
                        "timeseries" => "raw",
                        "vectorset" => "raw",
                        _ => "raw",
                    };
                    RespValue::BulkString(Some(encoding.as_bytes().to_vec()))
                }
                Ok(None) => RespValue::error("no such key"),
                Err(e) => RespValue::error(e.to_string()),
            }
        }
        "REFCOUNT" => {
            if args.len() < 2 {
                return RespValue::error("wrong number of arguments for 'object|refcount' command");
            }
            let key = match std::str::from_utf8(&args[1]) {
                Ok(k) => k,
                Err(_) => return RespValue::error("invalid key"),
            };
            match db.key_type(key) {
                Ok(Some(_)) => RespValue::Integer(1), // Always 1 (no shared objects)
                Ok(None) => RespValue::error("no such key"),
                Err(e) => RespValue::error(e.to_string()),
            }
        }
        "IDLETIME" => {
            if args.len() < 2 {
                return RespValue::error("wrong number of arguments for 'object|idletime' command");
            }
            let key = match std::str::from_utf8(&args[1]) {
                Ok(k) => k,
                Err(_) => return RespValue::error("invalid key"),
            };
            match db.key_type(key) {
                Ok(Some(_)) => RespValue::Integer(0), // Always 0 (no LRU tracking)
                Ok(None) => RespValue::error("no such key"),
                Err(e) => RespValue::error(e.to_string()),
            }
        }
        _ => RespValue::error(format!("Unknown subcommand or wrong number of arguments for 'object|{}'", subcommand.to_lowercase())),
    }
}

/// TIME — Return server time as [unix_seconds, microseconds]
pub(crate) fn cmd_time() -> RespValue {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let secs = now.as_secs().to_string();
    let micros = (now.subsec_micros()).to_string();
    RespValue::Array(Some(vec![
        RespValue::BulkString(Some(secs.into_bytes())),
        RespValue::BulkString(Some(micros.into_bytes())),
    ]))
}

// --- FUNCTION/FCALL commands ---

/// FCALL function numkeys key [key ...] arg [arg ...]
/// FCALL_RO function numkeys key [key ...] arg [arg ...]
#[cfg(feature = "lua")]
pub(crate) fn cmd_fcall(
    db: &mut Db,
    args: &[Vec<u8>],
    lua_runtime: &Arc<LuaRuntime>,
    read_only: bool,
) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'fcall' command");
    }

    let func_name = match std::str::from_utf8(&args[0]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid function name encoding"),
    };

    let numkeys: usize = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    if args.len() < 2 + numkeys {
        return RespValue::error("wrong number of arguments for 'fcall' command");
    }

    let keys: Vec<Vec<u8>> = args[2..2 + numkeys].to_vec();
    let argv: Vec<Vec<u8>> = args[2 + numkeys..].to_vec();

    let db_mutex = std::sync::Mutex::new(db.clone());
    let call_redis = move |cmd: &str, cmd_args: &[Vec<u8>]| -> crate::error::Result<LuaValue> {
        let mut db = db_mutex.lock().unwrap_or_else(|e| e.into_inner());
        execute_redis_command_for_lua(&mut db, cmd, cmd_args, read_only)
    };

    match lua_runtime.fcall(func_name, &keys, &argv, call_redis) {
        Ok(value) => lua_value_to_resp(value),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// FUNCTION LOAD|LIST|DELETE|FLUSH|STATS|DUMP|RESTORE
#[cfg(feature = "lua")]
pub(crate) fn cmd_function(
    db: &Db,
    args: &[Vec<u8>],
    lua_runtime: &Arc<LuaRuntime>,
) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'function' command");
    }

    let subcmd = String::from_utf8_lossy(&args[0]).to_uppercase();

    match subcmd.as_str() {
        "HELP" => return RespValue::Array(Some(vec![
            RespValue::from_string("FUNCTION <subcommand> [<arg> ...]. Subcommands are:".to_string()),
            RespValue::from_string("DELETE <library-name>".to_string()),
            RespValue::from_string("    Delete a library and all its functions.".to_string()),
            RespValue::from_string("DUMP".to_string()),
            RespValue::from_string("    Dump all libraries in a serialized binary format.".to_string()),
            RespValue::from_string("FLUSH [ASYNC|SYNC]".to_string()),
            RespValue::from_string("    Delete all libraries.".to_string()),
            RespValue::from_string("LIST [LIBRARYNAME <pattern>] [WITHCODE]".to_string()),
            RespValue::from_string("    List all libraries.".to_string()),
            RespValue::from_string("LOAD [REPLACE] <function-code>".to_string()),
            RespValue::from_string("    Create a new library with the given code.".to_string()),
            RespValue::from_string("RESTORE <serialized-value>".to_string()),
            RespValue::from_string("    Restore libraries from the serialized binary format.".to_string()),
            RespValue::from_string("STATS".to_string()),
            RespValue::from_string("    Return information about the function engine.".to_string()),
            RespValue::from_string("HELP".to_string()),
            RespValue::from_string("    Print this help message.".to_string()),
        ])),
        "LOAD" => {
            // FUNCTION LOAD [REPLACE] code
            let (replace, code_idx) = if args.len() >= 3
                && String::from_utf8_lossy(&args[1]).to_uppercase() == "REPLACE"
            {
                (true, 2)
            } else if args.len() >= 2 {
                (false, 1)
            } else {
                return RespValue::error(
                    "wrong number of arguments for 'function load' command",
                );
            };

            let code = match std::str::from_utf8(&args[code_idx]) {
                Ok(s) => s,
                Err(_) => return RespValue::error("invalid library code encoding"),
            };

            match lua_runtime.load_library(code, replace) {
                Ok((name, _funcs)) => {
                    // Persist to SQLite — rollback runtime on failure
                    let lib_info = lua_runtime.list_libraries();
                    if let Some(lib) = lib_info.iter().find(|l| l.name == name) {
                        let functions: Vec<(&str, Option<&str>, String)> = lib
                            .functions
                            .iter()
                            .map(|f| {
                                let flags = f.flags.join(",");
                                (f.name.as_str(), f.description.as_deref(), flags)
                            })
                            .collect();
                        let func_refs: Vec<(&str, Option<&str>, &str)> = functions
                            .iter()
                            .map(|(n, d, f)| (*n, *d, f.as_str()))
                            .collect();
                        if let Err(e) =
                            db.save_lua_library(&name, &lib.engine, code, &func_refs)
                        {
                            // Rollback: remove library from runtime to keep state consistent
                            if let Err(rb_err) = lua_runtime.delete_library(&name) {
                                tracing::error!("FUNCTION LOAD rollback failed for '{}': {}", name, rb_err);
                            }
                            return RespValue::error(format!(
                                "ERR failed to persist library '{}': {}",
                                name, e
                            ));
                        }
                    }
                    RespValue::SimpleString(name)
                }
                Err(e) => RespValue::error(e.to_string()),
            }
        }
        "LIST" => {
            // FUNCTION LIST [LIBRARYNAME pattern] [WITHCODE]
            let mut pattern: Option<String> = None;
            let mut with_code = false;
            let mut i = 1;
            while i < args.len() {
                let arg = String::from_utf8_lossy(&args[i]).to_uppercase();
                match arg.as_str() {
                    "LIBRARYNAME" => {
                        if i + 1 < args.len() {
                            pattern =
                                Some(String::from_utf8_lossy(&args[i + 1]).to_string());
                            i += 2;
                        } else {
                            return RespValue::error("ERR syntax error");
                        }
                    }
                    "WITHCODE" => {
                        with_code = true;
                        i += 1;
                    }
                    _ => return RespValue::error("ERR syntax error"),
                }
            }

            let libs = lua_runtime.list_libraries();
            let mut result = Vec::new();

            for lib in &libs {
                // Filter by pattern if specified
                if let Some(ref pat) = pattern {
                    if !config_glob_match(pat, &lib.name) {
                        continue;
                    }
                }

                let mut entry = vec![
                    RespValue::BulkString(Some(b"library_name".to_vec())),
                    RespValue::BulkString(Some(lib.name.as_bytes().to_vec())),
                    RespValue::BulkString(Some(b"engine".to_vec())),
                    RespValue::BulkString(Some(lib.engine.as_bytes().to_vec())),
                    RespValue::BulkString(Some(b"functions".to_vec())),
                ];

                let funcs: Vec<RespValue> = lib
                    .functions
                    .iter()
                    .map(|f| {
                        let mut func_entry = vec![
                            RespValue::BulkString(Some(b"name".to_vec())),
                            RespValue::BulkString(Some(f.name.as_bytes().to_vec())),
                            RespValue::BulkString(Some(b"description".to_vec())),
                        ];
                        // Always include description (null if not set)
                        match f.description {
                            Some(ref desc) => func_entry.push(RespValue::BulkString(Some(
                                desc.as_bytes().to_vec(),
                            ))),
                            None => func_entry.push(RespValue::null()),
                        }
                        // Always include flags (empty array if none)
                        func_entry.push(RespValue::BulkString(Some(b"flags".to_vec())));
                        func_entry.push(RespValue::Array(Some(
                            f.flags
                                .iter()
                                .map(|fl| {
                                    RespValue::BulkString(Some(
                                        fl.as_bytes().to_vec(),
                                    ))
                                })
                                .collect(),
                        )));
                        RespValue::Array(Some(func_entry))
                    })
                    .collect();
                entry.push(RespValue::Array(Some(funcs)));

                if with_code {
                    entry
                        .push(RespValue::BulkString(Some(b"library_code".to_vec())));
                    entry.push(RespValue::BulkString(Some(
                        lib.code.as_bytes().to_vec(),
                    )));
                }

                result.push(RespValue::Array(Some(entry)));
            }

            RespValue::Array(Some(result))
        }
        "DELETE" => {
            // FUNCTION DELETE library-name
            if args.len() < 2 {
                return RespValue::error(
                    "wrong number of arguments for 'function delete' command",
                );
            }
            let name = match std::str::from_utf8(&args[1]) {
                Ok(s) => s,
                Err(_) => return RespValue::error("invalid library name encoding"),
            };
            // Delete from DB first, then runtime
            if let Err(e) = db.delete_lua_library(name) {
                return RespValue::error(format!(
                    "ERR failed to delete library '{}' from DB: {}",
                    name, e
                ));
            }
            match lua_runtime.delete_library(name) {
                Ok(_) => RespValue::ok(),
                Err(e) => RespValue::error(e.to_string()),
            }
        }
        "FLUSH" => {
            // FUNCTION FLUSH [ASYNC|SYNC]
            // Flush DB first, then runtime
            if let Err(e) = db.flush_lua_libraries() {
                return RespValue::error(format!(
                    "ERR failed to flush libraries from DB: {}",
                    e
                ));
            }
            lua_runtime.flush_libraries();
            RespValue::ok()
        }
        "STATS" => {
            // Return basic stats about loaded functions
            let libs = lua_runtime.list_libraries();
            let func_count: i64 =
                libs.iter().map(|l| l.functions.len() as i64).sum();
            RespValue::Array(Some(vec![
                RespValue::BulkString(Some(b"running_script".to_vec())),
                RespValue::Integer(0),
                RespValue::BulkString(Some(b"engines".to_vec())),
                RespValue::Array(Some(vec![
                    RespValue::BulkString(Some(b"LUA".to_vec())),
                    RespValue::Array(Some(vec![
                        RespValue::BulkString(Some(b"libraries_count".to_vec())),
                        RespValue::Integer(libs.len() as i64),
                        RespValue::BulkString(Some(b"functions_count".to_vec())),
                        RespValue::Integer(func_count),
                    ])),
                ])),
            ]))
        }
        "DUMP" => {
            RespValue::error("ERR FUNCTION DUMP is not supported")
        }
        "RESTORE" => {
            RespValue::error("ERR FUNCTION RESTORE is not supported")
        }
        _ => RespValue::error(format!(
            "unknown subcommand '{}'. Try FUNCTION HELP.",
            subcmd
        )),
    }
}

