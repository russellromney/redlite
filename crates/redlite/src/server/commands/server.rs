//! Server commands

use crate::db::Db;
use crate::resp::RespValue;
use crate::server::connection::{ConnectionInfo, ConnectionPool, ConnectionType};
use crate::server::PauseState;
#[cfg(feature = "lua")]
use crate::error::KvError;
#[cfg(feature = "lua")]
use crate::types::ZMember;
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock};
#[cfg(feature = "lua")]
use crate::lua::{LuaRuntime, LuaValue};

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
        // AUTH <username> <password> - we ignore username, use password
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

    // Create a closure that executes Redis commands
    let db_clone = db.clone();
    let call_redis = move |cmd: &str, cmd_args: &[Vec<u8>]| -> crate::error::Result<LuaValue> {
        execute_redis_command_for_lua(&db_clone, cmd, cmd_args, read_only)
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

    let db_clone = db.clone();
    let call_redis = move |cmd: &str, cmd_args: &[Vec<u8>]| -> crate::error::Result<LuaValue> {
        execute_redis_command_for_lua(&db_clone, cmd, cmd_args, read_only)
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

/// Commands that are allowed in read-only mode (EVAL_RO, EVALSHA_RO)
#[cfg(feature = "lua")]
const READ_ONLY_COMMANDS: &[&str] = &[
    // String reads
    "GET", "MGET", "STRLEN", "GETRANGE",
    // Hash reads
    "HGET", "HMGET", "HEXISTS", "HGETALL", "HKEYS", "HVALS", "HLEN",
    // List reads
    "LRANGE", "LLEN", "LINDEX",
    // Set reads
    "SMEMBERS", "SISMEMBER", "SCARD", "SINTER", "SUNION", "SDIFF", "SRANDMEMBER",
    // Sorted set reads
    "ZRANGE", "ZREVRANGE", "ZSCORE", "ZCARD", "ZRANK", "ZREVRANK", "ZCOUNT", "ZRANGEBYSCORE",
    // Key reads
    "EXISTS", "TYPE", "TTL", "PTTL", "KEYS", "DBSIZE",
    // Server
    "TIME",
];

#[cfg(feature = "lua")]
fn execute_redis_command_for_lua(db: &Db, cmd: &str, args: &[Vec<u8>], read_only: bool) -> crate::error::Result<LuaValue> {
    // Execute Redis commands from Lua scripts
    // This is a subset of commands that make sense in scripts

    // Check read-only mode
    if read_only && !READ_ONLY_COMMANDS.contains(&cmd) {
        return Err(KvError::Protocol(format!(
            "Write commands are not allowed from scripts called with EVAL_RO or EVALSHA_RO. Command: {}",
            cmd
        )));
    }

    match cmd {
        "GET" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            match db.get(key)? {
                Some(v) => Ok(LuaValue::Bulk(v)),
                None => Ok(LuaValue::Nil),
            }
        }
        "SET" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            db.set(key, &args[1], None)?;
            Ok(LuaValue::Status("OK".to_string()))
        }
        "DEL" => {
            let keys: Vec<&str> = args
                .iter()
                .filter_map(|a| std::str::from_utf8(a).ok())
                .collect();
            let count = db.del(&keys)?;
            Ok(LuaValue::Integer(count))
        }
        "EXISTS" => {
            let keys: Vec<&str> = args
                .iter()
                .filter_map(|a| std::str::from_utf8(a).ok())
                .collect();
            let count = db.exists(&keys)?;
            Ok(LuaValue::Integer(count))
        }
        "INCR" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let value = db.incr(key)?;
            Ok(LuaValue::Integer(value))
        }
        "DECR" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let value = db.decr(key)?;
            Ok(LuaValue::Integer(value))
        }
        "INCRBY" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let delta: i64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            let value = db.incrby(key, delta)?;
            Ok(LuaValue::Integer(value))
        }
        "HGET" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let field = std::str::from_utf8(&args[1]).map_err(|_| KvError::InvalidData)?;
            match db.hget(key, field)? {
                Some(v) => Ok(LuaValue::Bulk(v)),
                None => Ok(LuaValue::Nil),
            }
        }
        "HSET" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let field = std::str::from_utf8(&args[1]).map_err(|_| KvError::InvalidData)?;
            let count = db.hset(key, &[(field, args[2].as_slice())])?;
            Ok(LuaValue::Integer(count as i64))
        }
        "LPUSH" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let values: Vec<&[u8]> = args[1..].iter().map(|v| v.as_slice()).collect();
            let len = db.lpush(key, &values)?;
            Ok(LuaValue::Integer(len))
        }
        "RPUSH" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let values: Vec<&[u8]> = args[1..].iter().map(|v| v.as_slice()).collect();
            let len = db.rpush(key, &values)?;
            Ok(LuaValue::Integer(len))
        }
        "LPOP" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            match db.lpop(key, Some(1))? {
                v if v.is_empty() => Ok(LuaValue::Nil),
                mut v => Ok(LuaValue::Bulk(v.remove(0))),
            }
        }
        "RPOP" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            match db.rpop(key, Some(1))? {
                v if v.is_empty() => Ok(LuaValue::Nil),
                mut v => Ok(LuaValue::Bulk(v.remove(0))),
            }
        }
        "SADD" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let members: Vec<&[u8]> = args[1..].iter().map(|v| v.as_slice()).collect();
            let count = db.sadd(key, &members)?;
            Ok(LuaValue::Integer(count))
        }
        "SREM" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let members: Vec<&[u8]> = args[1..].iter().map(|v| v.as_slice()).collect();
            let count = db.srem(key, &members)?;
            Ok(LuaValue::Integer(count))
        }
        "SMEMBERS" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let members = db.smembers(key)?;
            Ok(LuaValue::Array(
                members.into_iter().map(LuaValue::Bulk).collect(),
            ))
        }
        "ZADD" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            // Parse score-member pairs
            let mut members = Vec::new();
            let mut i = 1;
            while i + 1 < args.len() {
                let score: f64 = std::str::from_utf8(&args[i])
                    .map_err(|_| KvError::InvalidData)?
                    .parse()
                    .map_err(|_| KvError::NotFloat)?;
                members.push(ZMember {
                    score,
                    member: args[i + 1].clone(),
                });
                i += 2;
            }
            let count = db.zadd(key, &members)?;
            Ok(LuaValue::Integer(count))
        }
        "TYPE" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let type_str = match db.key_type(key)? {
                Some(t) => format!("{:?}", t).to_lowercase(),
                None => "none".to_string(),
            };
            Ok(LuaValue::Status(type_str))
        }
        "TTL" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let ttl = db.ttl(key)?;
            Ok(LuaValue::Integer(ttl))
        }
        "EXPIRE" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let seconds: i64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            let result = db.expire(key, seconds)?;
            Ok(LuaValue::Integer(if result { 1 } else { 0 }))
        }

        // === Additional String Commands ===
        "MGET" => {
            let keys: Vec<&str> = args
                .iter()
                .filter_map(|a| std::str::from_utf8(a).ok())
                .collect();
            let values = db.mget(&keys);
            Ok(LuaValue::Array(
                values
                    .into_iter()
                    .map(|v| match v {
                        Some(data) => LuaValue::Bulk(data),
                        None => LuaValue::Nil,
                    })
                    .collect(),
            ))
        }
        "MSET" => {
            if args.len() < 2 || args.len() % 2 != 0 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let mut pairs: Vec<(&str, &[u8])> = Vec::new();
            let mut i = 0;
            while i + 1 < args.len() {
                let key = std::str::from_utf8(&args[i]).map_err(|_| KvError::InvalidData)?;
                pairs.push((key, &args[i + 1]));
                i += 2;
            }
            db.mset(&pairs)?;
            Ok(LuaValue::Status("OK".to_string()))
        }
        "APPEND" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let len = db.append(key, &args[1])?;
            Ok(LuaValue::Integer(len))
        }
        "STRLEN" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let len = db.strlen(key)?;
            Ok(LuaValue::Integer(len))
        }
        "DECRBY" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let delta: i64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            let value = db.decrby(key, delta)?;
            Ok(LuaValue::Integer(value))
        }
        "GETRANGE" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let start: i64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            let end: i64 = std::str::from_utf8(&args[2])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            let data = db.getrange(key, start, end)?;
            Ok(LuaValue::Bulk(data))
        }
        "SETRANGE" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let offset: i64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            let len = db.setrange(key, offset, &args[2])?;
            Ok(LuaValue::Integer(len))
        }
        "SETNX" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let opts = crate::types::SetOptions::new().nx();
            let was_set = db.set_opts(key, &args[1], opts)?;
            Ok(LuaValue::Integer(if was_set { 1 } else { 0 }))
        }
        "INCRBYFLOAT" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let increment: f64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotFloat)?;
            let result = db.incrbyfloat(key, increment)?;
            Ok(LuaValue::Bulk(result.into_bytes()))
        }
        "SETEX" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let seconds: i64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            db.setex(key, seconds, &args[2])?;
            Ok(LuaValue::Status("OK".to_string()))
        }
        "PSETEX" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let ms: i64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            db.psetex(key, ms, &args[2])?;
            Ok(LuaValue::Status("OK".to_string()))
        }
        "GETDEL" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            match db.getdel(key)? {
                Some(v) => Ok(LuaValue::Bulk(v)),
                None => Ok(LuaValue::Nil),
            }
        }

        // === Additional Hash Commands ===
        "HMGET" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let fields: Vec<&str> = args[1..]
                .iter()
                .filter_map(|a| std::str::from_utf8(a).ok())
                .collect();
            let values = db.hmget(key, &fields)?;
            Ok(LuaValue::Array(
                values
                    .into_iter()
                    .map(|v| match v {
                        Some(data) => LuaValue::Bulk(data),
                        None => LuaValue::Nil,
                    })
                    .collect(),
            ))
        }
        "HDEL" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let fields: Vec<&str> = args[1..]
                .iter()
                .filter_map(|a| std::str::from_utf8(a).ok())
                .collect();
            let count = db.hdel(key, &fields)?;
            Ok(LuaValue::Integer(count))
        }
        "HEXISTS" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let field = std::str::from_utf8(&args[1]).map_err(|_| KvError::InvalidData)?;
            let exists = db.hexists(key, field)?;
            Ok(LuaValue::Integer(if exists { 1 } else { 0 }))
        }
        "HGETALL" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let pairs = db.hgetall(key)?;
            let mut arr = Vec::with_capacity(pairs.len() * 2);
            for (field, value) in pairs {
                arr.push(LuaValue::Bulk(field.into_bytes()));
                arr.push(LuaValue::Bulk(value));
            }
            Ok(LuaValue::Array(arr))
        }
        "HKEYS" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let keys = db.hkeys(key)?;
            Ok(LuaValue::Array(
                keys.into_iter().map(|k| LuaValue::Bulk(k.into_bytes())).collect(),
            ))
        }
        "HVALS" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let vals = db.hvals(key)?;
            Ok(LuaValue::Array(vals.into_iter().map(LuaValue::Bulk).collect()))
        }
        "HLEN" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let len = db.hlen(key)?;
            Ok(LuaValue::Integer(len))
        }
        "HINCRBY" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let field = std::str::from_utf8(&args[1]).map_err(|_| KvError::InvalidData)?;
            let increment: i64 = std::str::from_utf8(&args[2])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            let value = db.hincrby(key, field, increment)?;
            Ok(LuaValue::Integer(value))
        }
        "HINCRBYFLOAT" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let field = std::str::from_utf8(&args[1]).map_err(|_| KvError::InvalidData)?;
            let increment: f64 = std::str::from_utf8(&args[2])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotFloat)?;
            let result = db.hincrbyfloat(key, field, increment)?;
            Ok(LuaValue::Bulk(result.into_bytes()))
        }
        "HSETNX" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let field = std::str::from_utf8(&args[1]).map_err(|_| KvError::InvalidData)?;
            let was_set = db.hsetnx(key, field, &args[2])?;
            Ok(LuaValue::Integer(if was_set { 1 } else { 0 }))
        }

        // === Additional List Commands ===
        "LRANGE" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let start: i64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            let stop: i64 = std::str::from_utf8(&args[2])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            let values = db.lrange(key, start, stop)?;
            Ok(LuaValue::Array(values.into_iter().map(LuaValue::Bulk).collect()))
        }
        "LLEN" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let len = db.llen(key)?;
            Ok(LuaValue::Integer(len))
        }
        "LINDEX" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let index: i64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            match db.lindex(key, index)? {
                Some(v) => Ok(LuaValue::Bulk(v)),
                None => Ok(LuaValue::Nil),
            }
        }
        "LSET" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let index: i64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            db.lset(key, index, &args[2])?;
            Ok(LuaValue::Status("OK".to_string()))
        }
        "LTRIM" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let start: i64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            let stop: i64 = std::str::from_utf8(&args[2])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            db.ltrim(key, start, stop)?;
            Ok(LuaValue::Status("OK".to_string()))
        }
        "LREM" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let count: i64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            let removed = db.lrem(key, count, &args[2])?;
            Ok(LuaValue::Integer(removed))
        }
        "LINSERT" => {
            if args.len() < 4 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let position = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .to_uppercase();
            let before = match position.as_str() {
                "BEFORE" => true,
                "AFTER" => false,
                _ => return Err(KvError::SyntaxError),
            };
            let len = db.linsert(key, before, &args[2], &args[3])?;
            Ok(LuaValue::Integer(len))
        }
        "LPUSHX" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let values: Vec<&[u8]> = args[1..].iter().map(|v| v.as_slice()).collect();
            let len = db.lpushx(key, &values)?;
            Ok(LuaValue::Integer(len))
        }
        "RPUSHX" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let values: Vec<&[u8]> = args[1..].iter().map(|v| v.as_slice()).collect();
            let len = db.rpushx(key, &values)?;
            Ok(LuaValue::Integer(len))
        }

        // === Additional Set Commands ===
        "SISMEMBER" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let is_member = db.sismember(key, &args[1])?;
            Ok(LuaValue::Integer(if is_member { 1 } else { 0 }))
        }
        "SCARD" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let count = db.scard(key)?;
            Ok(LuaValue::Integer(count))
        }
        "SINTER" => {
            let keys: Vec<&str> = args
                .iter()
                .filter_map(|a| std::str::from_utf8(a).ok())
                .collect();
            if keys.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let members = db.sinter(&keys)?;
            Ok(LuaValue::Array(members.into_iter().map(LuaValue::Bulk).collect()))
        }
        "SUNION" => {
            let keys: Vec<&str> = args
                .iter()
                .filter_map(|a| std::str::from_utf8(a).ok())
                .collect();
            if keys.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let members = db.sunion(&keys)?;
            Ok(LuaValue::Array(members.into_iter().map(LuaValue::Bulk).collect()))
        }
        "SDIFF" => {
            let keys: Vec<&str> = args
                .iter()
                .filter_map(|a| std::str::from_utf8(a).ok())
                .collect();
            if keys.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let members = db.sdiff(&keys)?;
            Ok(LuaValue::Array(members.into_iter().map(LuaValue::Bulk).collect()))
        }
        "SPOP" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let count = if args.len() > 1 {
                Some(
                    std::str::from_utf8(&args[1])
                        .map_err(|_| KvError::InvalidData)?
                        .parse()
                        .map_err(|_| KvError::NotInteger)?,
                )
            } else {
                None
            };
            let members = db.spop(key, count)?;
            if count.is_none() {
                // Single element mode
                match members.into_iter().next() {
                    Some(m) => Ok(LuaValue::Bulk(m)),
                    None => Ok(LuaValue::Nil),
                }
            } else {
                Ok(LuaValue::Array(members.into_iter().map(LuaValue::Bulk).collect()))
            }
        }
        "SRANDMEMBER" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let count = if args.len() > 1 {
                Some(
                    std::str::from_utf8(&args[1])
                        .map_err(|_| KvError::InvalidData)?
                        .parse()
                        .map_err(|_| KvError::NotInteger)?,
                )
            } else {
                None
            };
            let members = db.srandmember(key, count)?;
            if count.is_none() {
                match members.into_iter().next() {
                    Some(m) => Ok(LuaValue::Bulk(m)),
                    None => Ok(LuaValue::Nil),
                }
            } else {
                Ok(LuaValue::Array(members.into_iter().map(LuaValue::Bulk).collect()))
            }
        }
        "SMOVE" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let source = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let dest = std::str::from_utf8(&args[1]).map_err(|_| KvError::InvalidData)?;
            let moved = db.smove(source, dest, &args[2])?;
            Ok(LuaValue::Integer(moved))
        }

        // === Additional Sorted Set Commands ===
        "ZREM" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let members: Vec<&[u8]> = args[1..].iter().map(|v| v.as_slice()).collect();
            let count = db.zrem(key, &members)?;
            Ok(LuaValue::Integer(count))
        }
        "ZRANGE" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let start: i64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            let stop: i64 = std::str::from_utf8(&args[2])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            let with_scores = args.len() > 3
                && std::str::from_utf8(&args[3])
                    .map(|s| s.to_uppercase() == "WITHSCORES")
                    .unwrap_or(false);
            let members = db.zrange(key, start, stop, with_scores)?;
            if with_scores {
                let mut arr = Vec::with_capacity(members.len() * 2);
                for m in members {
                    arr.push(LuaValue::Bulk(m.member));
                    arr.push(LuaValue::Bulk(m.score.to_string().into_bytes()));
                }
                Ok(LuaValue::Array(arr))
            } else {
                Ok(LuaValue::Array(
                    members.into_iter().map(|m| LuaValue::Bulk(m.member)).collect(),
                ))
            }
        }
        "ZREVRANGE" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let start: i64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            let stop: i64 = std::str::from_utf8(&args[2])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            let with_scores = args.len() > 3
                && std::str::from_utf8(&args[3])
                    .map(|s| s.to_uppercase() == "WITHSCORES")
                    .unwrap_or(false);
            let members = db.zrevrange(key, start, stop, with_scores)?;
            if with_scores {
                let mut arr = Vec::with_capacity(members.len() * 2);
                for m in members {
                    arr.push(LuaValue::Bulk(m.member));
                    arr.push(LuaValue::Bulk(m.score.to_string().into_bytes()));
                }
                Ok(LuaValue::Array(arr))
            } else {
                Ok(LuaValue::Array(
                    members.into_iter().map(|m| LuaValue::Bulk(m.member)).collect(),
                ))
            }
        }
        "ZSCORE" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            match db.zscore(key, &args[1])? {
                Some(score) => Ok(LuaValue::Bulk(score.to_string().into_bytes())),
                None => Ok(LuaValue::Nil),
            }
        }
        "ZCARD" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let count = db.zcard(key)?;
            Ok(LuaValue::Integer(count))
        }
        "ZINCRBY" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let increment: f64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotFloat)?;
            let new_score = db.zincrby(key, increment, &args[2])?;
            Ok(LuaValue::Bulk(new_score.to_string().into_bytes()))
        }
        "ZRANK" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            match db.zrank(key, &args[1])? {
                Some(rank) => Ok(LuaValue::Integer(rank)),
                None => Ok(LuaValue::Nil),
            }
        }
        "ZREVRANK" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            match db.zrevrank(key, &args[1])? {
                Some(rank) => Ok(LuaValue::Integer(rank)),
                None => Ok(LuaValue::Nil),
            }
        }
        "ZCOUNT" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let min: f64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotFloat)?;
            let max: f64 = std::str::from_utf8(&args[2])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotFloat)?;
            let count = db.zcount(key, min, max)?;
            Ok(LuaValue::Integer(count))
        }
        "ZRANGEBYSCORE" => {
            if args.len() < 3 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let min: f64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotFloat)?;
            let max: f64 = std::str::from_utf8(&args[2])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotFloat)?;
            let members = db.zrangebyscore(key, min, max, None, None)?;
            Ok(LuaValue::Array(
                members.into_iter().map(|m| LuaValue::Bulk(m.member)).collect(),
            ))
        }

        // === Additional Key/Server Commands ===
        "PTTL" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let pttl = db.pttl(key)?;
            Ok(LuaValue::Integer(pttl))
        }
        "PERSIST" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let removed = db.persist(key)?;
            Ok(LuaValue::Integer(if removed { 1 } else { 0 }))
        }
        "PEXPIRE" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let ms: i64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            let result = db.pexpire(key, ms)?;
            Ok(LuaValue::Integer(if result { 1 } else { 0 }))
        }
        "EXPIREAT" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let unix_seconds: i64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            let result = db.expireat(key, unix_seconds)?;
            Ok(LuaValue::Integer(if result { 1 } else { 0 }))
        }
        "PEXPIREAT" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let unix_ms: i64 = std::str::from_utf8(&args[1])
                .map_err(|_| KvError::InvalidData)?
                .parse()
                .map_err(|_| KvError::NotInteger)?;
            let result = db.pexpireat(key, unix_ms)?;
            Ok(LuaValue::Integer(if result { 1 } else { 0 }))
        }
        "RENAME" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let newkey = std::str::from_utf8(&args[1]).map_err(|_| KvError::InvalidData)?;
            db.rename(key, newkey)?;
            Ok(LuaValue::Status("OK".to_string()))
        }
        "RENAMENX" => {
            if args.len() < 2 {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let key = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let newkey = std::str::from_utf8(&args[1]).map_err(|_| KvError::InvalidData)?;
            let renamed = db.renamenx(key, newkey)?;
            Ok(LuaValue::Integer(if renamed { 1 } else { 0 }))
        }
        "KEYS" => {
            if args.is_empty() {
                return Err(KvError::InvalidArgument("wrong number of arguments".to_string()));
            }
            let pattern = std::str::from_utf8(&args[0]).map_err(|_| KvError::InvalidData)?;
            let keys = db.keys(pattern)?;
            Ok(LuaValue::Array(
                keys.into_iter().map(|k| LuaValue::Bulk(k.into_bytes())).collect(),
            ))
        }
        "DBSIZE" => {
            let size = db.dbsize()?;
            Ok(LuaValue::Integer(size))
        }
        "TIME" => {
            use std::time::{SystemTime, UNIX_EPOCH};
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default();
            let secs = now.as_secs() as i64;
            let micros = now.subsec_micros() as i64;
            Ok(LuaValue::Array(vec![
                LuaValue::Bulk(secs.to_string().into_bytes()),
                LuaValue::Bulk(micros.to_string().into_bytes()),
            ]))
        }

        _ => Err(KvError::InvalidArgument(format!(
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

pub(crate) fn cmd_command() -> RespValue {
    // Minimal implementation for client compatibility
    RespValue::Array(Some(vec![]))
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
    // Parse optional section argument
    let section = if args.is_empty() {
        None
    } else {
        std::str::from_utf8(&args[0]).ok()
    };

    let mut info = String::new();

    // Server section
    if section.is_none() || section == Some("server") {
        info.push_str("# Server\r\n");
        info.push_str("redis_version:7.0.0-redlite\r\n");
        info.push_str("redis_mode:standalone\r\n");
        info.push_str("\r\n");
    }

    // Keyspace section
    if section.is_none() || section == Some("keyspace") {
        info.push_str("# Keyspace\r\n");
        // Show keys count for current database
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
        "GET" => {
            if args.len() < 2 {
                return RespValue::error("wrong number of arguments for 'config get' command");
            }
            let _pattern = match std::str::from_utf8(&args[1]) {
                Ok(p) => p.to_lowercase(),
                Err(_) => return RespValue::error("invalid pattern"),
            };

            // No eviction-related config settings (eviction removed in favor of hooks)
            RespValue::Array(Some(Vec::new()))
        }
        "SET" => {
            if args.len() < 3 {
                return RespValue::error("wrong number of arguments for 'config set' command");
            }
            let key = match std::str::from_utf8(&args[1]) {
                Ok(k) => k.to_lowercase(),
                Err(_) => return RespValue::error("invalid key"),
            };
            let value = match std::str::from_utf8(&args[2]) {
                Ok(v) => v,
                Err(_) => return RespValue::error("invalid value"),
            };

            // Eviction-related config settings removed (eviction replaced with hooks)
            let _ = (key, value); // Suppress unused warnings
            RespValue::error("CONFIG SET not supported (eviction removed in favor of hooks)")
        }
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

/// FLUSHALL — Flush all databases (same as FLUSHDB for single-db context)
pub(crate) fn cmd_flushall(db: &Db) -> RespValue {
    match db.flushdb() {
        Ok(()) => RespValue::ok(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// RANDOMKEY — Return a random key from the current database
pub(crate) fn cmd_randomkey(db: &Db) -> RespValue {
    match db.keys("*") {
        Ok(keys) if keys.is_empty() => RespValue::null(),
        Ok(keys) => {
            use std::collections::hash_map::DefaultHasher;
            use std::hash::{Hash, Hasher};
            let mut hasher = DefaultHasher::new();
            std::time::SystemTime::now().hash(&mut hasher);
            let idx = (hasher.finish() as usize) % keys.len();
            RespValue::BulkString(Some(keys[idx].clone().into_bytes()))
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// TOUCH key [key ...] — Alters last access time of keys
pub(crate) fn cmd_touch(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'touch' command");
    }

    let keys: Vec<&str> = args.iter().filter_map(|a| std::str::from_utf8(a).ok()).collect();
    match db.exists(&keys) {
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

