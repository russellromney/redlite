//! String operations

use crate::db::Db;
use crate::error::KvError;
use crate::resp::RespValue;
use crate::types::{ExpireCondition, GetExOption};

// --- String operations ---

pub(crate) fn cmd_incr(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'incr' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.incr(key) {
        Ok(val) => RespValue::Integer(val),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_decr(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'decr' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.decr(key) {
        Ok(val) => RespValue::Integer(val),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_incrby(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'incrby' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let increment: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(i) => i,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    match db.incrby(key, increment) {
        Ok(val) => RespValue::Integer(val),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_decrby(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'decrby' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let decrement: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(i) => i,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    match db.decrby(key, decrement) {
        Ok(val) => RespValue::Integer(val),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_incrbyfloat(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'incrbyfloat' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let increment: f64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(f) => f,
        None => return RespValue::error("value is not a valid float"),
    };

    match db.incrbyfloat(key, increment) {
        Ok(val) => {
            if let Ok(f) = val.parse::<f64>() {
                RespValue::Double(f)
            } else {
                RespValue::BulkString(Some(val.into_bytes()))
            }
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_mget(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'mget' command");
    }

    let keys: Vec<&str> = args
        .iter()
        .filter_map(|k| std::str::from_utf8(k).ok())
        .collect();

    if keys.len() != args.len() {
        return RespValue::error("invalid key");
    }

    let values = db.mget(&keys);
    let resp_values: Vec<RespValue> = values
        .into_iter()
        .map(|v| match v {
            Some(bytes) => RespValue::BulkString(Some(bytes)),
            None => RespValue::null(),
        })
        .collect();

    RespValue::Array(Some(resp_values))
}

pub(crate) fn cmd_mset(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 || args.len() % 2 != 0 {
        return RespValue::error("wrong number of arguments for 'mset' command");
    }

    let mut pairs: Vec<(&str, &[u8])> = Vec::new();
    for i in (0..args.len()).step_by(2) {
        let key = match std::str::from_utf8(&args[i]) {
            Ok(k) => k,
            Err(_) => return RespValue::error("invalid key"),
        };
        pairs.push((key, &args[i + 1]));
    }

    match db.mset(&pairs) {
        Ok(()) => RespValue::ok(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_append(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'append' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.append(key, &args[1]) {
        Ok(len) => RespValue::Integer(len),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_strlen(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'strlen' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.strlen(key) {
        Ok(len) => RespValue::Integer(len),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_getrange(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'getrange' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let start: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(i) => i,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    let end: i64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(i) => i,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    match db.getrange(key, start, end) {
        Ok(bytes) => RespValue::BulkString(Some(bytes)),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_setrange(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'setrange' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let offset: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(i) => i,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    match db.setrange(key, offset, &args[2]) {
        Ok(len) => RespValue::Integer(len),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_getex(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'getex' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    // Parse options
    let mut option: Option<GetExOption> = None;
    let mut i = 1;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "EX" => {
                if i + 1 >= args.len() {
                    return RespValue::error("syntax error");
                }
                i += 1;
                let seconds: i64 = match std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse().ok())
                {
                    Some(s) => s,
                    None => return RespValue::error("value is not an integer or out of range"),
                };
                option = Some(GetExOption::Ex(seconds));
            }
            "PX" => {
                if i + 1 >= args.len() {
                    return RespValue::error("syntax error");
                }
                i += 1;
                let ms: i64 = match std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse().ok())
                {
                    Some(s) => s,
                    None => return RespValue::error("value is not an integer or out of range"),
                };
                option = Some(GetExOption::Px(ms));
            }
            "EXAT" => {
                if i + 1 >= args.len() {
                    return RespValue::error("syntax error");
                }
                i += 1;
                let ts: i64 = match std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse().ok())
                {
                    Some(s) => s,
                    None => return RespValue::error("value is not an integer or out of range"),
                };
                option = Some(GetExOption::ExAt(ts));
            }
            "PXAT" => {
                if i + 1 >= args.len() {
                    return RespValue::error("syntax error");
                }
                i += 1;
                let ts: i64 = match std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse().ok())
                {
                    Some(s) => s,
                    None => return RespValue::error("value is not an integer or out of range"),
                };
                option = Some(GetExOption::PxAt(ts));
            }
            "PERSIST" => {
                option = Some(GetExOption::Persist);
            }
            _ => return RespValue::error("syntax error"),
        }
        i += 1;
    }

    match db.getex(key, option) {
        Ok(Some(value)) => RespValue::BulkString(Some(value)),
        Ok(None) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_getdel(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'getdel' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.getdel(key) {
        Ok(Some(value)) => RespValue::BulkString(Some(value)),
        Ok(None) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_setex(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'setex' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let seconds: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(s) => s,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    match db.setex(key, seconds, &args[2]) {
        Ok(()) => RespValue::ok(),
        Err(KvError::InvalidExpireTime) => {
            RespValue::error("invalid expire time in 'setex' command")
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_psetex(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'psetex' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let milliseconds: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(s) => s,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    match db.psetex(key, milliseconds, &args[2]) {
        Ok(()) => RespValue::ok(),
        Err(KvError::InvalidExpireTime) => {
            RespValue::error("invalid expire time in 'psetex' command")
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_persist(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'persist' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.persist(key) {
        Ok(true) => RespValue::Integer(1),
        Ok(false) => RespValue::Integer(0),
        Err(e) => RespValue::error(e.to_string()),
    }
}

fn parse_expire_flag(args: &[Vec<u8>], idx: usize) -> Result<ExpireCondition, RespValue> {
    if idx >= args.len() {
        return Ok(ExpireCondition::None);
    }
    let flag = String::from_utf8_lossy(&args[idx]).to_uppercase();
    match flag.as_str() {
        "NX" => Ok(ExpireCondition::NX),
        "XX" => Ok(ExpireCondition::XX),
        "GT" => Ok(ExpireCondition::GT),
        "LT" => Ok(ExpireCondition::LT),
        _ => Err(RespValue::error("unsupported option")),
    }
}

pub(crate) fn cmd_pexpire(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 || args.len() > 3 {
        return RespValue::error("wrong number of arguments for 'pexpire' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let milliseconds: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(s) => s,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    let condition = match parse_expire_flag(args, 2) {
        Ok(c) => c,
        Err(e) => return e,
    };

    match db.pexpire_with_condition(key, milliseconds, condition) {
        Ok(true) => RespValue::Integer(1),
        Ok(false) => RespValue::Integer(0),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_expireat(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 || args.len() > 3 {
        return RespValue::error("wrong number of arguments for 'expireat' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let unix_seconds: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(s) => s,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    let condition = match parse_expire_flag(args, 2) {
        Ok(c) => c,
        Err(e) => return e,
    };

    match db.expireat_with_condition(key, unix_seconds, condition) {
        Ok(true) => RespValue::Integer(1),
        Ok(false) => RespValue::Integer(0),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_pexpireat(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 || args.len() > 3 {
        return RespValue::error("wrong number of arguments for 'pexpireat' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let unix_ms: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(s) => s,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    let condition = match parse_expire_flag(args, 2) {
        Ok(c) => c,
        Err(e) => return e,
    };

    match db.pexpireat_with_condition(key, unix_ms, condition) {
        Ok(true) => RespValue::Integer(1),
        Ok(false) => RespValue::Integer(0),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_rename(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'rename' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let newkey = match std::str::from_utf8(&args[1]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.rename(key, newkey) {
        Ok(()) => RespValue::ok(),
        Err(KvError::NoSuchKey) => RespValue::error("no such key"),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_renamenx(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'renamenx' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let newkey = match std::str::from_utf8(&args[1]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.renamenx(key, newkey) {
        Ok(true) => RespValue::Integer(1),
        Ok(false) => RespValue::Integer(0),
        Err(KvError::NoSuchKey) => RespValue::error("no such key"),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// SETNX key value — Set key only if it doesn't exist (deprecated, use SET NX)
pub(crate) fn cmd_setnx(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'setnx' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let opts = crate::types::SetOptions {
        ttl: None,
        expire_at_ms: None,
        nx: true,
        xx: false,
        get: false,
        keepttl: false,
    };

    match db.set_opts(key, &args[1], opts) {
        Ok((true, _)) => RespValue::Integer(1),
        Ok((false, _)) => RespValue::Integer(0),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// GETSET key value — Set key and return old value (deprecated, use SET GET)
pub(crate) fn cmd_getset(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'getset' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    // Atomically get old value and set new value
    let opts = crate::types::SetOptions {
        get: true,
        ..Default::default()
    };

    match db.set_opts(key, &args[1], opts) {
        Ok((_, old_value)) => match old_value {
            Some(v) => RespValue::BulkString(Some(v)),
            None => RespValue::null(),
        },
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// MSETNX key value [key value ...] — Set multiple keys only if none exist (atomic)
pub(crate) fn cmd_msetnx(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 || args.len() % 2 != 0 {
        return RespValue::error("wrong number of arguments for 'msetnx' command");
    }

    let pairs: Vec<(&str, &[u8])> = args.chunks(2)
        .filter_map(|chunk| {
            let key = std::str::from_utf8(&chunk[0]).ok()?;
            Some((key, chunk[1].as_slice()))
        })
        .collect();

    if pairs.len() != args.len() / 2 {
        return RespValue::error("invalid key");
    }

    match db.msetnx(&pairs) {
        Ok(true) => RespValue::Integer(1),
        Ok(false) => RespValue::Integer(0),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// SUBSTR key start end — Alias for GETRANGE (deprecated)
pub(crate) fn cmd_substr(db: &Db, args: &[Vec<u8>]) -> RespValue {
    super::string_ops::cmd_getrange(db, args)
}

