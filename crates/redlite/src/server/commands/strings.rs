//! String get/set commands

use crate::db::Db;
use crate::error::KvError;
use crate::resp::RespValue;

// --- String commands ---

pub(crate) fn cmd_get(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'get' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.get(key) {
        Ok(value) => value.into(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_set(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'set' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let value = &args[1];

    // Parse options (EX, PX, EXAT, PXAT, NX, XX, GET, KEEPTTL)
    let mut ttl = None;
    let mut expire_at_ms = None;
    let mut nx = false;
    let mut xx = false;
    let mut get = false;
    let mut keepttl = false;
    let mut i = 2;

    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "EX" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                match std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                {
                    Some(secs) if secs > 0 => ttl = Some(std::time::Duration::from_secs(secs as u64)),
                    Some(_) => return RespValue::error("invalid expire time in 'set' command"),
                    None => return RespValue::error("value is not an integer or out of range"),
                }
            }
            "PX" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                match std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                {
                    Some(ms) if ms > 0 => ttl = Some(std::time::Duration::from_millis(ms as u64)),
                    Some(_) => return RespValue::error("invalid expire time in 'set' command"),
                    None => return RespValue::error("value is not an integer or out of range"),
                }
            }
            "EXAT" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                match std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                {
                    Some(ts) if ts > 0 => expire_at_ms = Some(ts * 1000),
                    Some(_) => return RespValue::error("invalid expire time in 'set' command"),
                    None => return RespValue::error("value is not an integer or out of range"),
                }
            }
            "PXAT" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                match std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                {
                    Some(ts) if ts > 0 => expire_at_ms = Some(ts),
                    Some(_) => return RespValue::error("invalid expire time in 'set' command"),
                    None => return RespValue::error("value is not an integer or out of range"),
                }
            }
            "NX" => nx = true,
            "XX" => xx = true,
            "GET" => get = true,
            "KEEPTTL" => keepttl = true,
            _ => return RespValue::error("syntax error"),
        }
        i += 1;
    }

    // NX and XX are mutually exclusive
    if nx && xx {
        return RespValue::error("XX and NX options at the same time are not compatible");
    }

    // GET option: fetch old value before overwriting
    let old_value = if get {
        match db.get(key) {
            Ok(v) => v,
            Err(KvError::WrongType) => return RespValue::wrong_type(),
            Err(_) => None,
        }
    } else {
        None
    };

    let opts = crate::types::SetOptions {
        ttl,
        expire_at_ms,
        nx,
        xx,
        get,
        keepttl,
    };

    match db.set_opts(key, value, opts) {
        Ok(true) => {
            if get {
                // Return old value (or nil if didn't exist)
                match old_value {
                    Some(v) => RespValue::BulkString(Some(v)),
                    None => RespValue::null(),
                }
            } else {
                RespValue::ok()
            }
        }
        Ok(false) => RespValue::null(), // NX/XX condition not met
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_del(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'del' command");
    }

    let keys: Vec<&str> = args
        .iter()
        .filter_map(|k| std::str::from_utf8(k).ok())
        .collect();

    if keys.len() != args.len() {
        return RespValue::error("invalid key");
    }

    match db.del(&keys) {
        Ok(count) => RespValue::Integer(count),
        Err(e) => RespValue::error(e.to_string()),
    }
}

