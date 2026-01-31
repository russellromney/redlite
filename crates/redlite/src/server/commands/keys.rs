//! Key commands

use crate::db::Db;
use crate::error::KvError;
use crate::resp::RespValue;
use crate::types::ExpireCondition;

// --- Key commands ---

pub(crate) fn cmd_type(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'type' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.key_type(key) {
        Ok(Some(kt)) => RespValue::SimpleString(kt.as_str().to_string()),
        Ok(None) => RespValue::SimpleString("none".to_string()),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_ttl(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'ttl' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.ttl(key) {
        Ok(ttl) => RespValue::Integer(ttl),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_pttl(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'pttl' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.pttl(key) {
        Ok(pttl) => RespValue::Integer(pttl),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_exists(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'exists' command");
    }

    let keys: Vec<&str> = args
        .iter()
        .filter_map(|k| std::str::from_utf8(k).ok())
        .collect();

    if keys.len() != args.len() {
        return RespValue::error("invalid key");
    }

    match db.exists(&keys) {
        Ok(count) => RespValue::Integer(count),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// Parse optional NX/XX/GT/LT flag from args at given index
fn parse_expire_condition(args: &[Vec<u8>], idx: usize) -> Result<ExpireCondition, RespValue> {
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

pub(crate) fn cmd_expire(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 || args.len() > 3 {
        return RespValue::error("wrong number of arguments for 'expire' command");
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

    let condition = match parse_expire_condition(args, 2) {
        Ok(c) => c,
        Err(e) => return e,
    };

    match db.expire_with_condition(key, seconds, condition) {
        Ok(true) => RespValue::Integer(1),
        Ok(false) => RespValue::Integer(0),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_keys(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'keys' command");
    }

    let pattern = match std::str::from_utf8(&args[0]) {
        Ok(p) => p,
        Err(_) => return RespValue::error("invalid pattern"),
    };

    match db.keys(pattern) {
        Ok(keys) => {
            let values: Vec<RespValue> = keys
                .into_iter()
                .map(|k| RespValue::BulkString(Some(k.into_bytes())))
                .collect();
            RespValue::Array(Some(values))
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_scan(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'scan' command");
    }

    // Parse cursor as string (keyset pagination uses base64-encoded cursors)
    let cursor = match std::str::from_utf8(&args[0]) {
        Ok(c) => c,
        Err(_) => return RespValue::error("invalid cursor"),
    };

    // Parse optional MATCH, COUNT, and TYPE arguments
    let mut pattern: Option<&str> = None;
    let mut count: usize = 10; // Default count
    let mut key_type: Option<&str> = None;
    let mut i = 1;

    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "MATCH" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                match std::str::from_utf8(&args[i]) {
                    Ok(p) => pattern = Some(p),
                    Err(_) => return RespValue::error("invalid pattern"),
                }
            }
            "COUNT" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                match std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse().ok())
                {
                    Some(c) => count = c,
                    None => return RespValue::error("value is not an integer or out of range"),
                }
            }
            "TYPE" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                match std::str::from_utf8(&args[i]) {
                    Ok(t) => key_type = Some(t),
                    Err(_) => return RespValue::error("invalid type"),
                }
            }
            _ => return RespValue::error("syntax error"),
        }
        i += 1;
    }

    match db.scan(cursor, pattern, count, key_type) {
        Ok((next_cursor, keys)) => {
            let keys_array: Vec<RespValue> = keys
                .into_iter()
                .map(|k| RespValue::BulkString(Some(k.into_bytes())))
                .collect();
            RespValue::Array(Some(vec![
                RespValue::BulkString(Some(next_cursor.into_bytes())),
                RespValue::Array(Some(keys_array)),
            ]))
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_hscan(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'hscan' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    // Parse cursor as string (keyset pagination uses base64-encoded cursors)
    let cursor = match std::str::from_utf8(&args[1]) {
        Ok(c) => c,
        Err(_) => return RespValue::error("invalid cursor"),
    };

    let mut pattern: Option<&str> = None;
    let mut count: usize = 10;
    let mut i = 2;

    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "MATCH" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                match std::str::from_utf8(&args[i]) {
                    Ok(p) => pattern = Some(p),
                    Err(_) => return RespValue::error("invalid pattern"),
                }
            }
            "COUNT" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                match std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse().ok())
                {
                    Some(c) => count = c,
                    None => return RespValue::error("value is not an integer or out of range"),
                }
            }
            _ => return RespValue::error("syntax error"),
        }
        i += 1;
    }

    match db.hscan(key, cursor, pattern, count) {
        Ok((next_cursor, pairs)) => {
            // Flatten field-value pairs: [field1, val1, field2, val2, ...]
            let mut items: Vec<RespValue> = Vec::with_capacity(pairs.len() * 2);
            for (field, value) in pairs {
                items.push(RespValue::BulkString(Some(field.into_bytes())));
                items.push(RespValue::BulkString(Some(value)));
            }
            RespValue::Array(Some(vec![
                RespValue::BulkString(Some(next_cursor.into_bytes())),
                RespValue::Array(Some(items)),
            ]))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_sscan(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'sscan' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    // Parse cursor as string (keyset pagination uses base64-encoded cursors)
    let cursor = match std::str::from_utf8(&args[1]) {
        Ok(c) => c,
        Err(_) => return RespValue::error("invalid cursor"),
    };

    let mut pattern: Option<&str> = None;
    let mut count: usize = 10;
    let mut i = 2;

    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "MATCH" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                match std::str::from_utf8(&args[i]) {
                    Ok(p) => pattern = Some(p),
                    Err(_) => return RespValue::error("invalid pattern"),
                }
            }
            "COUNT" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                match std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse().ok())
                {
                    Some(c) => count = c,
                    None => return RespValue::error("value is not an integer or out of range"),
                }
            }
            _ => return RespValue::error("syntax error"),
        }
        i += 1;
    }

    match db.sscan(key, cursor, pattern, count) {
        Ok((next_cursor, members)) => {
            let items: Vec<RespValue> = members
                .into_iter()
                .map(|m| RespValue::BulkString(Some(m)))
                .collect();
            RespValue::Array(Some(vec![
                RespValue::BulkString(Some(next_cursor.into_bytes())),
                RespValue::Array(Some(items)),
            ]))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zscan(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'zscan' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    // Parse cursor as string (keyset pagination uses base64-encoded cursors)
    let cursor = match std::str::from_utf8(&args[1]) {
        Ok(c) => c,
        Err(_) => return RespValue::error("invalid cursor"),
    };

    let mut pattern: Option<&str> = None;
    let mut count: usize = 10;
    let mut i = 2;

    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "MATCH" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                match std::str::from_utf8(&args[i]) {
                    Ok(p) => pattern = Some(p),
                    Err(_) => return RespValue::error("invalid pattern"),
                }
            }
            "COUNT" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                match std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse().ok())
                {
                    Some(c) => count = c,
                    None => return RespValue::error("value is not an integer or out of range"),
                }
            }
            _ => return RespValue::error("syntax error"),
        }
        i += 1;
    }

    match db.zscan(key, cursor, pattern, count) {
        Ok((next_cursor, pairs)) => {
            // Flatten member-score pairs: [member1, score1, member2, score2, ...]
            let mut items: Vec<RespValue> = Vec::with_capacity(pairs.len() * 2);
            for (member, score) in pairs {
                items.push(RespValue::BulkString(Some(member)));
                items.push(RespValue::BulkString(Some(score.to_string().into_bytes())));
            }
            RespValue::Array(Some(vec![
                RespValue::BulkString(Some(next_cursor.into_bytes())),
                RespValue::Array(Some(items)),
            ]))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_expiretime(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'expiretime' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.expiretime(key) {
        Ok(t) => RespValue::Integer(t),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_pexpiretime(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'pexpiretime' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.pexpiretime(key) {
        Ok(t) => RespValue::Integer(t),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_copy(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'copy' command");
    }

    let source = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let dest = match std::str::from_utf8(&args[1]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let mut dest_db = None;
    let mut replace = false;
    let mut i = 2;

    while i < args.len() {
        let flag = String::from_utf8_lossy(&args[i]).to_uppercase();
        match flag.as_str() {
            "DB" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                match std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                {
                    Some(d) => dest_db = Some(d as i32),
                    None => return RespValue::error("value is not an integer or out of range"),
                }
            }
            "REPLACE" => replace = true,
            _ => return RespValue::error("syntax error"),
        }
        i += 1;
    }

    match db.copy(source, dest, dest_db, replace) {
        Ok(true) => RespValue::Integer(1),
        Ok(false) => RespValue::Integer(0),
        Err(e) => RespValue::error(e.to_string()),
    }
}

