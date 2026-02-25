//! Hash operations

use crate::db::Db;
use crate::error::KvError;
use crate::resp::RespValue;

// --- Hash operations ---

pub(crate) fn cmd_hset(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 || args.len() % 2 == 0 {
        return RespValue::error("wrong number of arguments for 'hset' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let mut pairs: Vec<(&str, &[u8])> = Vec::new();
    for i in (1..args.len()).step_by(2) {
        let field = match std::str::from_utf8(&args[i]) {
            Ok(f) => f,
            Err(_) => return RespValue::error("invalid field"),
        };
        pairs.push((field, &args[i + 1]));
    }

    match db.hset(key, &pairs) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_hget(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'hget' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let field = match std::str::from_utf8(&args[1]) {
        Ok(f) => f,
        Err(_) => return RespValue::error("invalid field"),
    };

    match db.hget(key, field) {
        Ok(value) => value.into(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_hmget(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'hmget' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let fields: Vec<&str> = match args[1..]
        .iter()
        .map(|f| std::str::from_utf8(f))
        .collect::<std::result::Result<Vec<_>, _>>()
    {
        Ok(f) => f,
        Err(_) => return RespValue::error("invalid field"),
    };

    match db.hmget(key, &fields) {
        Ok(values) => {
            let resp_values: Vec<RespValue> = values
                .into_iter()
                .map(|v| match v {
                    Some(bytes) => RespValue::BulkString(Some(bytes)),
                    None => RespValue::null(),
                })
                .collect();
            RespValue::Array(Some(resp_values))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_hgetall(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'hgetall' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.hgetall(key) {
        Ok(pairs) => {
            let map_pairs: Vec<(RespValue, RespValue)> = pairs
                .into_iter()
                .map(|(field, value)| {
                    (
                        RespValue::BulkString(Some(field.into_bytes())),
                        RespValue::BulkString(Some(value)),
                    )
                })
                .collect();
            RespValue::Map(map_pairs)
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_hdel(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'hdel' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let fields: Vec<&str> = match args[1..]
        .iter()
        .map(|f| std::str::from_utf8(f))
        .collect::<std::result::Result<Vec<_>, _>>()
    {
        Ok(f) => f,
        Err(_) => return RespValue::error("invalid field"),
    };

    match db.hdel(key, &fields) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_hexists(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'hexists' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let field = match std::str::from_utf8(&args[1]) {
        Ok(f) => f,
        Err(_) => return RespValue::error("invalid field"),
    };

    match db.hexists(key, field) {
        Ok(true) => RespValue::Integer(1),
        Ok(false) => RespValue::Integer(0),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_hkeys(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'hkeys' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.hkeys(key) {
        Ok(keys) => {
            let resp_values: Vec<RespValue> = keys
                .into_iter()
                .map(|k| RespValue::BulkString(Some(k.into_bytes())))
                .collect();
            RespValue::Array(Some(resp_values))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_hvals(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'hvals' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.hvals(key) {
        Ok(vals) => {
            let resp_values: Vec<RespValue> = vals
                .into_iter()
                .map(|v| RespValue::BulkString(Some(v)))
                .collect();
            RespValue::Array(Some(resp_values))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_hlen(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'hlen' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.hlen(key) {
        Ok(len) => RespValue::Integer(len),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_hincrby(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'hincrby' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let field = match std::str::from_utf8(&args[1]) {
        Ok(f) => f,
        Err(_) => return RespValue::error("invalid field"),
    };

    let increment: i64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(i) => i,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    match db.hincrby(key, field, increment) {
        Ok(val) => RespValue::Integer(val),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_hincrbyfloat(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'hincrbyfloat' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let field = match std::str::from_utf8(&args[1]) {
        Ok(f) => f,
        Err(_) => return RespValue::error("invalid field"),
    };

    let increment: f64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(f) => f,
        None => return RespValue::error("value is not a valid float"),
    };

    match db.hincrbyfloat(key, field, increment) {
        Ok(val) => {
            if let Ok(f) = val.parse::<f64>() {
                RespValue::Double(f)
            } else {
                RespValue::BulkString(Some(val.into_bytes()))
            }
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_hsetnx(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'hsetnx' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let field = match std::str::from_utf8(&args[1]) {
        Ok(f) => f,
        Err(_) => return RespValue::error("invalid field"),
    };

    match db.hsetnx(key, field, &args[2]) {
        Ok(true) => RespValue::Integer(1),
        Ok(false) => RespValue::Integer(0),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_hrandfield(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() || args.len() > 3 {
        return RespValue::error("wrong number of arguments for 'hrandfield' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let count = if args.len() >= 2 {
        match std::str::from_utf8(&args[1]).ok().and_then(|s| s.parse().ok()) {
            Some(c) => Some(c),
            None => return RespValue::error("value is not an integer or out of range"),
        }
    } else {
        None
    };

    let with_values = if args.len() >= 3 {
        let arg = String::from_utf8_lossy(&args[2]).to_uppercase();
        if arg != "WITHVALUES" {
            return RespValue::error("syntax error");
        }
        true
    } else {
        false
    };

    match db.hrandfield(key, count, with_values) {
        Ok(fields) => {
            if count.is_none() {
                // No count: return single bulk string or nil
                if fields.is_empty() {
                    RespValue::BulkString(None)
                } else {
                    RespValue::BulkString(Some(fields[0].0.clone().into_bytes()))
                }
            } else if with_values {
                let mut items = Vec::with_capacity(fields.len() * 2);
                for (field, value) in fields {
                    items.push(RespValue::BulkString(Some(field.into_bytes())));
                    items.push(RespValue::BulkString(value));
                }
                RespValue::Array(Some(items))
            } else {
                let items: Vec<RespValue> = fields
                    .into_iter()
                    .map(|(f, _)| RespValue::BulkString(Some(f.into_bytes())))
                    .collect();
                RespValue::Array(Some(items))
            }
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// HMSET key field value [field value ...] — Deprecated alias for HSET
pub(crate) fn cmd_hmset(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 || (args.len() - 1) % 2 != 0 {
        return RespValue::error("wrong number of arguments for 'hmset' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let pairs: Vec<(&str, &[u8])> = args[1..]
        .chunks(2)
        .filter_map(|chunk| {
            let field = std::str::from_utf8(&chunk[0]).ok()?;
            Some((field, chunk[1].as_slice()))
        })
        .collect();

    if pairs.len() != (args.len() - 1) / 2 {
        return RespValue::error("invalid field name");
    }

    match db.hset(key, &pairs) {
        Ok(_) => RespValue::ok(), // HMSET returns OK, not count (unlike HSET)
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_hstrlen(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'hstrlen' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let field = match std::str::from_utf8(&args[1]) {
        Ok(f) => f,
        Err(_) => return RespValue::error("invalid field"),
    };

    match db.hstrlen(key, field) {
        Ok(len) => RespValue::Integer(len),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

// --- Hash field TTL operations (Redis 7.4+) ---

/// Parse `FIELDS numfields field [field ...]` from args starting at `start_idx`.
fn parse_fields_args<'a>(
    args: &'a [Vec<u8>],
    start_idx: usize,
) -> std::result::Result<Vec<&'a str>, RespValue> {
    if start_idx >= args.len() {
        return Err(RespValue::error("syntax error"));
    }
    let fields_keyword = std::str::from_utf8(&args[start_idx]).unwrap_or("");
    if fields_keyword.to_uppercase() != "FIELDS" {
        return Err(RespValue::error("syntax error"));
    }
    if start_idx + 1 >= args.len() {
        return Err(RespValue::error("syntax error"));
    }
    let numfields: usize = match std::str::from_utf8(&args[start_idx + 1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return Err(RespValue::error("value is not an integer or out of range")),
    };
    if numfields == 0 {
        return Err(RespValue::error(
            "wrong number of arguments",
        ));
    }
    let field_start = start_idx + 2;
    if field_start + numfields > args.len() {
        return Err(RespValue::error(
            "wrong number of arguments",
        ));
    }
    let fields: Vec<&str> = args[field_start..field_start + numfields]
        .iter()
        .map(|f| std::str::from_utf8(f))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| RespValue::error("invalid field"))?;
    Ok(fields)
}

/// Return current time in milliseconds since UNIX epoch.
fn now_ms() -> i64 {
    Db::now_ms()
}

/// HEXPIRE key seconds [NX|XX|GT|LT] FIELDS numfields field [field ...]
pub(crate) fn cmd_hexpire(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 4 {
        return RespValue::error("wrong number of arguments for 'hexpire' command");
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

    if seconds < 0 {
        return RespValue::error("invalid expire time in 'hexpire' command");
    }

    let mut idx = 2;
    let condition = {
        let maybe_cond = std::str::from_utf8(&args[idx]).unwrap_or("").to_uppercase();
        match maybe_cond.as_str() {
            "NX" | "XX" | "GT" | "LT" => {
                idx += 1;
                Some(maybe_cond)
            }
            _ => None,
        }
    };

    let fields = match parse_fields_args(args, idx) {
        Ok(f) => f,
        Err(e) => return e,
    };

    let expire_at_ms = match seconds.checked_mul(1000).and_then(|ms| now_ms().checked_add(ms)) {
        Some(v) => v,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    match db.hexpire_fields(key, &fields, expire_at_ms, condition.as_deref()) {
        Ok(results) => {
            let items: Vec<RespValue> = results.into_iter().map(RespValue::Integer).collect();
            RespValue::Array(Some(items))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// HPEXPIRE key milliseconds [NX|XX|GT|LT] FIELDS numfields field [field ...]
pub(crate) fn cmd_hpexpire(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 4 {
        return RespValue::error("wrong number of arguments for 'hpexpire' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let milliseconds: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(ms) => ms,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    if milliseconds < 0 {
        return RespValue::error("invalid expire time in 'hpexpire' command");
    }

    let mut idx = 2;
    let condition = {
        let maybe_cond = std::str::from_utf8(&args[idx]).unwrap_or("").to_uppercase();
        match maybe_cond.as_str() {
            "NX" | "XX" | "GT" | "LT" => {
                idx += 1;
                Some(maybe_cond)
            }
            _ => None,
        }
    };

    let fields = match parse_fields_args(args, idx) {
        Ok(f) => f,
        Err(e) => return e,
    };

    let expire_at_ms = match now_ms().checked_add(milliseconds) {
        Some(v) => v,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    match db.hexpire_fields(key, &fields, expire_at_ms, condition.as_deref()) {
        Ok(results) => {
            let items: Vec<RespValue> = results.into_iter().map(RespValue::Integer).collect();
            RespValue::Array(Some(items))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// HEXPIREAT key unix-time-seconds [NX|XX|GT|LT] FIELDS numfields field [field ...]
pub(crate) fn cmd_hexpireat(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 4 {
        return RespValue::error("wrong number of arguments for 'hexpireat' command");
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

    if unix_seconds < 0 {
        return RespValue::error("invalid expire time in 'hexpireat' command");
    }

    let mut idx = 2;
    let condition = {
        let maybe_cond = std::str::from_utf8(&args[idx]).unwrap_or("").to_uppercase();
        match maybe_cond.as_str() {
            "NX" | "XX" | "GT" | "LT" => {
                idx += 1;
                Some(maybe_cond)
            }
            _ => None,
        }
    };

    let fields = match parse_fields_args(args, idx) {
        Ok(f) => f,
        Err(e) => return e,
    };

    let expire_at_ms = match unix_seconds.checked_mul(1000) {
        Some(v) => v,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    match db.hexpire_fields(key, &fields, expire_at_ms, condition.as_deref()) {
        Ok(results) => {
            let items: Vec<RespValue> = results.into_iter().map(RespValue::Integer).collect();
            RespValue::Array(Some(items))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// HPEXPIREAT key unix-time-milliseconds [NX|XX|GT|LT] FIELDS numfields field [field ...]
pub(crate) fn cmd_hpexpireat(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 4 {
        return RespValue::error("wrong number of arguments for 'hpexpireat' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let unix_ms: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(ms) => ms,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    if unix_ms < 0 {
        return RespValue::error("invalid expire time in 'hpexpireat' command");
    }

    let mut idx = 2;
    let condition = {
        let maybe_cond = std::str::from_utf8(&args[idx]).unwrap_or("").to_uppercase();
        match maybe_cond.as_str() {
            "NX" | "XX" | "GT" | "LT" => {
                idx += 1;
                Some(maybe_cond)
            }
            _ => None,
        }
    };

    let fields = match parse_fields_args(args, idx) {
        Ok(f) => f,
        Err(e) => return e,
    };

    match db.hexpire_fields(key, &fields, unix_ms, condition.as_deref()) {
        Ok(results) => {
            let items: Vec<RespValue> = results.into_iter().map(RespValue::Integer).collect();
            RespValue::Array(Some(items))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// HTTL key FIELDS numfields field [field ...]
pub(crate) fn cmd_httl(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'httl' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let fields = match parse_fields_args(args, 1) {
        Ok(f) => f,
        Err(e) => return e,
    };

    match db.httl_fields(key, &fields) {
        Ok(results) => {
            let items: Vec<RespValue> = results.into_iter().map(RespValue::Integer).collect();
            RespValue::Array(Some(items))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// HPTTL key FIELDS numfields field [field ...]
pub(crate) fn cmd_hpttl(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'hpttl' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let fields = match parse_fields_args(args, 1) {
        Ok(f) => f,
        Err(e) => return e,
    };

    match db.hpttl_fields(key, &fields) {
        Ok(results) => {
            let items: Vec<RespValue> = results.into_iter().map(RespValue::Integer).collect();
            RespValue::Array(Some(items))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// HEXPIRETIME key FIELDS numfields field [field ...]
pub(crate) fn cmd_hexpiretime(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'hexpiretime' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let fields = match parse_fields_args(args, 1) {
        Ok(f) => f,
        Err(e) => return e,
    };

    match db.hexpiretime_fields(key, &fields) {
        Ok(results) => {
            let items: Vec<RespValue> = results.into_iter().map(RespValue::Integer).collect();
            RespValue::Array(Some(items))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// HPEXPIRETIME key FIELDS numfields field [field ...]
pub(crate) fn cmd_hpexpiretime(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'hpexpiretime' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let fields = match parse_fields_args(args, 1) {
        Ok(f) => f,
        Err(e) => return e,
    };

    match db.hpexpiretime_fields(key, &fields) {
        Ok(results) => {
            let items: Vec<RespValue> = results.into_iter().map(RespValue::Integer).collect();
            RespValue::Array(Some(items))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// HPERSIST key FIELDS numfields field [field ...]
pub(crate) fn cmd_hpersist(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'hpersist' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let fields = match parse_fields_args(args, 1) {
        Ok(f) => f,
        Err(e) => return e,
    };

    match db.hpersist_fields(key, &fields) {
        Ok(results) => {
            let items: Vec<RespValue> = results.into_iter().map(RespValue::Integer).collect();
            RespValue::Array(Some(items))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// HGETDEL key FIELDS numfields field [field ...]
pub(crate) fn cmd_hgetdel(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'hgetdel' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let fields = match parse_fields_args(args, 1) {
        Ok(f) => f,
        Err(e) => return e,
    };

    match db.hgetdel(key, &fields) {
        Ok(values) => {
            let resp_values: Vec<RespValue> = values
                .into_iter()
                .map(|v| match v {
                    Some(bytes) => RespValue::BulkString(Some(bytes)),
                    None => RespValue::null(),
                })
                .collect();
            RespValue::Array(Some(resp_values))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// HGETEX key [EX seconds|PX ms|EXAT ts|PXAT ts_ms|PERSIST] FIELDS numfields field [field ...]
pub(crate) fn cmd_hgetex(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'hgetex' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let mut idx = 1;
    let expire_at_ms: Option<i64>;

    // Check for optional TTL spec
    let maybe_opt = std::str::from_utf8(&args[idx]).unwrap_or("").to_uppercase();
    match maybe_opt.as_str() {
        "EX" => {
            idx += 1;
            if idx >= args.len() {
                return RespValue::error("syntax error");
            }
            let seconds: i64 = match std::str::from_utf8(&args[idx])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(s) => s,
                None => return RespValue::error("value is not an integer or out of range"),
            };
            if seconds <= 0 {
                return RespValue::error("invalid expire time in 'hgetex' command");
            }
            expire_at_ms = match seconds.checked_mul(1000).and_then(|ms| now_ms().checked_add(ms)) {
                Some(v) => Some(v),
                None => return RespValue::error("value is not an integer or out of range"),
            };
            idx += 1;
        }
        "PX" => {
            idx += 1;
            if idx >= args.len() {
                return RespValue::error("syntax error");
            }
            let ms: i64 = match std::str::from_utf8(&args[idx])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(ms) => ms,
                None => return RespValue::error("value is not an integer or out of range"),
            };
            if ms <= 0 {
                return RespValue::error("invalid expire time in 'hgetex' command");
            }
            expire_at_ms = match now_ms().checked_add(ms) {
                Some(v) => Some(v),
                None => return RespValue::error("value is not an integer or out of range"),
            };
            idx += 1;
        }
        "EXAT" => {
            idx += 1;
            if idx >= args.len() {
                return RespValue::error("syntax error");
            }
            let ts: i64 = match std::str::from_utf8(&args[idx])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(ts) => ts,
                None => return RespValue::error("value is not an integer or out of range"),
            };
            if ts <= 0 {
                return RespValue::error("invalid expire time in 'hgetex' command");
            }
            expire_at_ms = match ts.checked_mul(1000) {
                Some(v) => Some(v),
                None => return RespValue::error("value is not an integer or out of range"),
            };
            idx += 1;
        }
        "PXAT" => {
            idx += 1;
            if idx >= args.len() {
                return RespValue::error("syntax error");
            }
            let ts_ms: i64 = match std::str::from_utf8(&args[idx])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(ts) => ts,
                None => return RespValue::error("value is not an integer or out of range"),
            };
            if ts_ms <= 0 {
                return RespValue::error("invalid expire time in 'hgetex' command");
            }
            expire_at_ms = Some(ts_ms);
            idx += 1;
        }
        "PERSIST" => {
            expire_at_ms = Some(0);
            idx += 1;
        }
        _ => {
            // No TTL spec - no change to expiration
            expire_at_ms = None;
        }
    }

    let fields = match parse_fields_args(args, idx) {
        Ok(f) => f,
        Err(e) => return e,
    };

    match db.hgetex(key, &fields, expire_at_ms) {
        Ok(values) => {
            let resp_values: Vec<RespValue> = values
                .into_iter()
                .map(|v| match v {
                    Some(bytes) => RespValue::BulkString(Some(bytes)),
                    None => RespValue::null(),
                })
                .collect();
            RespValue::Array(Some(resp_values))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// HSETEX key [EX seconds|PX ms|EXAT ts|PXAT ts_ms] FIELDS numfields field value [field value ...]
pub(crate) fn cmd_hsetex(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 5 {
        return RespValue::error("wrong number of arguments for 'hsetex' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let mut idx = 1;
    let expire_at_ms: i64;

    // Parse TTL spec (required for HSETEX)
    let ttl_opt = std::str::from_utf8(&args[idx]).unwrap_or("").to_uppercase();
    match ttl_opt.as_str() {
        "EX" => {
            idx += 1;
            if idx >= args.len() {
                return RespValue::error("syntax error");
            }
            let seconds: i64 = match std::str::from_utf8(&args[idx])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(s) => s,
                None => return RespValue::error("value is not an integer or out of range"),
            };
            if seconds <= 0 {
                return RespValue::error("invalid expire time in 'hsetex' command");
            }
            expire_at_ms = match seconds.checked_mul(1000).and_then(|ms| now_ms().checked_add(ms)) {
                Some(v) => v,
                None => return RespValue::error("value is not an integer or out of range"),
            };
            idx += 1;
        }
        "PX" => {
            idx += 1;
            if idx >= args.len() {
                return RespValue::error("syntax error");
            }
            let ms: i64 = match std::str::from_utf8(&args[idx])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(ms) => ms,
                None => return RespValue::error("value is not an integer or out of range"),
            };
            if ms <= 0 {
                return RespValue::error("invalid expire time in 'hsetex' command");
            }
            expire_at_ms = match now_ms().checked_add(ms) {
                Some(v) => v,
                None => return RespValue::error("value is not an integer or out of range"),
            };
            idx += 1;
        }
        "EXAT" => {
            idx += 1;
            if idx >= args.len() {
                return RespValue::error("syntax error");
            }
            let ts: i64 = match std::str::from_utf8(&args[idx])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(ts) => ts,
                None => return RespValue::error("value is not an integer or out of range"),
            };
            if ts <= 0 {
                return RespValue::error("invalid expire time in 'hsetex' command");
            }
            expire_at_ms = match ts.checked_mul(1000) {
                Some(v) => v,
                None => return RespValue::error("value is not an integer or out of range"),
            };
            idx += 1;
        }
        "PXAT" => {
            idx += 1;
            if idx >= args.len() {
                return RespValue::error("syntax error");
            }
            let ts_ms: i64 = match std::str::from_utf8(&args[idx])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(ts) => ts,
                None => return RespValue::error("value is not an integer or out of range"),
            };
            if ts_ms <= 0 {
                return RespValue::error("invalid expire time in 'hsetex' command");
            }
            expire_at_ms = ts_ms;
            idx += 1;
        }
        _ => {
            return RespValue::error("syntax error");
        }
    }

    // Reject past expiration (would create dead fields)
    if expire_at_ms <= now_ms() {
        return RespValue::error("invalid expire time in 'hsetex' command");
    }

    // Parse FIELDS keyword
    if idx >= args.len() {
        return RespValue::error("syntax error");
    }
    let fields_keyword = std::str::from_utf8(&args[idx]).unwrap_or("").to_uppercase();
    if fields_keyword != "FIELDS" {
        return RespValue::error("syntax error");
    }
    idx += 1;

    // Parse numfields
    if idx >= args.len() {
        return RespValue::error("syntax error");
    }
    let numfields: usize = match std::str::from_utf8(&args[idx])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return RespValue::error("value is not an integer or out of range"),
    };
    if numfields == 0 {
        return RespValue::error("wrong number of arguments for 'hsetex' command");
    }
    idx += 1;

    // Parse field value pairs: need exactly numfields * 2 remaining args
    if idx + numfields * 2 > args.len() {
        return RespValue::error("wrong number of arguments for 'hsetex' command");
    }

    let mut pairs: Vec<(&str, &[u8])> = Vec::with_capacity(numfields);
    for _ in 0..numfields {
        let field = match std::str::from_utf8(&args[idx]) {
            Ok(f) => f,
            Err(_) => return RespValue::error("invalid field"),
        };
        let value = &args[idx + 1];
        pairs.push((field, value.as_slice()));
        idx += 2;
    }

    match db.hsetex(key, &pairs, expire_at_ms) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

