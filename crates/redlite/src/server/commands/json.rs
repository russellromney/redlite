//! JSON command handlers

use crate::db::Db;
use crate::error::KvError;
use crate::resp::RespValue;

// --- Session 51: JSON.* command handlers (RedisJSON-compatible) ---

/// JSON.SET key path value [NX|XX]
pub(crate) fn cmd_json_set(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 || args.len() > 4 {
        return RespValue::error("wrong number of arguments for 'JSON.SET' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let path = match std::str::from_utf8(&args[1]) {
        Ok(p) => p,
        Err(_) => return RespValue::error("invalid path"),
    };

    let value = match std::str::from_utf8(&args[2]) {
        Ok(v) => v,
        Err(_) => return RespValue::error("invalid JSON value"),
    };

    let (nx, xx) = if args.len() == 4 {
        let opt = match std::str::from_utf8(&args[3]) {
            Ok(o) => o.to_uppercase(),
            Err(_) => return RespValue::error("invalid option"),
        };
        match opt.as_str() {
            "NX" => (true, false),
            "XX" => (false, true),
            _ => return RespValue::error("invalid option, expected NX or XX"),
        }
    } else {
        (false, false)
    };

    match db.json_set(key, path, value, nx, xx) {
        Ok(true) => RespValue::ok(),
        Ok(false) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(KvError::SyntaxError) => RespValue::error("ERR invalid JSON"),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.GET key [path [path ...]]
pub(crate) fn cmd_json_get(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'JSON.GET' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let mut paths: Vec<&str> = Vec::with_capacity(args.len() - 1);
    for p in &args[1..] {
        match std::str::from_utf8(p) {
            Ok(s) => paths.push(s),
            Err(_) => return RespValue::error("invalid path"),
        }
    }

    match db.json_get(key, &paths) {
        Ok(Some(value)) => RespValue::from_string(value),
        Ok(None) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.DEL key [path]
pub(crate) fn cmd_json_del(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() || args.len() > 2 {
        return RespValue::error("wrong number of arguments for 'JSON.DEL' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let path = if args.len() == 2 {
        match std::str::from_utf8(&args[1]) {
            Ok(p) => Some(p),
            Err(_) => return RespValue::error("invalid path"),
        }
    } else {
        None
    };

    match db.json_del(key, path) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.TYPE key [path]
pub(crate) fn cmd_json_type(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() || args.len() > 2 {
        return RespValue::error("wrong number of arguments for 'JSON.TYPE' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let path = if args.len() == 2 {
        match std::str::from_utf8(&args[1]) {
            Ok(p) => Some(p),
            Err(_) => return RespValue::error("invalid path"),
        }
    } else {
        None
    };

    match db.json_type(key, path) {
        Ok(Some(type_name)) => RespValue::from_string(type_name),
        Ok(None) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.MGET key [key ...] path
pub(crate) fn cmd_json_mget(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'JSON.MGET' command");
    }

    // Last argument is the path, all others are keys
    // Safety: args.len() >= 2, so last() is guaranteed to succeed
    let Some(last_arg) = args.last() else {
        return RespValue::error("wrong number of arguments for 'JSON.MGET' command");
    };
    let path = match std::str::from_utf8(last_arg) {
        Ok(p) => p,
        Err(_) => return RespValue::error("invalid path"),
    };

    let keys: Vec<&str> = args[..args.len() - 1]
        .iter()
        .filter_map(|k| std::str::from_utf8(k).ok())
        .collect();

    if keys.len() != args.len() - 1 {
        return RespValue::error("invalid key");
    }

    match db.json_mget(&keys, path) {
        Ok(results) => {
            let resp_values: Vec<RespValue> = results
                .into_iter()
                .map(|opt| match opt {
                    Some(s) => RespValue::from_string(s),
                    None => RespValue::null(),
                })
                .collect();
            RespValue::Array(Some(resp_values))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.MSET key path value [key path value ...]
pub(crate) fn cmd_json_mset(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 || args.len() % 3 != 0 {
        return RespValue::error("wrong number of arguments for 'JSON.MSET' command");
    }

    let mut triplets: Vec<(&str, &str, &str)> = Vec::with_capacity(args.len() / 3);

    for chunk in args.chunks(3) {
        let key = match std::str::from_utf8(&chunk[0]) {
            Ok(k) => k,
            Err(_) => return RespValue::error("invalid key"),
        };
        let path = match std::str::from_utf8(&chunk[1]) {
            Ok(p) => p,
            Err(_) => return RespValue::error("invalid path"),
        };
        let value = match std::str::from_utf8(&chunk[2]) {
            Ok(v) => v,
            Err(_) => return RespValue::error("invalid JSON value"),
        };
        triplets.push((key, path, value));
    }

    match db.json_mset(&triplets) {
        Ok(()) => RespValue::ok(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(KvError::SyntaxError) => RespValue::error("ERR invalid JSON"),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.MERGE key path value
pub(crate) fn cmd_json_merge(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'JSON.MERGE' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let path = match std::str::from_utf8(&args[1]) {
        Ok(p) => p,
        Err(_) => return RespValue::error("invalid path"),
    };

    let value = match std::str::from_utf8(&args[2]) {
        Ok(v) => v,
        Err(_) => return RespValue::error("invalid JSON value"),
    };

    match db.json_merge(key, path, value) {
        Ok(_) => RespValue::ok(),
        Err(KvError::NotFound) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(KvError::SyntaxError) => RespValue::error("ERR invalid JSON"),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.CLEAR key [path]
pub(crate) fn cmd_json_clear(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() || args.len() > 2 {
        return RespValue::error("wrong number of arguments for 'JSON.CLEAR' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let path = if args.len() == 2 {
        match std::str::from_utf8(&args[1]) {
            Ok(p) => Some(p),
            Err(_) => return RespValue::error("invalid path"),
        }
    } else {
        None
    };

    match db.json_clear(key, path) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.TOGGLE key path
pub(crate) fn cmd_json_toggle(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'JSON.TOGGLE' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let path = match std::str::from_utf8(&args[1]) {
        Ok(p) => p,
        Err(_) => return RespValue::error("invalid path"),
    };

    match db.json_toggle(key, path) {
        Ok(values) => {
            let resp: Vec<RespValue> = values
                .into_iter()
                .map(|b| RespValue::Integer(if b { 1 } else { 0 }))
                .collect();
            RespValue::Array(Some(resp))
        }
        Err(KvError::NotFound) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.NUMINCRBY key path value
pub(crate) fn cmd_json_numincrby(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'JSON.NUMINCRBY' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let path = match std::str::from_utf8(&args[1]) {
        Ok(p) => p,
        Err(_) => return RespValue::error("invalid path"),
    };

    let increment: f64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return RespValue::error("ERR value is not a number"),
    };

    match db.json_numincrby(key, path, increment) {
        Ok(new_value) => RespValue::from_string(new_value),
        Err(KvError::NotFound) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.STRAPPEND key [path] value
pub(crate) fn cmd_json_strappend(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 || args.len() > 3 {
        return RespValue::error("wrong number of arguments for 'JSON.STRAPPEND' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let (path, value) = if args.len() == 3 {
        let p = match std::str::from_utf8(&args[1]) {
            Ok(p) => Some(p),
            Err(_) => return RespValue::error("invalid path"),
        };
        let v = match std::str::from_utf8(&args[2]) {
            Ok(v) => v,
            Err(_) => return RespValue::error("invalid value"),
        };
        (p, v)
    } else {
        let v = match std::str::from_utf8(&args[1]) {
            Ok(v) => v,
            Err(_) => return RespValue::error("invalid value"),
        };
        (None, v)
    };

    match db.json_strappend(key, path, value) {
        Ok(new_len) => RespValue::Integer(new_len),
        Err(KvError::NotFound) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(KvError::SyntaxError) => RespValue::error("ERR invalid JSON string"),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.STRLEN key [path]
pub(crate) fn cmd_json_strlen(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() || args.len() > 2 {
        return RespValue::error("wrong number of arguments for 'JSON.STRLEN' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let path = if args.len() == 2 {
        match std::str::from_utf8(&args[1]) {
            Ok(p) => Some(p),
            Err(_) => return RespValue::error("invalid path"),
        }
    } else {
        None
    };

    match db.json_strlen(key, path) {
        Ok(Some(len)) => RespValue::Integer(len),
        Ok(None) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.ARRAPPEND key path value [value ...]
pub(crate) fn cmd_json_arrappend(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'JSON.ARRAPPEND' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let path = match std::str::from_utf8(&args[1]) {
        Ok(p) => p,
        Err(_) => return RespValue::error("invalid path"),
    };

    let values: Vec<&str> = args[2..]
        .iter()
        .filter_map(|v| std::str::from_utf8(v).ok())
        .collect();

    if values.len() != args.len() - 2 {
        return RespValue::error("invalid value");
    }

    match db.json_arrappend(key, path, &values) {
        Ok(new_len) => RespValue::Integer(new_len),
        Err(KvError::NotFound) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(KvError::SyntaxError) => RespValue::error("ERR invalid JSON value"),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.ARRINDEX key path value [start [stop]]
pub(crate) fn cmd_json_arrindex(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 || args.len() > 5 {
        return RespValue::error("wrong number of arguments for 'JSON.ARRINDEX' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let path = match std::str::from_utf8(&args[1]) {
        Ok(p) => p,
        Err(_) => return RespValue::error("invalid path"),
    };

    let value = match std::str::from_utf8(&args[2]) {
        Ok(v) => v,
        Err(_) => return RespValue::error("invalid value"),
    };

    let start = if args.len() >= 4 {
        match std::str::from_utf8(&args[3]) {
            Ok(s) => match s.parse::<i64>() {
                Ok(n) => Some(n),
                Err(_) => return RespValue::error("ERR invalid start index"),
            },
            Err(_) => return RespValue::error("ERR invalid start index"),
        }
    } else {
        None
    };

    let stop = if args.len() >= 5 {
        match std::str::from_utf8(&args[4]) {
            Ok(s) => match s.parse::<i64>() {
                Ok(n) => Some(n),
                Err(_) => return RespValue::error("ERR invalid stop index"),
            },
            Err(_) => return RespValue::error("ERR invalid stop index"),
        }
    } else {
        None
    };

    match db.json_arrindex(key, path, value, start, stop) {
        Ok(idx) => RespValue::Integer(idx),
        Err(KvError::NotFound) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(KvError::SyntaxError) => RespValue::error("ERR invalid JSON value"),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.ARRINSERT key path index value [value ...]
pub(crate) fn cmd_json_arrinsert(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 4 {
        return RespValue::error("wrong number of arguments for 'JSON.ARRINSERT' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let path = match std::str::from_utf8(&args[1]) {
        Ok(p) => p,
        Err(_) => return RespValue::error("invalid path"),
    };

    let index = match std::str::from_utf8(&args[2]) {
        Ok(s) => match s.parse::<i64>() {
            Ok(n) => n,
            Err(_) => return RespValue::error("ERR invalid index"),
        },
        Err(_) => return RespValue::error("ERR invalid index"),
    };

    let values: Vec<&str> = args[3..]
        .iter()
        .filter_map(|v| std::str::from_utf8(v).ok())
        .collect();

    if values.len() != args.len() - 3 {
        return RespValue::error("invalid value");
    }

    match db.json_arrinsert(key, path, index, &values) {
        Ok(new_len) => RespValue::Integer(new_len),
        Err(KvError::NotFound) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(KvError::SyntaxError) => RespValue::error("ERR invalid JSON value"),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.ARRLEN key [path]
pub(crate) fn cmd_json_arrlen(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() || args.len() > 2 {
        return RespValue::error("wrong number of arguments for 'JSON.ARRLEN' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let path = if args.len() == 2 {
        match std::str::from_utf8(&args[1]) {
            Ok(p) => Some(p),
            Err(_) => return RespValue::error("invalid path"),
        }
    } else {
        None
    };

    match db.json_arrlen(key, path) {
        Ok(Some(len)) => RespValue::Integer(len),
        Ok(None) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.ARRPOP key [path [index]]
pub(crate) fn cmd_json_arrpop(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() || args.len() > 3 {
        return RespValue::error("wrong number of arguments for 'JSON.ARRPOP' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let path = if args.len() >= 2 {
        match std::str::from_utf8(&args[1]) {
            Ok(p) => Some(p),
            Err(_) => return RespValue::error("invalid path"),
        }
    } else {
        None
    };

    let index = if args.len() >= 3 {
        match std::str::from_utf8(&args[2]) {
            Ok(s) => match s.parse::<i64>() {
                Ok(n) => Some(n),
                Err(_) => return RespValue::error("ERR invalid index"),
            },
            Err(_) => return RespValue::error("ERR invalid index"),
        }
    } else {
        None
    };

    match db.json_arrpop(key, path, index) {
        Ok(Some(val)) => RespValue::from_string(val),
        Ok(None) => RespValue::null(),
        Err(KvError::NotFound) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.ARRTRIM key path start stop
pub(crate) fn cmd_json_arrtrim(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 4 {
        return RespValue::error("wrong number of arguments for 'JSON.ARRTRIM' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let path = match std::str::from_utf8(&args[1]) {
        Ok(p) => p,
        Err(_) => return RespValue::error("invalid path"),
    };

    let start = match std::str::from_utf8(&args[2]) {
        Ok(s) => match s.parse::<i64>() {
            Ok(n) => n,
            Err(_) => return RespValue::error("ERR invalid start index"),
        },
        Err(_) => return RespValue::error("ERR invalid start index"),
    };

    let stop = match std::str::from_utf8(&args[3]) {
        Ok(s) => match s.parse::<i64>() {
            Ok(n) => n,
            Err(_) => return RespValue::error("ERR invalid stop index"),
        },
        Err(_) => return RespValue::error("ERR invalid stop index"),
    };

    match db.json_arrtrim(key, path, start, stop) {
        Ok(new_len) => RespValue::Integer(new_len),
        Err(KvError::NotFound) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.OBJKEYS key [path]
pub(crate) fn cmd_json_objkeys(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() || args.len() > 2 {
        return RespValue::error("wrong number of arguments for 'JSON.OBJKEYS' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let path = if args.len() == 2 {
        match std::str::from_utf8(&args[1]) {
            Ok(p) => Some(p),
            Err(_) => return RespValue::error("invalid path"),
        }
    } else {
        None
    };

    match db.json_objkeys(key, path) {
        Ok(Some(keys)) => {
            let items: Vec<RespValue> = keys
                .into_iter()
                .map(|k| RespValue::from_string(k))
                .collect();
            RespValue::Array(Some(items))
        }
        Ok(None) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.OBJLEN key [path]
pub(crate) fn cmd_json_objlen(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() || args.len() > 2 {
        return RespValue::error("wrong number of arguments for 'JSON.OBJLEN' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let path = if args.len() == 2 {
        match std::str::from_utf8(&args[1]) {
            Ok(p) => Some(p),
            Err(_) => return RespValue::error("invalid path"),
        }
    } else {
        None
    };

    match db.json_objlen(key, path) {
        Ok(Some(len)) => RespValue::Integer(len),
        Ok(None) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.NUMMULTBY key path value
pub(crate) fn cmd_json_nummultby(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'JSON.NUMMULTBY' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let path = match std::str::from_utf8(&args[1]) {
        Ok(p) => p,
        Err(_) => return RespValue::error("invalid path"),
    };

    let multiplier: f64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return RespValue::error("ERR value is not a number"),
    };

    match db.json_nummultby(key, path, multiplier) {
        Ok(new_value) => RespValue::from_string(new_value),
        Err(KvError::NotFound) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// JSON.RESP key [path]
pub(crate) fn cmd_json_resp(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() || args.len() > 2 {
        return RespValue::error("wrong number of arguments for 'JSON.RESP' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let path = args.get(1).and_then(|p| std::str::from_utf8(p).ok());

    match db.json_resp(key, path) {
        Ok(Some(resp)) => resp,
        Ok(None) => RespValue::null(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

