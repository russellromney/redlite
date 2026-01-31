//! Bloom filter command handlers

use crate::db::Db;
use crate::resp::RespValue;

pub(crate) fn cmd_bf_reserve(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // BF.RESERVE key error_rate capacity [EXPANSION n] [NONSCALING]
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'bf.reserve' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let error_rate: f64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(v) => v,
        None => return RespValue::error("bad error rate"),
    };

    let capacity: i64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(v) => v,
        None => return RespValue::error("bad capacity"),
    };

    let mut expansion: Option<u32> = None;
    let mut nonscaling = false;
    let mut i = 3;
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s,
            Err(_) => return RespValue::error("invalid option"),
        };
        if opt.eq_ignore_ascii_case("EXPANSION") {
            i += 1;
            expansion = match args.get(i).and_then(|a| std::str::from_utf8(a).ok()).and_then(|s| s.parse().ok()) {
                Some(v) => Some(v),
                None => return RespValue::error("bad expansion value"),
            };
        } else if opt.eq_ignore_ascii_case("NONSCALING") {
            nonscaling = true;
        }
        i += 1;
    }

    match db.bf_reserve(key, error_rate, capacity, expansion, nonscaling) {
        Ok(()) => RespValue::ok(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_bf_add(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // BF.ADD key item
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'bf.add' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.bf_add(key, &args[1]) {
        Ok(added) => RespValue::Integer(if added { 1 } else { 0 }),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_bf_exists(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // BF.EXISTS key item
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'bf.exists' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.bf_exists(key, &args[1]) {
        Ok(exists) => RespValue::Integer(if exists { 1 } else { 0 }),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_bf_madd(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // BF.MADD key item [item ...]
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'bf.madd' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let items: Vec<&[u8]> = args[1..].iter().map(|a| a.as_slice()).collect();

    match db.bf_madd(key, &items) {
        Ok(results) => {
            let resp: Vec<RespValue> = results
                .into_iter()
                .map(|r| match r {
                    Some(added) => RespValue::Integer(if added { 1 } else { 0 }),
                    None => RespValue::error("non-scaling filter is full"),
                })
                .collect();
            RespValue::Array(Some(resp))
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_bf_mexists(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // BF.MEXISTS key item [item ...]
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'bf.mexists' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let items: Vec<&[u8]> = args[1..].iter().map(|a| a.as_slice()).collect();

    match db.bf_mexists(key, &items) {
        Ok(results) => {
            let resp: Vec<RespValue> = results
                .into_iter()
                .map(|exists| RespValue::Integer(if exists { 1 } else { 0 }))
                .collect();
            RespValue::Array(Some(resp))
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_bf_info(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // BF.INFO key
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'bf.info' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.bf_info(key) {
        Ok(Some(info)) => {
            let resp = vec![
                RespValue::BulkString(Some(b"Capacity".to_vec())),
                RespValue::Integer(info.capacity),
                RespValue::BulkString(Some(b"Size".to_vec())),
                RespValue::Integer(info.size),
                RespValue::BulkString(Some(b"Number of filters".to_vec())),
                RespValue::Integer(info.num_filters),
                RespValue::BulkString(Some(b"Number of items inserted".to_vec())),
                RespValue::Integer(info.items_added),
                RespValue::BulkString(Some(b"Number of hash functions".to_vec())),
                RespValue::Integer(info.num_hashes),
                RespValue::BulkString(Some(b"Expansion rate".to_vec())),
                RespValue::Integer(info.expansion as i64),
            ];
            RespValue::Array(Some(resp))
        }
        Ok(None) => RespValue::error("not found"),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_bf_card(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // BF.CARD key
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'bf.card' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.bf_card(key) {
        Ok(count) => RespValue::Integer(count),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_pfadd(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // PFADD key [element [element ...]]
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'pfadd' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let elements: Vec<&[u8]> = args[1..].iter().map(|a| a.as_slice()).collect();

    match db.pfadd(key, &elements) {
        Ok(changed) => RespValue::Integer(if changed { 1 } else { 0 }),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_pfcount(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // PFCOUNT key [key ...]
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'pfcount' command");
    }

    let keys: Vec<&str> = match args.iter().map(|a| std::str::from_utf8(a)).collect::<std::result::Result<Vec<_>, _>>() {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.pfcount(&keys) {
        Ok(count) => RespValue::Integer(count),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_pfmerge(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // PFMERGE destkey sourcekey [sourcekey ...]
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'pfmerge' command");
    }

    let dest = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let sources: Vec<&str> = match args[1..].iter().map(|a| std::str::from_utf8(a)).collect::<std::result::Result<Vec<_>, _>>() {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.pfmerge(dest, &sources) {
        Ok(()) => RespValue::ok(),
        Err(e) => RespValue::error(e.to_string()),
    }
}
