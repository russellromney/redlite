//! Vector command handlers

use crate::db::Db;
use crate::resp::RespValue;

// --- Redis 8 Vector command handlers (V* commands, feature-gated) ---

#[cfg(feature = "vectors")]
pub(crate) fn cmd_vadd(db: &Db, args: &[Vec<u8>]) -> RespValue {
    use crate::types::VectorQuantization;

    // VADD key (FP32 blob | VALUES n v1 v2...) element [SETATTR json]
    // Minimum: VADD key VALUES 3 1.0 2.0 3.0 element
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'vadd' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    // Parse vector data and element
    let mut i = 1;
    let mut embedding: Vec<f32> = Vec::new();
    let mut element: Option<&str> = None;
    let mut attributes: Option<&str> = None;

    // Check if it's FP32 blob or VALUES format
    let first_arg = match std::str::from_utf8(&args[i]) {
        Ok(s) => s.to_uppercase(),
        Err(_) => {
            // Binary blob - treat as FP32
            let blob = &args[i];
            if blob.len() % 4 != 0 {
                return RespValue::error("FP32 blob must have length divisible by 4");
            }
            for chunk in blob.chunks_exact(4) {
                embedding.push(f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]));
            }
            i += 1;
            String::new()
        }
    };

    if first_arg == "VALUES" {
        i += 1;
        if i >= args.len() {
            return RespValue::error("VALUES requires count");
        }
        let count: usize = match std::str::from_utf8(&args[i])
            .ok()
            .and_then(|s| s.parse().ok())
        {
            Some(c) => c,
            None => return RespValue::error("VALUES count must be a positive integer"),
        };
        i += 1;

        // Parse count float values
        for _ in 0..count {
            if i >= args.len() {
                return RespValue::error("not enough values provided");
            }
            let val = match std::str::from_utf8(&args[i])
                .ok()
                .and_then(|s| s.parse::<f32>().ok())
            {
                Some(f) => f,
                None => return RespValue::error("invalid float value"),
            };
            embedding.push(val);
            i += 1;
        }
    } else if first_arg == "FP32" {
        i += 1;
        if i >= args.len() {
            return RespValue::error("FP32 requires blob");
        }
        let blob = &args[i];
        if blob.len() % 4 != 0 {
            return RespValue::error("FP32 blob must have length divisible by 4");
        }
        for chunk in blob.chunks_exact(4) {
            embedding.push(f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]));
        }
        i += 1;
    } else if !first_arg.is_empty() && embedding.is_empty() {
        // Try parsing as individual floats (backwards compat)
        while i < args.len() {
            let arg = match std::str::from_utf8(&args[i]) {
                Ok(s) => s,
                Err(_) => break,
            };
            if let Ok(f) = arg.parse::<f32>() {
                embedding.push(f);
                i += 1;
            } else {
                break;
            }
        }
    }

    // Parse element name
    if i >= args.len() {
        return RespValue::error("element name required");
    }
    element = match std::str::from_utf8(&args[i]) {
        Ok(e) => Some(e),
        Err(_) => return RespValue::error("invalid element name"),
    };
    i += 1;

    // Parse optional SETATTR
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s.to_uppercase(),
            Err(_) => break,
        };
        if opt == "SETATTR" {
            i += 1;
            if i >= args.len() {
                return RespValue::error("SETATTR requires JSON value");
            }
            attributes = match std::str::from_utf8(&args[i]) {
                Ok(a) => Some(a),
                Err(_) => return RespValue::error("invalid SETATTR value"),
            };
            i += 1;
        } else {
            i += 1;
        }
    }

    if embedding.is_empty() {
        return RespValue::error("embedding vector cannot be empty");
    }

    let elem = match element {
        Some(e) => e,
        None => return RespValue::error("element name required"),
    };

    match db.vadd(key, &embedding, elem, attributes, VectorQuantization::NoQuant) {
        Ok(added) => RespValue::Integer(if added { 1 } else { 0 }),
        Err(e) => RespValue::error(format!("VADD failed: {}", e)),
    }
}

#[cfg(not(feature = "vectors"))]
pub(crate) fn cmd_vadd(_db: &Db, _args: &[Vec<u8>]) -> RespValue {
    RespValue::error("vectors feature not enabled. Compile with --features vectors")
}

#[cfg(feature = "vectors")]
pub(crate) fn cmd_vsim(db: &Db, args: &[Vec<u8>]) -> RespValue {
    use crate::types::VectorInput;

    // VSIM key (ELE element | FP32 blob | VALUES n v1...) [COUNT n] [WITHSCORES] [FILTER expr]
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'vsim' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let mut i = 1;
    let mut query: Option<VectorInput> = None;
    let mut count: Option<i64> = None;
    let mut with_scores = false;
    let mut filter: Option<&str> = None;

    // Parse query type
    let query_type = match std::str::from_utf8(&args[i]) {
        Ok(s) => s.to_uppercase(),
        Err(_) => return RespValue::error("invalid query type"),
    };

    match query_type.as_str() {
        "ELE" => {
            i += 1;
            if i >= args.len() {
                return RespValue::error("ELE requires element name");
            }
            let elem = match std::str::from_utf8(&args[i]) {
                Ok(e) => e.to_string(),
                Err(_) => return RespValue::error("invalid element name"),
            };
            query = Some(VectorInput::Element(elem));
            i += 1;
        }
        "FP32" => {
            i += 1;
            if i >= args.len() {
                return RespValue::error("FP32 requires blob");
            }
            query = Some(VectorInput::Fp32Blob(args[i].clone()));
            i += 1;
        }
        "VALUES" => {
            i += 1;
            if i >= args.len() {
                return RespValue::error("VALUES requires count");
            }
            let n: usize = match std::str::from_utf8(&args[i])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(c) => c,
                None => return RespValue::error("VALUES count must be a positive integer"),
            };
            i += 1;

            let mut values = Vec::with_capacity(n);
            for _ in 0..n {
                if i >= args.len() {
                    return RespValue::error("not enough values provided");
                }
                let val = match std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse::<f32>().ok())
                {
                    Some(f) => f,
                    None => return RespValue::error("invalid float value"),
                };
                values.push(val);
                i += 1;
            }
            query = Some(VectorInput::Values(values));
        }
        _ => return RespValue::error("query type must be ELE, FP32, or VALUES"),
    }

    // Parse optional arguments
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s.to_uppercase(),
            Err(_) => break,
        };

        match opt.as_str() {
            "COUNT" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("COUNT requires a number");
                }
                count = std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse().ok());
                i += 1;
            }
            "WITHSCORES" => {
                with_scores = true;
                i += 1;
            }
            "FILTER" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("FILTER requires expression");
                }
                filter = std::str::from_utf8(&args[i]).ok();
                i += 1;
            }
            _ => i += 1,
        }
    }

    let query = match query {
        Some(q) => q,
        None => return RespValue::error("query vector required"),
    };

    match db.vsim(key, query, count, with_scores, filter) {
        Ok(results) => {
            let resp_results: Vec<RespValue> = results
                .into_iter()
                .map(|r| {
                    if with_scores {
                        RespValue::Array(Some(vec![
                            RespValue::BulkString(Some(r.element.as_bytes().to_vec())),
                            RespValue::BulkString(Some(r.score.to_string().as_bytes().to_vec())),
                        ]))
                    } else {
                        RespValue::BulkString(Some(r.element.as_bytes().to_vec()))
                    }
                })
                .collect();
            RespValue::Array(Some(resp_results))
        }
        Err(e) => RespValue::error(format!("VSIM failed: {}", e)),
    }
}

#[cfg(not(feature = "vectors"))]
pub(crate) fn cmd_vsim(_db: &Db, _args: &[Vec<u8>]) -> RespValue {
    RespValue::error("vectors feature not enabled. Compile with --features vectors")
}

#[cfg(feature = "vectors")]
pub(crate) fn cmd_vrem(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // VREM key element
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'vrem' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let element = match std::str::from_utf8(&args[1]) {
        Ok(e) => e,
        Err(_) => return RespValue::error("invalid element"),
    };

    match db.vrem(key, element) {
        Ok(removed) => RespValue::Integer(if removed { 1 } else { 0 }),
        Err(e) => RespValue::error(format!("VREM failed: {}", e)),
    }
}

#[cfg(not(feature = "vectors"))]
pub(crate) fn cmd_vrem(_db: &Db, _args: &[Vec<u8>]) -> RespValue {
    RespValue::error("vectors feature not enabled. Compile with --features vectors")
}

#[cfg(feature = "vectors")]
pub(crate) fn cmd_vcard(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // VCARD key
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'vcard' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.vcard(key) {
        Ok(count) => RespValue::Integer(count),
        Err(e) => RespValue::error(format!("VCARD failed: {}", e)),
    }
}

#[cfg(not(feature = "vectors"))]
pub(crate) fn cmd_vcard(_db: &Db, _args: &[Vec<u8>]) -> RespValue {
    RespValue::error("vectors feature not enabled. Compile with --features vectors")
}

#[cfg(feature = "vectors")]
pub(crate) fn cmd_vdim(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // VDIM key
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'vdim' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.vdim(key) {
        Ok(Some(dim)) => RespValue::Integer(dim as i64),
        Ok(None) => RespValue::null(),
        Err(e) => RespValue::error(format!("VDIM failed: {}", e)),
    }
}

#[cfg(not(feature = "vectors"))]
pub(crate) fn cmd_vdim(_db: &Db, _args: &[Vec<u8>]) -> RespValue {
    RespValue::error("vectors feature not enabled. Compile with --features vectors")
}

#[cfg(feature = "vectors")]
pub(crate) fn cmd_vinfo(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // VINFO key
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'vinfo' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.vinfo(key) {
        Ok(Some(info)) => RespValue::Array(Some(vec![
            RespValue::BulkString(Some(b"key".to_vec())),
            RespValue::BulkString(Some(info.key.as_bytes().to_vec())),
            RespValue::BulkString(Some(b"cardinality".to_vec())),
            RespValue::Integer(info.cardinality),
            RespValue::BulkString(Some(b"dimensions".to_vec())),
            match info.dimensions {
                Some(d) => RespValue::Integer(d as i64),
                None => RespValue::null(),
            },
            RespValue::BulkString(Some(b"quantization".to_vec())),
            RespValue::BulkString(Some(info.quantization.as_str().as_bytes().to_vec())),
        ])),
        Ok(None) => RespValue::null(),
        Err(e) => RespValue::error(format!("VINFO failed: {}", e)),
    }
}

#[cfg(not(feature = "vectors"))]
pub(crate) fn cmd_vinfo(_db: &Db, _args: &[Vec<u8>]) -> RespValue {
    RespValue::error("vectors feature not enabled. Compile with --features vectors")
}

#[cfg(feature = "vectors")]
pub(crate) fn cmd_vemb(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // VEMB key element [RAW]
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'vemb' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let element = match std::str::from_utf8(&args[1]) {
        Ok(e) => e,
        Err(_) => return RespValue::error("invalid element"),
    };

    let raw = args.len() > 2
        && std::str::from_utf8(&args[2])
            .map(|s| s.to_uppercase() == "RAW")
            .unwrap_or(false);

    match db.vemb(key, element, raw) {
        Ok(Some(data)) => RespValue::BulkString(Some(data)),
        Ok(None) => RespValue::null(),
        Err(e) => RespValue::error(format!("VEMB failed: {}", e)),
    }
}

#[cfg(not(feature = "vectors"))]
pub(crate) fn cmd_vemb(_db: &Db, _args: &[Vec<u8>]) -> RespValue {
    RespValue::error("vectors feature not enabled. Compile with --features vectors")
}

#[cfg(feature = "vectors")]
pub(crate) fn cmd_vgetattr(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // VGETATTR key element
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'vgetattr' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let element = match std::str::from_utf8(&args[1]) {
        Ok(e) => e,
        Err(_) => return RespValue::error("invalid element"),
    };

    match db.vgetattr(key, element) {
        Ok(Some(attrs)) => RespValue::BulkString(Some(attrs.as_bytes().to_vec())),
        Ok(None) => RespValue::null(),
        Err(e) => RespValue::error(format!("VGETATTR failed: {}", e)),
    }
}

#[cfg(not(feature = "vectors"))]
pub(crate) fn cmd_vgetattr(_db: &Db, _args: &[Vec<u8>]) -> RespValue {
    RespValue::error("vectors feature not enabled. Compile with --features vectors")
}

#[cfg(feature = "vectors")]
pub(crate) fn cmd_vsetattr(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // VSETATTR key element json
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'vsetattr' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let element = match std::str::from_utf8(&args[1]) {
        Ok(e) => e,
        Err(_) => return RespValue::error("invalid element"),
    };

    let attributes = match std::str::from_utf8(&args[2]) {
        Ok(a) => a,
        Err(_) => return RespValue::error("invalid attributes"),
    };

    match db.vsetattr(key, element, attributes) {
        Ok(updated) => RespValue::Integer(if updated { 1 } else { 0 }),
        Err(e) => RespValue::error(format!("VSETATTR failed: {}", e)),
    }
}

#[cfg(not(feature = "vectors"))]
pub(crate) fn cmd_vsetattr(_db: &Db, _args: &[Vec<u8>]) -> RespValue {
    RespValue::error("vectors feature not enabled. Compile with --features vectors")
}

#[cfg(feature = "vectors")]
pub(crate) fn cmd_vrandmember(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // VRANDMEMBER key [count]
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'vrandmember' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let count = if args.len() > 1 {
        std::str::from_utf8(&args[1])
            .ok()
            .and_then(|s| s.parse().ok())
    } else {
        None
    };

    match db.vrandmember(key, count) {
        Ok(elements) => {
            if elements.is_empty() {
                RespValue::null()
            } else if count.is_none() || count == Some(1) {
                // Single element - return as bulk string
                RespValue::BulkString(Some(elements[0].as_bytes().to_vec()))
            } else {
                // Multiple elements - return as array
                let resp: Vec<RespValue> = elements
                    .into_iter()
                    .map(|e| RespValue::BulkString(Some(e.as_bytes().to_vec())))
                    .collect();
                RespValue::Array(Some(resp))
            }
        }
        Err(e) => RespValue::error(format!("VRANDMEMBER failed: {}", e)),
    }
}

#[cfg(not(feature = "vectors"))]
pub(crate) fn cmd_vrandmember(_db: &Db, _args: &[Vec<u8>]) -> RespValue {
    RespValue::error("vectors feature not enabled. Compile with --features vectors")
}

#[cfg(feature = "vectors")]
pub(crate) fn cmd_vget(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // VGET key element
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'vget' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let element = match std::str::from_utf8(&args[1]) {
        Ok(e) => e,
        Err(_) => return RespValue::error("invalid element"),
    };

    match db.vget(key, element) {
        Ok(Some(embedding)) => {
            let resp: Vec<RespValue> = embedding
                .into_iter()
                .map(|v| RespValue::BulkString(Some(v.to_string().into_bytes())))
                .collect();
            RespValue::Array(Some(resp))
        }
        Ok(None) => RespValue::null(),
        Err(e) => RespValue::error(format!("VGET failed: {}", e)),
    }
}

#[cfg(not(feature = "vectors"))]
pub(crate) fn cmd_vget(_db: &Db, _args: &[Vec<u8>]) -> RespValue {
    RespValue::error("vectors feature not enabled. Compile with --features vectors")
}

#[cfg(feature = "vectors")]
pub(crate) fn cmd_vids(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // VIDS key
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'vids' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.vids(key) {
        Ok(ids) => {
            let resp: Vec<RespValue> = ids
                .into_iter()
                .map(|id| RespValue::BulkString(Some(id.into_bytes())))
                .collect();
            RespValue::Array(Some(resp))
        }
        Err(e) => RespValue::error(format!("VIDS failed: {}", e)),
    }
}

#[cfg(not(feature = "vectors"))]
pub(crate) fn cmd_vids(_db: &Db, _args: &[Vec<u8>]) -> RespValue {
    RespValue::error("vectors feature not enabled. Compile with --features vectors")
}

#[cfg(feature = "vectors")]
pub(crate) fn cmd_vexists(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // VEXISTS key element
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'vexists' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let element = match std::str::from_utf8(&args[1]) {
        Ok(e) => e,
        Err(_) => return RespValue::error("invalid element"),
    };

    match db.vexists(key, element) {
        Ok(exists) => RespValue::Integer(if exists { 1 } else { 0 }),
        Err(e) => RespValue::error(format!("VEXISTS failed: {}", e)),
    }
}

#[cfg(not(feature = "vectors"))]
pub(crate) fn cmd_vexists(_db: &Db, _args: &[Vec<u8>]) -> RespValue {
    RespValue::error("vectors feature not enabled. Compile with --features vectors")
}

