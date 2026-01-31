//! TimeSeries command handlers

use crate::db::Db;
use crate::resp::RespValue;
use crate::types::DuplicatePolicy;

/// Parse "label=value", "label!=value", or "label=" filter strings
/// Returns (label, filter_value) where:
///   - "label=value" -> ("label", "value")
///   - "label!=value" -> ("label", "!value")
///   - "label=" -> ("label", "")
fn parse_filter(s: &str) -> Option<(&str, String)> {
    if let Some(pos) = s.find("!=") {
        let label = &s[..pos];
        let value = &s[pos + 2..];
        Some((label, format!("!{}", value)))
    } else if let Some(pos) = s.find('=') {
        let label = &s[..pos];
        let value = &s[pos + 1..];
        Some((label, value.to_string()))
    } else {
        None
    }
}

/// Helper to format samples as RESP array of [timestamp, value] pairs
fn samples_to_resp(samples: Vec<(i64, f64)>) -> RespValue {
    let resp: Vec<RespValue> = samples
        .into_iter()
        .map(|(ts, val)| {
            RespValue::Array(Some(vec![
                RespValue::Integer(ts),
                RespValue::BulkString(Some(val.to_string().into_bytes())),
            ]))
        })
        .collect();
    RespValue::Array(Some(resp))
}

/// Parse AGGREGATION option from args starting at position i.
/// Returns (agg_type_str, bucket, new_position) or error.
fn parse_aggregation<'a>(args: &'a [Vec<u8>], i: usize) -> Result<(Option<&'a str>, i64, usize), RespValue> {
    if i + 2 >= args.len() {
        return Err(RespValue::error("AGGREGATION requires type and bucketDuration"));
    }
    let agg = std::str::from_utf8(&args[i + 1]).ok();
    let bucket: i64 = match std::str::from_utf8(&args[i + 2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(v) => v,
        None => return Err(RespValue::error("invalid bucketDuration")),
    };
    Ok((agg, bucket, i + 3))
}

/// Parse from/to timestamps with - and + as unbounded markers
fn parse_ts_bound(arg: &[u8], is_from: bool) -> Result<i64, RespValue> {
    let s = std::str::from_utf8(arg).map_err(|_| {
        RespValue::error(if is_from { "invalid fromTimestamp" } else { "invalid toTimestamp" })
    })?;
    let unbounded_char = if is_from { "-" } else { "+" };
    if s == unbounded_char {
        Ok(-1)
    } else {
        s.parse::<i64>().map_err(|_| {
            RespValue::error(if is_from { "invalid fromTimestamp" } else { "invalid toTimestamp" })
        })
    }
}

pub(crate) fn cmd_ts_add(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // TS.ADD key timestamp value
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'ts.add' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let timestamp: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| if s == "*" { Some(0) } else { s.parse().ok() })
    {
        Some(v) => v,
        None => return RespValue::error("invalid timestamp"),
    };

    let value: f64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
    {
        Some(v) if v.is_finite() => v,
        Some(_) => return RespValue::error("ERR TSDB: value is NaN or Inf"),
        None => return RespValue::error("invalid value"),
    };

    match db.ts_add(key, timestamp, value) {
        Ok(ts) => RespValue::Integer(ts),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_ts_get(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // TS.GET key
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'ts.get' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.ts_get(key) {
        Ok(Some((timestamp, value))) => {
            RespValue::Array(Some(vec![
                RespValue::Integer(timestamp),
                RespValue::BulkString(Some(value.to_string().into_bytes())),
            ]))
        }
        Ok(None) => RespValue::Array(None),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_ts_range(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // TS.RANGE key fromTimestamp toTimestamp [AGGREGATION agg bucketDuration]
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'ts.range' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let from: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| if s == "-" { Some(-1) } else { s.parse().ok() })
    {
        Some(v) => v,
        None => return RespValue::error("invalid fromTimestamp"),
    };

    let to: i64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| if s == "+" { Some(-1) } else { s.parse().ok() })
    {
        Some(v) => v,
        None => return RespValue::error("invalid toTimestamp"),
    };

    // Check for AGGREGATION and COUNT options
    let mut agg: Option<&str> = None;
    let mut bucket: i64 = 0;
    let mut count: Option<usize> = None;
    let mut i = 3;
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s,
            Err(_) => return RespValue::error("invalid option"),
        };
        if opt.eq_ignore_ascii_case("AGGREGATION") {
            match parse_aggregation(args, i) {
                Ok((a, b, new_i)) => { agg = a; bucket = b; i = new_i; }
                Err(e) => return e,
            }
        } else if opt.eq_ignore_ascii_case("COUNT") {
            if i + 1 >= args.len() {
                return RespValue::error("COUNT requires a value");
            }
            count = match std::str::from_utf8(&args[i + 1]).ok().and_then(|s| s.parse().ok()) {
                Some(v) => Some(v),
                None => return RespValue::error("invalid COUNT value"),
            };
            i += 2;
        } else {
            i += 1;
        }
    }

    let result = if let Some(agg_type) = agg {
        db.ts_range_agg(key, from, to, agg_type, bucket)
    } else {
        db.ts_range(key, from, to, count)
    };

    match result {
        Ok(mut samples) => {
            // For aggregated results, count wasn't pushed into SQL; apply post-query
            if agg.is_some() {
                if let Some(c) = count {
                    samples.truncate(c);
                }
            }
            samples_to_resp(samples)
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_ts_info(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // TS.INFO key
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'ts.info' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.ts_info(key) {
        Ok(Some(info)) => {
            let mut resp = vec![
                RespValue::BulkString(Some(b"totalSamples".to_vec())),
                RespValue::Integer(info.total_samples),
                RespValue::BulkString(Some(b"firstTimestamp".to_vec())),
                RespValue::Integer(info.first_timestamp.unwrap_or(0)),
                RespValue::BulkString(Some(b"lastTimestamp".to_vec())),
                RespValue::Integer(info.last_timestamp.unwrap_or(0)),
                RespValue::BulkString(Some(b"retentionTime".to_vec())),
                RespValue::Integer(info.retention),
                RespValue::BulkString(Some(b"chunkSize".to_vec())),
                RespValue::Integer(info.chunk_size),
                RespValue::BulkString(Some(b"duplicatePolicy".to_vec())),
                RespValue::BulkString(Some(info.duplicate_policy.as_str().as_bytes().to_vec())),
            ];

            // Labels
            let label_pairs: Vec<RespValue> = info.labels.into_iter().map(|(k, v)| {
                RespValue::Array(Some(vec![
                    RespValue::BulkString(Some(k.into_bytes())),
                    RespValue::BulkString(Some(v.into_bytes())),
                ]))
            }).collect();
            resp.push(RespValue::BulkString(Some(b"labels".to_vec())));
            resp.push(RespValue::Array(Some(label_pairs)));

            // Rules
            let rule_entries: Vec<RespValue> = info.rules.into_iter().map(|r| {
                RespValue::Array(Some(vec![
                    RespValue::BulkString(Some(r.dest_key.into_bytes())),
                    RespValue::BulkString(Some(r.aggregation.into_bytes())),
                    RespValue::Integer(r.bucket_duration),
                    RespValue::Integer(r.alignment),
                ]))
            }).collect();
            resp.push(RespValue::BulkString(Some(b"rules".to_vec())));
            resp.push(RespValue::Array(Some(rule_entries)));

            RespValue::Array(Some(resp))
        }
        Ok(None) => RespValue::error("ERR TSDB: the key does not exist"),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_ts_create(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // TS.CREATE key [RETENTION retentionTime] [CHUNK_SIZE size] [DUPLICATE_POLICY policy] [LABELS label value ...]
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'ts.create' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let mut retention: i64 = 0;
    let mut duplicate_policy = DuplicatePolicy::Last;
    let mut chunk_size: i64 = 4096;
    let mut labels: Vec<(String, String)> = Vec::new();

    let mut i = 1;
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s,
            Err(_) => return RespValue::error("invalid option"),
        };
        match opt.to_uppercase().as_str() {
            "RETENTION" => {
                if i + 1 >= args.len() {
                    return RespValue::error("RETENTION requires a value");
                }
                retention = match std::str::from_utf8(&args[i + 1]).ok().and_then(|s| s.parse().ok()) {
                    Some(v) => v,
                    None => return RespValue::error("invalid retention value"),
                };
                i += 2;
            }
            "CHUNK_SIZE" => {
                if i + 1 >= args.len() {
                    return RespValue::error("CHUNK_SIZE requires a value");
                }
                chunk_size = match std::str::from_utf8(&args[i + 1]).ok().and_then(|s| s.parse().ok()) {
                    Some(v) => v,
                    None => return RespValue::error("invalid chunk_size value"),
                };
                i += 2;
            }
            "DUPLICATE_POLICY" => {
                if i + 1 >= args.len() {
                    return RespValue::error("DUPLICATE_POLICY requires a value");
                }
                let dp_str = match std::str::from_utf8(&args[i + 1]) {
                    Ok(s) => s,
                    Err(_) => return RespValue::error("invalid duplicate_policy"),
                };
                duplicate_policy = match DuplicatePolicy::from_str(dp_str) {
                    Some(dp) => dp,
                    None => return RespValue::error("ERR TSDB: Unknown DUPLICATE_POLICY"),
                };
                i += 2;
            }
            "LABELS" => {
                i += 1;
                while i + 1 < args.len() {
                    let label = match std::str::from_utf8(&args[i]) {
                        Ok(s) => s,
                        Err(_) => break,
                    };
                    // Stop if this looks like another option keyword
                    if label.eq_ignore_ascii_case("RETENTION")
                        || label.eq_ignore_ascii_case("CHUNK_SIZE")
                        || label.eq_ignore_ascii_case("DUPLICATE_POLICY")
                        || label.eq_ignore_ascii_case("ENCODING")
                    {
                        break;
                    }
                    let value = match std::str::from_utf8(&args[i + 1]) {
                        Ok(s) => s,
                        Err(_) => break,
                    };
                    labels.push((label.to_string(), value.to_string()));
                    i += 2;
                }
            }
            "ENCODING" => {
                // Accepted but ignored (we always use SQLite storage)
                i += 2;
            }
            _ => {
                return RespValue::error(format!("ERR TSDB: Unknown option '{}'", opt));
            }
        }
    }

    match db.ts_create(key, retention, duplicate_policy, chunk_size, &labels) {
        Ok(()) => RespValue::ok(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_ts_alter(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // TS.ALTER key [RETENTION retentionTime] [CHUNK_SIZE size] [DUPLICATE_POLICY policy] [LABELS label value ...]
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'ts.alter' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let mut retention: Option<i64> = None;
    let mut duplicate_policy: Option<DuplicatePolicy> = None;
    let mut chunk_size: Option<i64> = None;
    let mut labels: Option<Vec<(String, String)>> = None;

    let mut i = 1;
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s,
            Err(_) => return RespValue::error("invalid option"),
        };
        match opt.to_uppercase().as_str() {
            "RETENTION" => {
                if i + 1 >= args.len() {
                    return RespValue::error("RETENTION requires a value");
                }
                retention = Some(match std::str::from_utf8(&args[i + 1]).ok().and_then(|s| s.parse().ok()) {
                    Some(v) => v,
                    None => return RespValue::error("invalid retention value"),
                });
                i += 2;
            }
            "CHUNK_SIZE" => {
                if i + 1 >= args.len() {
                    return RespValue::error("CHUNK_SIZE requires a value");
                }
                chunk_size = Some(match std::str::from_utf8(&args[i + 1]).ok().and_then(|s| s.parse().ok()) {
                    Some(v) => v,
                    None => return RespValue::error("invalid chunk_size value"),
                });
                i += 2;
            }
            "DUPLICATE_POLICY" => {
                if i + 1 >= args.len() {
                    return RespValue::error("DUPLICATE_POLICY requires a value");
                }
                let dp_str = match std::str::from_utf8(&args[i + 1]) {
                    Ok(s) => s,
                    Err(_) => return RespValue::error("invalid duplicate_policy"),
                };
                duplicate_policy = Some(match DuplicatePolicy::from_str(dp_str) {
                    Some(dp) => dp,
                    None => return RespValue::error("ERR TSDB: Unknown DUPLICATE_POLICY"),
                });
                i += 2;
            }
            "LABELS" => {
                let mut new_labels = Vec::new();
                i += 1;
                while i + 1 < args.len() {
                    let label = match std::str::from_utf8(&args[i]) {
                        Ok(s) => s,
                        Err(_) => break,
                    };
                    if label.eq_ignore_ascii_case("RETENTION")
                        || label.eq_ignore_ascii_case("CHUNK_SIZE")
                        || label.eq_ignore_ascii_case("DUPLICATE_POLICY")
                        || label.eq_ignore_ascii_case("ENCODING")
                    {
                        break;
                    }
                    let value = match std::str::from_utf8(&args[i + 1]) {
                        Ok(s) => s,
                        Err(_) => break,
                    };
                    new_labels.push((label.to_string(), value.to_string()));
                    i += 2;
                }
                labels = Some(new_labels);
            }
            _ => {
                return RespValue::error(format!("ERR TSDB: Unknown option '{}'", opt));
            }
        }
    }

    match db.ts_alter(key, retention, duplicate_policy, chunk_size, labels.as_deref()) {
        Ok(()) => RespValue::ok(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_ts_del(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // TS.DEL key fromTimestamp toTimestamp
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'ts.del' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let from: i64 = match parse_ts_bound(&args[1], true) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let to: i64 = match parse_ts_bound(&args[2], false) {
        Ok(v) => v,
        Err(e) => return e,
    };

    // DEL uses concrete timestamps, convert -1 back to bounds
    let from_ts = if from == -1 { 0 } else { from };
    let to_ts = if to == -1 { i64::MAX } else { to };

    match db.ts_del(key, from_ts, to_ts) {
        Ok(count) => RespValue::Integer(count),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_ts_revrange(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // TS.REVRANGE key fromTimestamp toTimestamp [AGGREGATION agg bucketDuration]
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'ts.revrange' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let from: i64 = match parse_ts_bound(&args[1], true) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let to: i64 = match parse_ts_bound(&args[2], false) {
        Ok(v) => v,
        Err(e) => return e,
    };

    // Check for AGGREGATION and COUNT options
    let mut agg: Option<&str> = None;
    let mut bucket: i64 = 0;
    let mut count: Option<usize> = None;
    let mut i = 3;
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s,
            Err(_) => return RespValue::error("invalid option"),
        };
        if opt.eq_ignore_ascii_case("AGGREGATION") {
            match parse_aggregation(args, i) {
                Ok((a, b, new_i)) => { agg = a; bucket = b; i = new_i; }
                Err(e) => return e,
            }
        } else if opt.eq_ignore_ascii_case("COUNT") {
            if i + 1 >= args.len() {
                return RespValue::error("COUNT requires a value");
            }
            count = match std::str::from_utf8(&args[i + 1]).ok().and_then(|s| s.parse().ok()) {
                Some(v) => Some(v),
                None => return RespValue::error("invalid COUNT value"),
            };
            i += 2;
        } else {
            i += 1;
        }
    }

    let result = if let Some(agg_type) = agg {
        db.ts_revrange_agg(key, from, to, agg_type, bucket)
    } else {
        db.ts_revrange(key, from, to, count)
    };

    match result {
        Ok(mut samples) => {
            // For aggregated results, count wasn't pushed into SQL; apply post-query
            if agg.is_some() {
                if let Some(c) = count {
                    samples.truncate(c);
                }
            }
            samples_to_resp(samples)
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_ts_madd(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // TS.MADD key timestamp value [key timestamp value ...]
    if args.len() < 3 || args.len() % 3 != 0 {
        return RespValue::error("wrong number of arguments for 'ts.madd' command");
    }

    let mut entries = Vec::new();
    let mut i = 0;
    while i + 2 < args.len() {
        let key = match std::str::from_utf8(&args[i]) {
            Ok(k) => k,
            Err(_) => return RespValue::error("invalid key"),
        };
        let timestamp: i64 = match std::str::from_utf8(&args[i + 1])
            .ok()
            .and_then(|s| if s == "*" { Some(0) } else { s.parse().ok() })
        {
            Some(v) => v,
            None => return RespValue::error("invalid timestamp"),
        };
        let value: f64 = match std::str::from_utf8(&args[i + 2])
            .ok()
            .and_then(|s| s.parse::<f64>().ok())
        {
            Some(v) if v.is_finite() => v,
            Some(_) => return RespValue::error("ERR TSDB: value is NaN or Inf"),
            None => return RespValue::error("invalid value"),
        };
        entries.push((key, timestamp, value));
        i += 3;
    }

    match db.ts_madd(&entries) {
        Ok(results) => {
            let resp: Vec<RespValue> = results.into_iter().map(|r| match r {
                Ok(ts) => RespValue::Integer(ts),
                Err(e) => RespValue::error(e.to_string()),
            }).collect();
            RespValue::Array(Some(resp))
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_ts_incrby(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // TS.INCRBY key addend [TIMESTAMP timestamp]
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'ts.incrby' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let addend: f64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
    {
        Some(v) if v.is_finite() => v,
        Some(_) => return RespValue::error("ERR TSDB: value is NaN or Inf"),
        None => return RespValue::error("invalid addend"),
    };

    let mut timestamp: i64 = 0; // 0 means auto (current time)
    let mut i = 2;
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s,
            Err(_) => return RespValue::error("invalid option"),
        };
        if opt.eq_ignore_ascii_case("TIMESTAMP") {
            if i + 1 >= args.len() {
                return RespValue::error("TIMESTAMP requires a value");
            }
            timestamp = match std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| if s == "*" { Some(0) } else { s.parse().ok() })
            {
                Some(v) => v,
                None => return RespValue::error("invalid timestamp"),
            };
            i += 2;
        } else {
            i += 1;
        }
    }

    match db.ts_incrby(key, addend, timestamp) {
        Ok(ts) => RespValue::Integer(ts),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_ts_decrby(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // TS.DECRBY key subtrahend [TIMESTAMP timestamp]
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'ts.decrby' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let subtrahend: f64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
    {
        Some(v) if v.is_finite() => v,
        Some(_) => return RespValue::error("ERR TSDB: value is NaN or Inf"),
        None => return RespValue::error("invalid subtrahend"),
    };

    let mut timestamp: i64 = 0;
    let mut i = 2;
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s,
            Err(_) => return RespValue::error("invalid option"),
        };
        if opt.eq_ignore_ascii_case("TIMESTAMP") {
            if i + 1 >= args.len() {
                return RespValue::error("TIMESTAMP requires a value");
            }
            timestamp = match std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| if s == "*" { Some(0) } else { s.parse().ok() })
            {
                Some(v) => v,
                None => return RespValue::error("invalid timestamp"),
            };
            i += 2;
        } else {
            i += 1;
        }
    }

    match db.ts_decrby(key, subtrahend, timestamp) {
        Ok(ts) => RespValue::Integer(ts),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_ts_mget(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // TS.MGET FILTER filter...
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'ts.mget' command");
    }

    // Find FILTER keyword
    let mut filter_start = None;
    for (i, arg) in args.iter().enumerate() {
        if let Ok(s) = std::str::from_utf8(arg) {
            if s.eq_ignore_ascii_case("FILTER") {
                filter_start = Some(i + 1);
                break;
            }
        }
    }

    let filter_start = match filter_start {
        Some(s) => s,
        None => return RespValue::error("ERR TSDB: FILTER is required"),
    };

    if filter_start >= args.len() {
        return RespValue::error("ERR TSDB: FILTER requires at least one filter");
    }

    let mut filters = Vec::new();
    for arg in &args[filter_start..] {
        let s = match std::str::from_utf8(arg) {
            Ok(s) => s,
            Err(_) => return RespValue::error("invalid filter"),
        };
        match parse_filter(s) {
            Some((label, value)) => filters.push((label.to_string(), value)),
            None => return RespValue::error(format!("ERR TSDB: invalid filter '{}'", s)),
        }
    }

    let filter_refs: Vec<(&str, &str)> = filters.iter().map(|(l, v)| (l.as_str(), v.as_str())).collect();

    match db.ts_mget(&filter_refs) {
        Ok(results) => {
            let resp: Vec<RespValue> = results.into_iter().map(|(key, labels, latest)| {
                let mut entry = vec![
                    RespValue::BulkString(Some(key.into_bytes())),
                ];
                let label_pairs: Vec<RespValue> = labels.into_iter().map(|(k, v)| {
                    RespValue::Array(Some(vec![
                        RespValue::BulkString(Some(k.into_bytes())),
                        RespValue::BulkString(Some(v.into_bytes())),
                    ]))
                }).collect();
                entry.push(RespValue::Array(Some(label_pairs)));
                match latest {
                    Some((ts, val)) => {
                        entry.push(RespValue::Array(Some(vec![
                            RespValue::Integer(ts),
                            RespValue::BulkString(Some(val.to_string().into_bytes())),
                        ])));
                    }
                    None => {
                        entry.push(RespValue::Array(Some(vec![])));
                    }
                }
                RespValue::Array(Some(entry))
            }).collect();
            RespValue::Array(Some(resp))
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

fn cmd_ts_mrange_impl(db: &Db, args: &[Vec<u8>], reverse: bool) -> RespValue {
    // TS.MRANGE/TS.MREVRANGE fromTimestamp toTimestamp [AGGREGATION agg bucket] FILTER filter...
    let cmd = if reverse { "ts.mrevrange" } else { "ts.mrange" };
    if args.len() < 4 {
        return RespValue::error(format!("wrong number of arguments for '{}' command", cmd));
    }

    let from: i64 = match parse_ts_bound(&args[0], true) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let to: i64 = match parse_ts_bound(&args[1], false) {
        Ok(v) => v,
        Err(e) => return e,
    };

    let mut agg: Option<(&str, i64)> = None;
    let mut filter_start = None;

    let mut i = 2;
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s,
            Err(_) => return RespValue::error("invalid option"),
        };
        if opt.eq_ignore_ascii_case("AGGREGATION") {
            match parse_aggregation(args, i) {
                Ok((a, b, new_i)) => {
                    if let Some(agg_str) = a {
                        agg = Some((agg_str, b));
                    }
                    i = new_i;
                }
                Err(e) => return e,
            }
        } else if opt.eq_ignore_ascii_case("FILTER") {
            filter_start = Some(i + 1);
            break;
        } else {
            i += 1;
        }
    }

    let filter_start = match filter_start {
        Some(s) => s,
        None => return RespValue::error("ERR TSDB: FILTER is required"),
    };

    if filter_start >= args.len() {
        return RespValue::error("ERR TSDB: FILTER requires at least one filter");
    }

    let mut filters = Vec::new();
    for arg in &args[filter_start..] {
        let s = match std::str::from_utf8(arg) {
            Ok(s) => s,
            Err(_) => return RespValue::error("invalid filter"),
        };
        match parse_filter(s) {
            Some((label, value)) => filters.push((label.to_string(), value)),
            None => return RespValue::error(format!("ERR TSDB: invalid filter '{}'", s)),
        }
    }

    let filter_refs: Vec<(&str, &str)> = filters.iter().map(|(l, v)| (l.as_str(), v.as_str())).collect();

    let result = if reverse {
        db.ts_mrevrange(from, to, agg, &filter_refs)
    } else {
        db.ts_mrange(from, to, agg, &filter_refs)
    };

    match result {
        Ok(results) => {
            let resp: Vec<RespValue> = results.into_iter().map(|(key, labels, samples)| {
                let label_pairs: Vec<RespValue> = labels.into_iter().map(|(k, v)| {
                    RespValue::Array(Some(vec![
                        RespValue::BulkString(Some(k.into_bytes())),
                        RespValue::BulkString(Some(v.into_bytes())),
                    ]))
                }).collect();

                let sample_pairs: Vec<RespValue> = samples.into_iter().map(|(ts, val)| {
                    RespValue::Array(Some(vec![
                        RespValue::Integer(ts),
                        RespValue::BulkString(Some(val.to_string().into_bytes())),
                    ]))
                }).collect();

                RespValue::Array(Some(vec![
                    RespValue::BulkString(Some(key.into_bytes())),
                    RespValue::Array(Some(label_pairs)),
                    RespValue::Array(Some(sample_pairs)),
                ]))
            }).collect();
            RespValue::Array(Some(resp))
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_ts_mrange(db: &Db, args: &[Vec<u8>]) -> RespValue {
    cmd_ts_mrange_impl(db, args, false)
}

pub(crate) fn cmd_ts_mrevrange(db: &Db, args: &[Vec<u8>]) -> RespValue {
    cmd_ts_mrange_impl(db, args, true)
}

pub(crate) fn cmd_ts_queryindex(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // TS.QUERYINDEX filter...
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'ts.queryindex' command");
    }

    let mut filters = Vec::new();
    for arg in args {
        let s = match std::str::from_utf8(arg) {
            Ok(s) => s,
            Err(_) => return RespValue::error("invalid filter"),
        };
        match parse_filter(s) {
            Some((label, value)) => filters.push((label.to_string(), value)),
            None => return RespValue::error(format!("ERR TSDB: invalid filter '{}'", s)),
        }
    }

    let filter_refs: Vec<(&str, &str)> = filters.iter().map(|(l, v)| (l.as_str(), v.as_str())).collect();

    match db.ts_queryindex(&filter_refs) {
        Ok(keys) => {
            let resp: Vec<RespValue> = keys.into_iter()
                .map(|k| RespValue::BulkString(Some(k.into_bytes())))
                .collect();
            RespValue::Array(Some(resp))
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_ts_createrule(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // TS.CREATERULE sourceKey destKey AGGREGATION aggregationType bucketDuration [alignTimestamp]
    if args.len() < 5 {
        return RespValue::error("wrong number of arguments for 'ts.createrule' command");
    }

    let source_key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid source key"),
    };
    let dest_key = match std::str::from_utf8(&args[1]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid dest key"),
    };

    // args[2] should be "AGGREGATION"
    let agg_kw = match std::str::from_utf8(&args[2]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid option"),
    };
    if !agg_kw.eq_ignore_ascii_case("AGGREGATION") {
        return RespValue::error("ERR TSDB: AGGREGATION keyword expected");
    }

    let aggregation = match std::str::from_utf8(&args[3]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid aggregation type"),
    };

    let bucket_duration: i64 = match std::str::from_utf8(&args[4])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(v) => v,
        None => return RespValue::error("invalid bucket duration"),
    };

    let alignment: i64 = if args.len() > 5 {
        match std::str::from_utf8(&args[5]).ok().and_then(|s| s.parse().ok()) {
            Some(v) => v,
            None => return RespValue::error("invalid alignment"),
        }
    } else {
        0
    };

    match db.ts_createrule(source_key, dest_key, aggregation, bucket_duration, alignment) {
        Ok(()) => RespValue::ok(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_ts_deleterule(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // TS.DELETERULE sourceKey destKey
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'ts.deleterule' command");
    }

    let source_key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid source key"),
    };
    let dest_key = match std::str::from_utf8(&args[1]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid dest key"),
    };

    match db.ts_deleterule(source_key, dest_key) {
        Ok(()) => RespValue::ok(),
        Err(e) => RespValue::error(e.to_string()),
    }
}
