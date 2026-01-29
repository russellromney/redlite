//! TimeSeries command handlers

use crate::db::Db;
use crate::resp::RespValue;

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
        .and_then(|s| s.parse().ok())
    {
        Some(v) => v,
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
        Ok(None) => RespValue::Array(Some(vec![])),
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

    // Check for AGGREGATION option
    let mut agg: Option<&str> = None;
    let mut bucket: i64 = 0;
    let mut i = 3;
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s,
            Err(_) => return RespValue::error("invalid option"),
        };
        if opt.eq_ignore_ascii_case("AGGREGATION") {
            if i + 2 >= args.len() {
                return RespValue::error("AGGREGATION requires type and bucketDuration");
            }
            agg = std::str::from_utf8(&args[i + 1]).ok();
            bucket = match std::str::from_utf8(&args[i + 2])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(v) => v,
                None => return RespValue::error("invalid bucketDuration"),
            };
            i += 3;
        } else {
            i += 1;
        }
    }

    let result = if let Some(agg_type) = agg {
        db.ts_range_agg(key, from, to, agg_type, bucket)
    } else {
        db.ts_range(key, from, to)
    };

    match result {
        Ok(samples) => {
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
            ];
            if let Some(first) = info.first_timestamp {
                resp.push(RespValue::BulkString(Some(b"firstTimestamp".to_vec())));
                resp.push(RespValue::Integer(first));
            }
            if let Some(last) = info.last_timestamp {
                resp.push(RespValue::BulkString(Some(b"lastTimestamp".to_vec())));
                resp.push(RespValue::Integer(last));
            }
            RespValue::Array(Some(resp))
        }
        Ok(None) => RespValue::error("ERR TSDB: the key does not exist"),
        Err(e) => RespValue::error(e.to_string()),
    }
}
