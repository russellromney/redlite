//! Sorted Set operations

use crate::db::Db;
use crate::error::KvError;
use crate::resp::RespValue;
use crate::types::ZMember;

// --- Session 9: Sorted Set command handlers ---

/// Parse a score bound string that may include exclusive prefix `(`
/// Returns (score, inclusive)
fn parse_score_bound(s: &str) -> Option<(f64, bool)> {
    if let Some(rest) = s.strip_prefix('(') {
        // Exclusive bound
        let score = if rest.eq_ignore_ascii_case("-inf") {
            f64::NEG_INFINITY
        } else if rest.eq_ignore_ascii_case("+inf") || rest.eq_ignore_ascii_case("inf") {
            f64::INFINITY
        } else {
            rest.parse().ok()?
        };
        Some((score, false))
    } else if s.eq_ignore_ascii_case("-inf") {
        Some((f64::NEG_INFINITY, true))
    } else if s.eq_ignore_ascii_case("+inf") || s.eq_ignore_ascii_case("inf") {
        Some((f64::INFINITY, true))
    } else {
        Some((s.parse().ok()?, true))
    }
}

pub(crate) fn cmd_zadd(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'zadd' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    // Parse flags: NX, XX, GT, LT, CH
    let mut nx = false;
    let mut xx = false;
    let mut gt = false;
    let mut lt = false;
    let mut ch = false;
    let mut i = 1;

    while i < args.len() {
        let arg = match std::str::from_utf8(&args[i]) {
            Ok(s) => s,
            Err(_) => break,
        };
        match arg.to_uppercase().as_str() {
            "NX" => { nx = true; i += 1; }
            "XX" => { xx = true; i += 1; }
            "GT" => { gt = true; i += 1; }
            "LT" => { lt = true; i += 1; }
            "CH" => { ch = true; i += 1; }
            _ => break,
        }
    }

    // NX and XX are mutually exclusive
    if nx && xx {
        return RespValue::error("XX and NX options at the same time are not compatible");
    }

    // NX and GT/LT are mutually exclusive
    if nx && (gt || lt) {
        return RespValue::error("GT, LT, and NX options at the same time are not compatible");
    }

    // Remaining args must be score-member pairs
    let remaining = args.len() - i;
    if remaining < 2 || remaining % 2 != 0 {
        return RespValue::error("wrong number of arguments for 'zadd' command");
    }

    let mut members = Vec::new();
    while i < args.len() {
        let score_str = match std::str::from_utf8(&args[i]) {
            Ok(s) => s,
            Err(_) => return RespValue::error("invalid score"),
        };
        let score: f64 = match score_str.parse() {
            Ok(s) => s,
            Err(_) => return RespValue::error("value is not a valid float"),
        };
        if score.is_nan() {
            return RespValue::error("value is not a valid float");
        }
        let member = args[i + 1].clone();
        members.push(ZMember::new(score, member));
        i += 2;
    }

    match db.zadd_flags(key, &members, nx, xx, gt, lt, ch) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zrem(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'zrem' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let members: Vec<&[u8]> = args[1..].iter().map(|v| v.as_slice()).collect();

    match db.zrem(key, &members) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zscore(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'zscore' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.zscore(key, &args[1]) {
        Ok(Some(score)) => RespValue::BulkString(Some(score.to_string().into_bytes())),
        Ok(None) => RespValue::BulkString(None),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zrank(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'zrank' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.zrank(key, &args[1]) {
        Ok(Some(rank)) => RespValue::Integer(rank),
        Ok(None) => RespValue::BulkString(None),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zrevrank(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'zrevrank' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.zrevrank(key, &args[1]) {
        Ok(Some(rank)) => RespValue::Integer(rank),
        Ok(None) => RespValue::BulkString(None),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zcard(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'zcard' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.zcard(key) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zrange(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'zrange' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let arg1_str = match std::str::from_utf8(&args[1]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid argument"),
    };
    let arg2_str = match std::str::from_utf8(&args[2]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid argument"),
    };

    // Parse optional flags: BYSCORE, BYLEX, REV, LIMIT, WITHSCORES
    let mut by_score = false;
    let mut by_lex = false;
    let mut rev = false;
    let mut with_scores = false;
    let mut limit_offset: Option<i64> = None;
    let mut limit_count: Option<i64> = None;

    let mut i = 3;
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s,
            Err(_) => return RespValue::error("invalid option"),
        };
        if opt.eq_ignore_ascii_case("BYSCORE") {
            by_score = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case("BYLEX") {
            by_lex = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case("REV") {
            rev = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case("WITHSCORES") {
            with_scores = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case("LIMIT") {
            if i + 2 >= args.len() {
                return RespValue::error("syntax error in LIMIT");
            }
            limit_offset = match std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(v) => Some(v),
                None => return RespValue::error("value is not an integer or out of range"),
            };
            limit_count = match std::str::from_utf8(&args[i + 2])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(v) => Some(v),
                None => return RespValue::error("value is not an integer or out of range"),
            };
            i += 3;
        } else {
            return RespValue::error(format!("syntax error, unexpected token '{}'", opt));
        }
    }

    if by_score && by_lex {
        return RespValue::error("BYSCORE and BYLEX options are not compatible");
    }

    if (limit_offset.is_some() || limit_count.is_some()) && !by_score && !by_lex {
        return RespValue::error("syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX");
    }

    if by_score {
        // BYSCORE mode: args are score bounds
        // With REV, the min/max are swapped per Redis semantics
        let (min_str, max_str) = if rev {
            (arg2_str, arg1_str)
        } else {
            (arg1_str, arg2_str)
        };

        let (min, min_inclusive) = match parse_score_bound(min_str) {
            Some(v) => v,
            None => return RespValue::error("min or max is not a float"),
        };
        let (max, max_inclusive) = match parse_score_bound(max_str) {
            Some(v) => v,
            None => return RespValue::error("min or max is not a float"),
        };

        let result = if rev {
            db.zrevrangebyscore_ex(key, max, max_inclusive, min, min_inclusive, limit_offset, limit_count)
        } else {
            db.zrangebyscore_ex(key, min, min_inclusive, max, max_inclusive, limit_offset, limit_count)
        };

        match result {
            Ok(members) => zrange_format_zmembers(members, with_scores),
            Err(KvError::WrongType) => RespValue::wrong_type(),
            Err(e) => RespValue::error(e.to_string()),
        }
    } else if by_lex {
        // BYLEX mode: args are lex bounds
        // With REV, the min/max are swapped
        let (min_bound, max_bound) = if rev {
            (arg2_str, arg1_str)
        } else {
            (arg1_str, arg2_str)
        };

        let result = if rev {
            db.zrevrangebylex(key, max_bound, min_bound, limit_offset, limit_count)
        } else {
            db.zrangebylex(key, min_bound, max_bound, limit_offset, limit_count)
        };

        match result {
            Ok(members) => RespValue::Array(Some(
                members
                    .into_iter()
                    .map(|m| RespValue::BulkString(Some(m)))
                    .collect(),
            )),
            Err(KvError::WrongType) => RespValue::wrong_type(),
            Err(e) => RespValue::error(e.to_string()),
        }
    } else {
        // Default rank-based mode
        let start: i64 = match arg1_str.parse() {
            Ok(v) => v,
            Err(_) => return RespValue::error("value is not an integer or out of range"),
        };
        let stop: i64 = match arg2_str.parse() {
            Ok(v) => v,
            Err(_) => return RespValue::error("value is not an integer or out of range"),
        };

        let result = if rev {
            db.zrevrange(key, start, stop, with_scores)
        } else {
            db.zrange(key, start, stop, with_scores)
        };

        match result {
            Ok(members) => zrange_format_zmembers(members, with_scores),
            Err(KvError::WrongType) => RespValue::wrong_type(),
            Err(e) => RespValue::error(e.to_string()),
        }
    }
}

/// Format ZMember results as RESP, optionally with scores.
fn zrange_format_zmembers(members: Vec<ZMember>, with_scores: bool) -> RespValue {
    if with_scores {
        let mut result = Vec::new();
        for m in members {
            result.push(RespValue::BulkString(Some(m.member)));
            result.push(RespValue::BulkString(Some(
                m.score.to_string().into_bytes(),
            )));
        }
        RespValue::Array(Some(result))
    } else {
        RespValue::Array(Some(
            members
                .into_iter()
                .map(|m| RespValue::BulkString(Some(m.member)))
                .collect(),
        ))
    }
}

pub(crate) fn cmd_zrevrange(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 || args.len() > 4 {
        return RespValue::error("wrong number of arguments for 'zrevrange' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let start: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(v) => v,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    let stop: i64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(v) => v,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    let with_scores = args.len() == 4
        && std::str::from_utf8(&args[3])
            .map(|s| s.eq_ignore_ascii_case("WITHSCORES"))
            .unwrap_or(false);

    match db.zrevrange(key, start, stop, with_scores) {
        Ok(members) => {
            if with_scores {
                let mut result = Vec::new();
                for m in members {
                    result.push(RespValue::BulkString(Some(m.member)));
                    result.push(RespValue::BulkString(Some(
                        m.score.to_string().into_bytes(),
                    )));
                }
                RespValue::Array(Some(result))
            } else {
                RespValue::Array(Some(
                    members
                        .into_iter()
                        .map(|m| RespValue::BulkString(Some(m.member)))
                        .collect(),
                ))
            }
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zrangebyscore(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'zrangebyscore' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    // Parse min score (supports -inf, +inf, and exclusive prefix `(`)
    let min_str = match std::str::from_utf8(&args[1]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid min score"),
    };
    let (min, min_inclusive) = match parse_score_bound(min_str) {
        Some(v) => v,
        None => return RespValue::error("min or max is not a float"),
    };

    // Parse max score
    let max_str = match std::str::from_utf8(&args[2]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid max score"),
    };
    let (max, max_inclusive) = match parse_score_bound(max_str) {
        Some(v) => v,
        None => return RespValue::error("min or max is not a float"),
    };

    // Parse optional WITHSCORES and LIMIT
    let mut offset: Option<i64> = None;
    let mut count: Option<i64> = None;
    let mut with_scores = false;

    let mut i = 3;
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s,
            Err(_) => return RespValue::error("invalid option"),
        };
        if opt.eq_ignore_ascii_case("LIMIT") {
            if i + 2 >= args.len() {
                return RespValue::error("syntax error");
            }
            offset = match std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(v) => Some(v),
                None => return RespValue::error("value is not an integer or out of range"),
            };
            count = match std::str::from_utf8(&args[i + 2])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(v) => Some(v),
                None => return RespValue::error("value is not an integer or out of range"),
            };
            i += 3;
        } else if opt.eq_ignore_ascii_case("WITHSCORES") {
            with_scores = true;
            i += 1;
        } else {
            i += 1;
        }
    }

    match db.zrangebyscore_ex(key, min, min_inclusive, max, max_inclusive, offset, count) {
        Ok(members) => {
            if with_scores {
                let mut result = Vec::new();
                for m in members {
                    result.push(RespValue::BulkString(Some(m.member)));
                    result.push(RespValue::BulkString(Some(
                        m.score.to_string().into_bytes(),
                    )));
                }
                RespValue::Array(Some(result))
            } else {
                RespValue::Array(Some(
                    members
                        .into_iter()
                        .map(|m| RespValue::BulkString(Some(m.member)))
                        .collect(),
                ))
            }
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zcount(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'zcount' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let min_str = match std::str::from_utf8(&args[1]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid min score"),
    };
    let (min, min_inclusive) = match parse_score_bound(min_str) {
        Some(v) => v,
        None => return RespValue::error("min or max is not a float"),
    };

    let max_str = match std::str::from_utf8(&args[2]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid max score"),
    };
    let (max, max_inclusive) = match parse_score_bound(max_str) {
        Some(v) => v,
        None => return RespValue::error("min or max is not a float"),
    };

    match db.zcount_ex(key, min, min_inclusive, max, max_inclusive) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zincrby(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'zincrby' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let increment: f64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(v) => v,
        None => return RespValue::error("value is not a valid float"),
    };

    match db.zincrby(key, increment, &args[2]) {
        Ok(new_score) => RespValue::BulkString(Some(new_score.to_string().into_bytes())),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zremrangebyrank(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'zremrangebyrank' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let start: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(v) => v,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    let stop: i64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(v) => v,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    match db.zremrangebyrank(key, start, stop) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zremrangebyscore(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'zremrangebyscore' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let min_str = match std::str::from_utf8(&args[1]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid min score"),
    };
    let (min, min_inclusive) = match parse_score_bound(min_str) {
        Some(v) => v,
        None => return RespValue::error("min or max is not a float"),
    };

    let max_str = match std::str::from_utf8(&args[2]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid max score"),
    };
    let (max, max_inclusive) = match parse_score_bound(max_str) {
        Some(v) => v,
        None => return RespValue::error("min or max is not a float"),
    };

    match db.zremrangebyscore_ex(key, min, min_inclusive, max, max_inclusive) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zinterstore(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // ZINTERSTORE destination numkeys key [key ...] [WEIGHTS weight...] [AGGREGATE SUM|MIN|MAX]
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'zinterstore' command");
    }

    let destination = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid destination key"),
    };

    let numkeys: usize = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    if numkeys == 0 || args.len() < 2 + numkeys {
        return RespValue::error("wrong number of arguments for 'zinterstore' command");
    }

    let keys: Vec<&str> = args[2..2 + numkeys]
        .iter()
        .filter_map(|a| std::str::from_utf8(a).ok())
        .collect();

    if keys.len() != numkeys {
        return RespValue::error("invalid key");
    }

    // Parse optional WEIGHTS and AGGREGATE
    let mut weights: Option<Vec<f64>> = None;
    let mut aggregate: Option<&str> = None;
    let mut i = 2 + numkeys;

    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "WEIGHTS" => {
                i += 1;
                let mut w = Vec::with_capacity(numkeys);
                for _ in 0..numkeys {
                    if i >= args.len() {
                        return RespValue::error("syntax error");
                    }
                    match std::str::from_utf8(&args[i])
                        .ok()
                        .and_then(|s| s.parse().ok())
                    {
                        Some(weight) => w.push(weight),
                        None => return RespValue::error("weight is not a float"),
                    }
                    i += 1;
                }
                weights = Some(w);
            }
            "AGGREGATE" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                match std::str::from_utf8(&args[i]) {
                    Ok(agg) => aggregate = Some(agg),
                    Err(_) => return RespValue::error("invalid aggregate"),
                }
                i += 1;
            }
            _ => return RespValue::error("syntax error"),
        }
    }

    match db.zinterstore(destination, &keys, weights.as_deref(), aggregate) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zunionstore(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // ZUNIONSTORE destination numkeys key [key ...] [WEIGHTS weight...] [AGGREGATE SUM|MIN|MAX]
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'zunionstore' command");
    }

    let destination = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid destination key"),
    };

    let numkeys: usize = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) => n,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    if numkeys == 0 || args.len() < 2 + numkeys {
        return RespValue::error("wrong number of arguments for 'zunionstore' command");
    }

    let keys: Vec<&str> = args[2..2 + numkeys]
        .iter()
        .filter_map(|a| std::str::from_utf8(a).ok())
        .collect();

    if keys.len() != numkeys {
        return RespValue::error("invalid key");
    }

    // Parse optional WEIGHTS and AGGREGATE
    let mut weights: Option<Vec<f64>> = None;
    let mut aggregate: Option<&str> = None;
    let mut i = 2 + numkeys;

    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "WEIGHTS" => {
                i += 1;
                let mut w = Vec::with_capacity(numkeys);
                for _ in 0..numkeys {
                    if i >= args.len() {
                        return RespValue::error("syntax error");
                    }
                    match std::str::from_utf8(&args[i])
                        .ok()
                        .and_then(|s| s.parse().ok())
                    {
                        Some(weight) => w.push(weight),
                        None => return RespValue::error("weight is not a float"),
                    }
                    i += 1;
                }
                weights = Some(w);
            }
            "AGGREGATE" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                match std::str::from_utf8(&args[i]) {
                    Ok(agg) => aggregate = Some(agg),
                    Err(_) => return RespValue::error("invalid aggregate"),
                }
                i += 1;
            }
            _ => return RespValue::error("syntax error"),
        }
    }

    match db.zunionstore(destination, &keys, weights.as_deref(), aggregate) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// Helper to parse ZUNION/ZINTER style args: numkeys key [key ...] [WEIGHTS ...] [AGGREGATE ...] [WITHSCORES]
fn parse_zunion_zinter_args(args: &[Vec<u8>], cmd_name: &str) -> std::result::Result<(Vec<String>, Option<Vec<f64>>, Option<String>, bool), RespValue> {
    if args.len() < 2 {
        return Err(RespValue::error(format!("wrong number of arguments for '{}' command", cmd_name)));
    }

    let numkeys: usize = match std::str::from_utf8(&args[0])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) if n > 0 => n,
        _ => return Err(RespValue::error("value is not an integer or out of range")),
    };

    if args.len() < 1 + numkeys {
        return Err(RespValue::error(format!("wrong number of arguments for '{}' command", cmd_name)));
    }

    let keys: Vec<String> = args[1..1 + numkeys]
        .iter()
        .map(|a| String::from_utf8_lossy(a).to_string())
        .collect();

    let mut weights: Option<Vec<f64>> = None;
    let mut aggregate: Option<String> = None;
    let mut with_scores = false;
    let mut i = 1 + numkeys;

    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "WEIGHTS" => {
                i += 1;
                let mut w = Vec::with_capacity(numkeys);
                for _ in 0..numkeys {
                    if i >= args.len() {
                        return Err(RespValue::error("syntax error"));
                    }
                    match std::str::from_utf8(&args[i]).ok().and_then(|s| s.parse().ok()) {
                        Some(weight) => w.push(weight),
                        None => return Err(RespValue::error("weight is not a float")),
                    }
                    i += 1;
                }
                weights = Some(w);
            }
            "AGGREGATE" => {
                i += 1;
                if i >= args.len() {
                    return Err(RespValue::error("syntax error"));
                }
                aggregate = Some(String::from_utf8_lossy(&args[i]).to_string());
                i += 1;
            }
            "WITHSCORES" => {
                with_scores = true;
                i += 1;
            }
            _ => return Err(RespValue::error("syntax error")),
        }
    }

    Ok((keys, weights, aggregate, with_scores))
}

pub(crate) fn cmd_zunion(db: &Db, args: &[Vec<u8>]) -> RespValue {
    let (keys, weights, aggregate, with_scores) = match parse_zunion_zinter_args(args, "zunion") {
        Ok(v) => v,
        Err(e) => return e,
    };

    let key_refs: Vec<&str> = keys.iter().map(|s| s.as_str()).collect();

    match db.zunion(&key_refs, weights.as_deref(), aggregate.as_deref(), with_scores) {
        Ok(members) => {
            if with_scores {
                let mut items = Vec::with_capacity(members.len() * 2);
                for m in members {
                    items.push(RespValue::BulkString(Some(m.member)));
                    items.push(RespValue::BulkString(Some(m.score.to_string().into_bytes())));
                }
                RespValue::Array(Some(items))
            } else {
                let items: Vec<RespValue> = members
                    .into_iter()
                    .map(|m| RespValue::BulkString(Some(m.member)))
                    .collect();
                RespValue::Array(Some(items))
            }
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zinter(db: &Db, args: &[Vec<u8>]) -> RespValue {
    let (keys, weights, aggregate, with_scores) = match parse_zunion_zinter_args(args, "zinter") {
        Ok(v) => v,
        Err(e) => return e,
    };

    let key_refs: Vec<&str> = keys.iter().map(|s| s.as_str()).collect();

    match db.zinter(&key_refs, weights.as_deref(), aggregate.as_deref(), with_scores) {
        Ok(members) => {
            if with_scores {
                let mut items = Vec::with_capacity(members.len() * 2);
                for m in members {
                    items.push(RespValue::BulkString(Some(m.member)));
                    items.push(RespValue::BulkString(Some(m.score.to_string().into_bytes())));
                }
                RespValue::Array(Some(items))
            } else {
                let items: Vec<RespValue> = members
                    .into_iter()
                    .map(|m| RespValue::BulkString(Some(m.member)))
                    .collect();
                RespValue::Array(Some(items))
            }
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zdiff(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'zdiff' command");
    }

    let numkeys: usize = match std::str::from_utf8(&args[0])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) if n > 0 => n,
        _ => return RespValue::error("value is not an integer or out of range"),
    };

    if args.len() < 1 + numkeys {
        return RespValue::error("wrong number of arguments for 'zdiff' command");
    }

    let keys: Vec<&str> = match args[1..1 + numkeys]
        .iter()
        .map(|a| std::str::from_utf8(a))
        .collect::<std::result::Result<Vec<_>, _>>()
    {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let with_scores = args.get(1 + numkeys)
        .map(|a| String::from_utf8_lossy(a).to_uppercase() == "WITHSCORES")
        .unwrap_or(false);

    match db.zdiff(&keys, with_scores) {
        Ok(members) => {
            if with_scores {
                let mut items = Vec::with_capacity(members.len() * 2);
                for m in members {
                    items.push(RespValue::BulkString(Some(m.member)));
                    items.push(RespValue::BulkString(Some(m.score.to_string().into_bytes())));
                }
                RespValue::Array(Some(items))
            } else {
                let items: Vec<RespValue> = members
                    .into_iter()
                    .map(|m| RespValue::BulkString(Some(m.member)))
                    .collect();
                RespValue::Array(Some(items))
            }
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zdiffstore(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'zdiffstore' command");
    }

    let destination = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid destination key"),
    };

    let numkeys: usize = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) if n > 0 => n,
        _ => return RespValue::error("value is not an integer or out of range"),
    };

    if args.len() < 2 + numkeys {
        return RespValue::error("wrong number of arguments for 'zdiffstore' command");
    }

    let keys: Vec<&str> = match args[2..2 + numkeys]
        .iter()
        .map(|a| std::str::from_utf8(a))
        .collect::<std::result::Result<Vec<_>, _>>()
    {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.zdiffstore(destination, &keys) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zrangestore(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 4 {
        return RespValue::error("wrong number of arguments for 'zrangestore' command");
    }

    let destination = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid destination key"),
    };

    let source = match std::str::from_utf8(&args[1]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid source key"),
    };

    let arg2_str = match std::str::from_utf8(&args[2]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid argument"),
    };
    let arg3_str = match std::str::from_utf8(&args[3]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid argument"),
    };

    // Parse optional flags: BYSCORE, BYLEX, REV, LIMIT
    let mut by_score = false;
    let mut by_lex = false;
    let mut rev = false;
    let mut limit_offset: Option<i64> = None;
    let mut limit_count: Option<i64> = None;

    let mut i = 4;
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s,
            Err(_) => return RespValue::error("invalid option"),
        };
        if opt.eq_ignore_ascii_case("BYSCORE") {
            by_score = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case("BYLEX") {
            by_lex = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case("REV") {
            rev = true;
            i += 1;
        } else if opt.eq_ignore_ascii_case("LIMIT") {
            if i + 2 >= args.len() {
                return RespValue::error("syntax error in LIMIT");
            }
            limit_offset = match std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(v) => Some(v),
                None => return RespValue::error("value is not an integer or out of range"),
            };
            limit_count = match std::str::from_utf8(&args[i + 2])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(v) => Some(v),
                None => return RespValue::error("value is not an integer or out of range"),
            };
            i += 3;
        } else {
            return RespValue::error(format!("syntax error, unexpected token '{}'", opt));
        }
    }

    if by_score && by_lex {
        return RespValue::error("BYSCORE and BYLEX options are not compatible");
    }

    // Fetch members from source using the appropriate method
    let members: Vec<ZMember> = if by_score {
        let (min_str, max_str) = if rev {
            (arg3_str, arg2_str)
        } else {
            (arg2_str, arg3_str)
        };
        let (min, min_inclusive) = match parse_score_bound(min_str) {
            Some(v) => v,
            None => return RespValue::error("min or max is not a float"),
        };
        let (max, max_inclusive) = match parse_score_bound(max_str) {
            Some(v) => v,
            None => return RespValue::error("min or max is not a float"),
        };
        let result = if rev {
            db.zrevrangebyscore_ex(source, max, max_inclusive, min, min_inclusive, limit_offset, limit_count)
        } else {
            db.zrangebyscore_ex(source, min, min_inclusive, max, max_inclusive, limit_offset, limit_count)
        };
        match result {
            Ok(m) => m,
            Err(KvError::WrongType) => return RespValue::wrong_type(),
            Err(e) => return RespValue::error(e.to_string()),
        }
    } else if by_lex {
        let (min_bound, max_bound) = if rev {
            (arg3_str, arg2_str)
        } else {
            (arg2_str, arg3_str)
        };
        let lex_result = if rev {
            db.zrevrangebylex(source, max_bound, min_bound, limit_offset, limit_count)
        } else {
            db.zrangebylex(source, min_bound, max_bound, limit_offset, limit_count)
        };
        let member_bytes = match lex_result {
            Ok(m) => m,
            Err(KvError::WrongType) => return RespValue::wrong_type(),
            Err(e) => return RespValue::error(e.to_string()),
        };
        // Look up scores for lex members
        let mut zmembers = Vec::with_capacity(member_bytes.len());
        for mb in member_bytes {
            let score = match db.zscore(source, &mb) {
                Ok(Some(s)) => s,
                _ => 0.0,
            };
            zmembers.push(ZMember { score, member: mb });
        }
        zmembers
    } else {
        // Rank-based
        let start: i64 = match arg2_str.parse() {
            Ok(v) => v,
            Err(_) => return RespValue::error("value is not an integer or out of range"),
        };
        let stop: i64 = match arg3_str.parse() {
            Ok(v) => v,
            Err(_) => return RespValue::error("value is not an integer or out of range"),
        };
        let result = if rev {
            db.zrevrange(source, start, stop, true)
        } else {
            db.zrange(source, start, stop, true)
        };
        match result {
            Ok(m) => m,
            Err(KvError::WrongType) => return RespValue::wrong_type(),
            Err(e) => return RespValue::error(e.to_string()),
        }
    };

    // Delete destination and store results
    let _ = db.del(&[destination]);
    if members.is_empty() {
        return RespValue::Integer(0);
    }
    let count = members.len() as i64;
    match db.zadd(destination, &members) {
        Ok(_) => RespValue::Integer(count),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zrevrangebylex(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'zrevrangebylex' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let max = match std::str::from_utf8(&args[1]) {
        Ok(m) => m,
        Err(_) => return RespValue::error("invalid max"),
    };

    let min = match std::str::from_utf8(&args[2]) {
        Ok(m) => m,
        Err(_) => return RespValue::error("invalid min"),
    };

    // Parse optional LIMIT
    let (offset, count) = if args.len() >= 6 {
        let limit_str = String::from_utf8_lossy(&args[3]).to_uppercase();
        if limit_str == "LIMIT" {
            let offset: i64 = match std::str::from_utf8(&args[4]).ok().and_then(|s| s.parse().ok()) {
                Some(o) => o,
                None => return RespValue::error("value is not an integer or out of range"),
            };
            let count: i64 = match std::str::from_utf8(&args[5]).ok().and_then(|s| s.parse().ok()) {
                Some(c) => c,
                None => return RespValue::error("value is not an integer or out of range"),
            };
            (Some(offset), Some(count))
        } else {
            (None, None)
        }
    } else {
        (None, None)
    };

    match db.zrevrangebylex(key, max, min, offset, count) {
        Ok(members) => {
            let items: Vec<RespValue> = members
                .into_iter()
                .map(|m| RespValue::BulkString(Some(m)))
                .collect();
            RespValue::Array(Some(items))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zrandmember(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'zrandmember' command");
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

    let with_scores = args.len() >= 3
        && String::from_utf8_lossy(&args[2]).to_uppercase() == "WITHSCORES";

    match db.zrandmember(key, count, with_scores) {
        Ok(members) => {
            if count.is_none() {
                // No count: return single bulk string or nil
                if members.is_empty() {
                    RespValue::BulkString(None)
                } else {
                    RespValue::BulkString(Some(members[0].member.clone()))
                }
            } else if with_scores {
                let mut items = Vec::with_capacity(members.len() * 2);
                for m in members {
                    items.push(RespValue::BulkString(Some(m.member)));
                    items.push(RespValue::BulkString(Some(m.score.to_string().into_bytes())));
                }
                RespValue::Array(Some(items))
            } else {
                let items: Vec<RespValue> = members
                    .into_iter()
                    .map(|m| RespValue::BulkString(Some(m.member)))
                    .collect();
                RespValue::Array(Some(items))
            }
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) async fn cmd_bzpopmin(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'bzpopmin' command");
    }

    let timeout_arg = &args[args.len() - 1];
    let keys = &args[..args.len() - 1];

    let timeout: f64 = match std::str::from_utf8(timeout_arg)
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(t) => t,
        None => return RespValue::error("timeout is not a float or out of range"),
    };

    if timeout < 0.0 {
        return RespValue::error("timeout is negative");
    }

    let key_strs: Vec<&str> = match keys
        .iter()
        .map(|k| std::str::from_utf8(k))
        .collect::<std::result::Result<Vec<_>, _>>()
    {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.bzpopmin(&key_strs, timeout).await {
        Ok(Some((key, member, score))) => RespValue::Array(Some(vec![
            RespValue::BulkString(Some(key.into_bytes())),
            RespValue::BulkString(Some(member)),
            RespValue::BulkString(Some(score.to_string().into_bytes())),
        ])),
        Ok(None) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) async fn cmd_bzpopmax(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'bzpopmax' command");
    }

    let timeout_arg = &args[args.len() - 1];
    let keys = &args[..args.len() - 1];

    let timeout: f64 = match std::str::from_utf8(timeout_arg)
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(t) => t,
        None => return RespValue::error("timeout is not a float or out of range"),
    };

    if timeout < 0.0 {
        return RespValue::error("timeout is negative");
    }

    let key_strs: Vec<&str> = match keys
        .iter()
        .map(|k| std::str::from_utf8(k))
        .collect::<std::result::Result<Vec<_>, _>>()
    {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.bzpopmax(&key_strs, timeout).await {
        Ok(Some((key, member, score))) => RespValue::Array(Some(vec![
            RespValue::BulkString(Some(key.into_bytes())),
            RespValue::BulkString(Some(member)),
            RespValue::BulkString(Some(score.to_string().into_bytes())),
        ])),
        Ok(None) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

// --- Phase 14.1: Missing sorted set command handlers ---

pub(crate) fn cmd_zpopmin(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() || args.len() > 2 {
        return RespValue::error("wrong number of arguments for 'zpopmin' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let count = if args.len() == 2 {
        match std::str::from_utf8(&args[1])
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
        {
            Some(c) => Some(c),
            None => return RespValue::error("value is not an integer or out of range"),
        }
    } else {
        None
    };

    match db.zpopmin(key, count) {
        Ok(members) => {
            let mut result = Vec::new();
            for (member, score) in members {
                result.push(RespValue::BulkString(Some(member)));
                result.push(RespValue::BulkString(Some(score.to_string().into_bytes())));
            }
            RespValue::Array(Some(result))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zpopmax(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() || args.len() > 2 {
        return RespValue::error("wrong number of arguments for 'zpopmax' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let count = if args.len() == 2 {
        match std::str::from_utf8(&args[1])
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
        {
            Some(c) => Some(c),
            None => return RespValue::error("value is not an integer or out of range"),
        }
    } else {
        None
    };

    match db.zpopmax(key, count) {
        Ok(members) => {
            let mut result = Vec::new();
            for (member, score) in members {
                result.push(RespValue::BulkString(Some(member)));
                result.push(RespValue::BulkString(Some(score.to_string().into_bytes())));
            }
            RespValue::Array(Some(result))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zrevrangebyscore(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'zrevrangebyscore' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    // Note: ZREVRANGEBYSCORE has max first, min second (reversed from ZRANGEBYSCORE)
    let max_str = match std::str::from_utf8(&args[1]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid max score"),
    };
    let (max, max_inclusive) = match parse_score_bound(max_str) {
        Some(v) => v,
        None => return RespValue::error("min or max is not a float"),
    };

    let min_str = match std::str::from_utf8(&args[2]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid min score"),
    };
    let (min, min_inclusive) = match parse_score_bound(min_str) {
        Some(v) => v,
        None => return RespValue::error("min or max is not a float"),
    };

    let mut offset: Option<i64> = None;
    let mut count: Option<i64> = None;
    let mut with_scores = false;

    let mut i = 3;
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s,
            Err(_) => return RespValue::error("invalid option"),
        };
        if opt.eq_ignore_ascii_case("LIMIT") {
            if i + 2 >= args.len() {
                return RespValue::error("syntax error");
            }
            offset = match std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(v) => Some(v),
                None => return RespValue::error("value is not an integer or out of range"),
            };
            count = match std::str::from_utf8(&args[i + 2])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(v) => Some(v),
                None => return RespValue::error("value is not an integer or out of range"),
            };
            i += 3;
        } else if opt.eq_ignore_ascii_case("WITHSCORES") {
            with_scores = true;
            i += 1;
        } else {
            i += 1;
        }
    }

    match db.zrevrangebyscore_ex(key, max, max_inclusive, min, min_inclusive, offset, count) {
        Ok(members) => {
            if with_scores {
                let mut result = Vec::new();
                for m in members {
                    result.push(RespValue::BulkString(Some(m.member)));
                    result.push(RespValue::BulkString(Some(
                        m.score.to_string().into_bytes(),
                    )));
                }
                RespValue::Array(Some(result))
            } else {
                RespValue::Array(Some(
                    members
                        .into_iter()
                        .map(|m| RespValue::BulkString(Some(m.member)))
                        .collect(),
                ))
            }
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zrangebylex(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'zrangebylex' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };
    let min = match std::str::from_utf8(&args[1]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid min"),
    };
    let max = match std::str::from_utf8(&args[2]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid max"),
    };

    let mut offset: Option<i64> = None;
    let mut count: Option<i64> = None;

    let mut i = 3;
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s,
            Err(_) => return RespValue::error("invalid option"),
        };
        if opt.eq_ignore_ascii_case("LIMIT") {
            if i + 2 >= args.len() {
                return RespValue::error("syntax error");
            }
            offset = match std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(v) => Some(v),
                None => return RespValue::error("value is not an integer or out of range"),
            };
            count = match std::str::from_utf8(&args[i + 2])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(v) => Some(v),
                None => return RespValue::error("value is not an integer or out of range"),
            };
            i += 3;
        } else {
            i += 1;
        }
    }

    match db.zrangebylex(key, min, max, offset, count) {
        Ok(members) => RespValue::Array(Some(
            members
                .into_iter()
                .map(|m| RespValue::BulkString(Some(m)))
                .collect(),
        )),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zlexcount(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'zlexcount' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };
    let min = match std::str::from_utf8(&args[1]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid min"),
    };
    let max = match std::str::from_utf8(&args[2]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid max"),
    };

    match db.zlexcount(key, min, max) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_zremrangebylex(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'zremrangebylex' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };
    let min = match std::str::from_utf8(&args[1]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid min"),
    };
    let max = match std::str::from_utf8(&args[2]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid max"),
    };

    match db.zremrangebylex(key, min, max) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// ZMSCORE key member [member ...] — Get scores for multiple members
pub(crate) fn cmd_zmscore(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'zmscore' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let results: Vec<RespValue> = args[1..]
        .iter()
        .map(|member| {
            match db.zscore(key, member) {
                Ok(Some(score)) => RespValue::BulkString(Some(score.to_string().into_bytes())),
                Ok(None) => RespValue::null(),
                Err(KvError::WrongType) => RespValue::wrong_type(),
                Err(_) => RespValue::null(),
            }
        })
        .collect();

    RespValue::Array(Some(results))
}

/// ZMPOP numkeys key [key ...] MIN|MAX [COUNT count]
pub(crate) fn cmd_zmpop(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'zmpop' command");
    }

    let numkeys: usize = match std::str::from_utf8(&args[0])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(n) if n > 0 => n,
        _ => return RespValue::error("numkeys can't be non-positive value"),
    };

    if args.len() < 1 + numkeys + 1 {
        return RespValue::error("wrong number of arguments for 'zmpop' command");
    }

    let keys: Vec<&str> = match args[1..1 + numkeys]
        .iter()
        .map(|a| std::str::from_utf8(a))
        .collect::<std::result::Result<Vec<_>, _>>()
    {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let min_or_max_str = String::from_utf8_lossy(&args[1 + numkeys]).to_uppercase();
    let min_or_max = match min_or_max_str.as_str() {
        "MIN" | "MAX" => min_or_max_str.as_str(),
        _ => return RespValue::error("syntax error"),
    };

    let mut count: usize = 1;
    let remaining = &args[2 + numkeys..];
    if remaining.len() == 2 {
        let kw = String::from_utf8_lossy(&remaining[0]).to_uppercase();
        if kw == "COUNT" {
            match std::str::from_utf8(&remaining[1])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(c) if c > 0 => count = c,
                Some(_) => return RespValue::error("COUNT value is not a positive value"),
                None => return RespValue::error("value is not an integer or out of range"),
            };
        } else {
            return RespValue::error("syntax error");
        }
    } else if !remaining.is_empty() {
        return RespValue::error("syntax error");
    }

    match db.zmpop(&keys, min_or_max, count) {
        Ok(Some((key, members))) => {
            let member_arrays: Vec<RespValue> = members.into_iter()
                .map(|(member, score)| RespValue::Array(Some(vec![
                    RespValue::BulkString(Some(member)),
                    RespValue::BulkString(Some(score.to_string().into_bytes())),
                ])))
                .collect();
            RespValue::Array(Some(vec![
                RespValue::BulkString(Some(key.into_bytes())),
                RespValue::Array(Some(member_arrays)),
            ]))
        }
        Ok(None) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}
