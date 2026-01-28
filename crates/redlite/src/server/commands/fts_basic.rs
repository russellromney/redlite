//! FTS basic command handlers

use crate::db::Db;
use crate::resp::RespValue;

// --- Session 24.1: FTS command handlers ---

pub(crate) fn cmd_fts(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("FTS subcommand required (ENABLE|DISABLE|SEARCH|INFO|REINDEX)");
    }

    let subcommand = match std::str::from_utf8(&args[0]) {
        Ok(s) => s.to_uppercase(),
        Err(_) => return RespValue::error("invalid subcommand"),
    };

    match subcommand.as_str() {
        "ENABLE" => {
            if args.len() < 2 {
                return RespValue::error("FTS ENABLE requires level (GLOBAL|DATABASE|PATTERN|KEY)");
            }

            let level = match std::str::from_utf8(&args[1]) {
                Ok(s) => s.to_uppercase(),
                Err(_) => return RespValue::error("invalid level"),
            };

            match level.as_str() {
                "GLOBAL" => {
                    if let Err(e) = db.fts_enable_global() {
                        return RespValue::error(format!("FTS enable failed: {}", e));
                    }
                    RespValue::ok()
                }
                "DATABASE" => {
                    if args.len() < 3 {
                        return RespValue::error("FTS ENABLE DATABASE requires database number");
                    }
                    let db_num: i32 = match std::str::from_utf8(&args[2])
                        .ok()
                        .and_then(|s| s.parse().ok())
                    {
                        Some(n) => n,
                        None => return RespValue::error("database number must be an integer"),
                    };
                    if let Err(e) = db.fts_enable_database(db_num) {
                        return RespValue::error(format!("FTS enable failed: {}", e));
                    }
                    RespValue::ok()
                }
                "PATTERN" => {
                    if args.len() < 3 {
                        return RespValue::error("FTS ENABLE PATTERN requires pattern");
                    }
                    let pattern = match std::str::from_utf8(&args[2]) {
                        Ok(p) => p,
                        Err(_) => return RespValue::error("invalid pattern"),
                    };
                    if let Err(e) = db.fts_enable_pattern(pattern) {
                        return RespValue::error(format!("FTS enable failed: {}", e));
                    }
                    RespValue::ok()
                }
                "KEY" => {
                    if args.len() < 3 {
                        return RespValue::error("FTS ENABLE KEY requires key name");
                    }
                    let key = match std::str::from_utf8(&args[2]) {
                        Ok(k) => k,
                        Err(_) => return RespValue::error("invalid key"),
                    };
                    if let Err(e) = db.fts_enable_key(key) {
                        return RespValue::error(format!("FTS enable failed: {}", e));
                    }
                    RespValue::ok()
                }
                _ => RespValue::error("level must be GLOBAL, DATABASE, PATTERN, or KEY"),
            }
        }
        "DISABLE" => {
            if args.len() < 2 {
                return RespValue::error(
                    "FTS DISABLE requires level (GLOBAL|DATABASE|PATTERN|KEY)",
                );
            }

            let level = match std::str::from_utf8(&args[1]) {
                Ok(s) => s.to_uppercase(),
                Err(_) => return RespValue::error("invalid level"),
            };

            match level.as_str() {
                "GLOBAL" => {
                    if let Err(e) = db.fts_disable_global() {
                        return RespValue::error(format!("FTS disable failed: {}", e));
                    }
                    RespValue::ok()
                }
                "DATABASE" => {
                    if args.len() < 3 {
                        return RespValue::error("FTS DISABLE DATABASE requires database number");
                    }
                    let db_num: i32 = match std::str::from_utf8(&args[2])
                        .ok()
                        .and_then(|s| s.parse().ok())
                    {
                        Some(n) => n,
                        None => return RespValue::error("database number must be an integer"),
                    };
                    if let Err(e) = db.fts_disable_database(db_num) {
                        return RespValue::error(format!("FTS disable failed: {}", e));
                    }
                    RespValue::ok()
                }
                "PATTERN" => {
                    if args.len() < 3 {
                        return RespValue::error("FTS DISABLE PATTERN requires pattern");
                    }
                    let pattern = match std::str::from_utf8(&args[2]) {
                        Ok(p) => p,
                        Err(_) => return RespValue::error("invalid pattern"),
                    };
                    if let Err(e) = db.fts_disable_pattern(pattern) {
                        return RespValue::error(format!("FTS disable failed: {}", e));
                    }
                    RespValue::ok()
                }
                "KEY" => {
                    if args.len() < 3 {
                        return RespValue::error("FTS DISABLE KEY requires key name");
                    }
                    let key = match std::str::from_utf8(&args[2]) {
                        Ok(k) => k,
                        Err(_) => return RespValue::error("invalid key"),
                    };
                    if let Err(e) = db.fts_disable_key(key) {
                        return RespValue::error(format!("FTS disable failed: {}", e));
                    }
                    RespValue::ok()
                }
                _ => RespValue::error("level must be GLOBAL, DATABASE, PATTERN, or KEY"),
            }
        }
        "SEARCH" => {
            if args.len() < 2 {
                return RespValue::error("FTS SEARCH requires query");
            }
            let query = match std::str::from_utf8(&args[1]) {
                Ok(q) => q,
                Err(_) => return RespValue::error("invalid query"),
            };

            // Parse optional LIMIT and HIGHLIGHT
            let mut limit: Option<i64> = None;
            let mut highlight = false;
            let mut i = 2;
            while i < args.len() {
                let arg = match std::str::from_utf8(&args[i]) {
                    Ok(s) => s.to_uppercase(),
                    Err(_) => {
                        i += 1;
                        continue;
                    }
                };
                match arg.as_str() {
                    "LIMIT" => {
                        if i + 1 < args.len() {
                            limit = std::str::from_utf8(&args[i + 1])
                                .ok()
                                .and_then(|s| s.parse().ok());
                            i += 2;
                        } else {
                            i += 1;
                        }
                    }
                    "HIGHLIGHT" => {
                        highlight = true;
                        i += 1;
                    }
                    _ => i += 1,
                }
            }

            match db.fts_search(query, limit, highlight) {
                Ok(results) => {
                    let resp_results: Vec<RespValue> = results
                        .into_iter()
                        .map(|r| {
                            let mut entry = vec![
                                RespValue::BulkString(Some(b"key".to_vec())),
                                RespValue::BulkString(Some(r.key.as_bytes().to_vec())),
                                RespValue::BulkString(Some(b"rank".to_vec())),
                                RespValue::BulkString(Some(r.rank.to_string().as_bytes().to_vec())),
                            ];
                            if let Some(snippet) = r.snippet {
                                entry.push(RespValue::BulkString(Some(b"snippet".to_vec())));
                                entry
                                    .push(RespValue::BulkString(Some(snippet.as_bytes().to_vec())));
                            }
                            RespValue::Array(Some(entry))
                        })
                        .collect();
                    RespValue::Array(Some(resp_results))
                }
                Err(e) => RespValue::error(format!("FTS search failed: {}", e)),
            }
        }
        "INFO" => match db.fts_info() {
            Ok(stats) => {
                let configs: Vec<RespValue> = stats
                    .configs
                    .iter()
                    .map(|c| {
                        RespValue::Array(Some(vec![
                            RespValue::BulkString(Some(b"level".to_vec())),
                            RespValue::BulkString(Some(c.level.as_str().as_bytes().to_vec())),
                            RespValue::BulkString(Some(b"target".to_vec())),
                            RespValue::BulkString(Some(c.target.as_bytes().to_vec())),
                            RespValue::BulkString(Some(b"enabled".to_vec())),
                            RespValue::Integer(if c.enabled { 1 } else { 0 }),
                        ]))
                    })
                    .collect();

                RespValue::Array(Some(vec![
                    RespValue::BulkString(Some(b"indexed_keys".to_vec())),
                    RespValue::Integer(stats.indexed_keys),
                    RespValue::BulkString(Some(b"storage_bytes".to_vec())),
                    RespValue::Integer(stats.storage_bytes),
                    RespValue::BulkString(Some(b"configs".to_vec())),
                    RespValue::Array(Some(configs)),
                ]))
            }
            Err(e) => RespValue::error(format!("FTS info failed: {}", e)),
        },
        "REINDEX" => {
            if args.len() < 2 {
                return RespValue::error("FTS REINDEX requires key");
            }
            let key = match std::str::from_utf8(&args[1]) {
                Ok(k) => k,
                Err(_) => return RespValue::error("invalid key"),
            };

            match db.fts_reindex_key(key) {
                Ok(reindexed) => {
                    if reindexed {
                        RespValue::ok()
                    } else {
                        RespValue::Integer(0)
                    }
                }
                Err(e) => RespValue::error(format!("FTS reindex failed: {}", e)),
            }
        }
        _ => RespValue::error(format!(
            "unknown FTS subcommand '{}'. Use ENABLE|DISABLE|SEARCH|INFO|REINDEX",
            subcommand
        )),
    }
}

