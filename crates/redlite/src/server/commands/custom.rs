//! Custom command handlers

use crate::db::Db;
use crate::resp::RespValue;

// --- Session 11: Custom command handlers ---

pub(crate) fn cmd_vacuum(db: &Db) -> RespValue {
    match db.vacuum() {
        Ok(deleted) => RespValue::Integer(deleted),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_keyinfo(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'keyinfo' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.keyinfo(key) {
        Ok(Some(info)) => {
            // Return as array of field-value pairs (like HGETALL)
            RespValue::Array(Some(vec![
                RespValue::BulkString(Some(b"type".to_vec())),
                RespValue::BulkString(Some(info.key_type.as_str().as_bytes().to_vec())),
                RespValue::BulkString(Some(b"ttl".to_vec())),
                RespValue::Integer(info.ttl),
                RespValue::BulkString(Some(b"created_at".to_vec())),
                RespValue::Integer(info.created_at),
                RespValue::BulkString(Some(b"updated_at".to_vec())),
                RespValue::Integer(info.updated_at),
            ]))
        }
        Ok(None) => RespValue::null(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_autovacuum(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        // Return current state: enabled and interval
        let enabled = if db.autovacuum_enabled() { "ON" } else { "OFF" };
        let interval = db.autovacuum_interval();
        return RespValue::Array(Some(vec![
            RespValue::BulkString(Some(b"enabled".to_vec())),
            RespValue::BulkString(Some(enabled.as_bytes().to_vec())),
            RespValue::BulkString(Some(b"interval_ms".to_vec())),
            RespValue::Integer(interval),
        ]));
    }

    let arg = match std::str::from_utf8(&args[0]) {
        Ok(s) => s.to_uppercase(),
        Err(_) => return RespValue::error("invalid argument"),
    };

    match arg.as_str() {
        "ON" | "1" | "TRUE" => {
            db.set_autovacuum(true);
            RespValue::ok()
        }
        "OFF" | "0" | "FALSE" => {
            db.set_autovacuum(false);
            RespValue::ok()
        }
        "INTERVAL" => {
            // AUTOVACUUM INTERVAL <ms>
            if args.len() != 2 {
                return RespValue::error("AUTOVACUUM INTERVAL requires a value in milliseconds");
            }
            let interval_str = match std::str::from_utf8(&args[1]) {
                Ok(s) => s,
                Err(_) => return RespValue::error("invalid interval value"),
            };
            match interval_str.parse::<i64>() {
                Ok(ms) => {
                    db.set_autovacuum_interval(ms);
                    RespValue::ok()
                }
                Err(_) => RespValue::error("interval must be an integer (milliseconds)"),
            }
        }
        _ => RespValue::error("argument must be ON, OFF, or INTERVAL <ms>"),
    }
}

pub(crate) fn cmd_history(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("HISTORY subcommand required");
    }

    let subcommand = match std::str::from_utf8(&args[0]) {
        Ok(s) => s.to_uppercase(),
        Err(_) => return RespValue::error("invalid subcommand"),
    };

    match subcommand.as_str() {
        "HELP" => return RespValue::Array(Some(vec![
            RespValue::from_string("HISTORY <subcommand> [<arg> ...]. Subcommands are:".to_string()),
            RespValue::from_string("CLEAR <key>".to_string()),
            RespValue::from_string("    Clear all history entries for a key.".to_string()),
            RespValue::from_string("DISABLE <GLOBAL|DATABASE|KEY> [<arg>]".to_string()),
            RespValue::from_string("    Disable history tracking at the given level.".to_string()),
            RespValue::from_string("ENABLE <GLOBAL|DATABASE|KEY> [<arg>] [TIME <ms>|COUNT <n>]".to_string()),
            RespValue::from_string("    Enable history tracking at the given level with optional retention.".to_string()),
            RespValue::from_string("GET <key> [LIMIT <n>]".to_string()),
            RespValue::from_string("    Get history entries for a key.".to_string()),
            RespValue::from_string("GET_AT <key> <timestamp>".to_string()),
            RespValue::from_string("    Get the value of a key at a specific point in time.".to_string()),
            RespValue::from_string("KEYS [<pattern>]".to_string()),
            RespValue::from_string("    List all keys with history entries.".to_string()),
            RespValue::from_string("PRUNE BEFORE <timestamp>".to_string()),
            RespValue::from_string("    Delete history entries older than the given timestamp.".to_string()),
            RespValue::from_string("STATS [<key>]".to_string()),
            RespValue::from_string("    Return statistics about stored history.".to_string()),
            RespValue::from_string("HELP".to_string()),
            RespValue::from_string("    Print this help message.".to_string()),
        ])),
        "ENABLE" => {
            if args.len() < 2 {
                return RespValue::error("HISTORY ENABLE requires level (GLOBAL|DATABASE|KEY)");
            }

            let level = match std::str::from_utf8(&args[1]) {
                Ok(s) => s.to_uppercase(),
                Err(_) => return RespValue::error("invalid level"),
            };

            let retention = if args.len() >= 4 {
                let ret_type = match std::str::from_utf8(&args[2]) {
                    Ok(s) => s.to_uppercase(),
                    Err(_) => return RespValue::error("invalid retention type"),
                };

                let ret_value: i64 = match std::str::from_utf8(&args[3])
                    .ok()
                    .and_then(|s| s.parse().ok())
                {
                    Some(v) => v,
                    None => return RespValue::error("retention value must be an integer"),
                };

                match ret_type.as_str() {
                    "TIME" => crate::types::RetentionType::Time(ret_value),
                    "COUNT" => crate::types::RetentionType::Count(ret_value),
                    _ => return RespValue::error("retention type must be TIME or COUNT"),
                }
            } else {
                crate::types::RetentionType::Unlimited
            };

            match level.as_str() {
                "GLOBAL" => {
                    if let Err(e) = db.history_enable_global(retention) {
                        return RespValue::error(format!("history enable failed: {}", e));
                    }
                    RespValue::ok()
                }
                "DATABASE" => {
                    if args.len() < 3 {
                        return RespValue::error(
                            "HISTORY ENABLE DATABASE requires database number",
                        );
                    }
                    let db_num: i32 = match std::str::from_utf8(&args[2])
                        .ok()
                        .and_then(|s| s.parse().ok())
                    {
                        Some(n) => n,
                        None => return RespValue::error("database number must be an integer"),
                    };
                    if let Err(e) = db.history_enable_database(db_num, retention) {
                        return RespValue::error(format!("history enable failed: {}", e));
                    }
                    RespValue::ok()
                }
                "KEY" => {
                    if args.len() < 3 {
                        return RespValue::error("HISTORY ENABLE KEY requires key name");
                    }
                    let key = match std::str::from_utf8(&args[2]) {
                        Ok(k) => k,
                        Err(_) => return RespValue::error("invalid key"),
                    };
                    if let Err(e) = db.history_enable_key(key, retention) {
                        return RespValue::error(format!("history enable failed: {}", e));
                    }
                    RespValue::ok()
                }
                _ => RespValue::error("level must be GLOBAL, DATABASE, or KEY"),
            }
        }
        "DISABLE" => {
            if args.len() < 2 {
                return RespValue::error("HISTORY DISABLE requires level (GLOBAL|DATABASE|KEY)");
            }

            let level = match std::str::from_utf8(&args[1]) {
                Ok(s) => s.to_uppercase(),
                Err(_) => return RespValue::error("invalid level"),
            };

            match level.as_str() {
                "GLOBAL" => {
                    if let Err(e) = db.history_disable_global() {
                        return RespValue::error(format!("history disable failed: {}", e));
                    }
                    RespValue::ok()
                }
                "DATABASE" => {
                    if args.len() < 3 {
                        return RespValue::error(
                            "HISTORY DISABLE DATABASE requires database number",
                        );
                    }
                    let db_num: i32 = match std::str::from_utf8(&args[2])
                        .ok()
                        .and_then(|s| s.parse().ok())
                    {
                        Some(n) => n,
                        None => return RespValue::error("database number must be an integer"),
                    };
                    if let Err(e) = db.history_disable_database(db_num) {
                        return RespValue::error(format!("history disable failed: {}", e));
                    }
                    RespValue::ok()
                }
                "KEY" => {
                    if args.len() < 3 {
                        return RespValue::error("HISTORY DISABLE KEY requires key name");
                    }
                    let key = match std::str::from_utf8(&args[2]) {
                        Ok(k) => k,
                        Err(_) => return RespValue::error("invalid key"),
                    };
                    if let Err(e) = db.history_disable_key(key) {
                        return RespValue::error(format!("history disable failed: {}", e));
                    }
                    RespValue::ok()
                }
                _ => RespValue::error("level must be GLOBAL, DATABASE, or KEY"),
            }
        }
        "GET" => {
            if args.len() < 2 {
                return RespValue::error("HISTORY GET requires key");
            }
            let key = match std::str::from_utf8(&args[1]) {
                Ok(k) => k,
                Err(_) => return RespValue::error("invalid key"),
            };

            let limit = if let Some(idx) = args.iter().position(|a| {
                std::str::from_utf8(a)
                    .map(|s| s.to_uppercase() == "LIMIT")
                    .unwrap_or(false)
            }) {
                if idx + 1 < args.len() {
                    std::str::from_utf8(&args[idx + 1])
                        .ok()
                        .and_then(|s| s.parse().ok())
                } else {
                    None
                }
            } else {
                None
            };

            match db.history_get(key, limit, None, None) {
                Ok(entries) => {
                    let resp_entries: Vec<RespValue> = entries
                        .into_iter()
                        .map(|e| {
                            RespValue::Array(Some(vec![
                                RespValue::BulkString(Some(e.key.as_bytes().to_vec())),
                                RespValue::Integer(e.version_num),
                                RespValue::Integer(e.timestamp_ms),
                                RespValue::BulkString(Some(e.operation.as_bytes().to_vec())),
                            ]))
                        })
                        .collect();
                    RespValue::Array(Some(resp_entries))
                }
                Err(e) => RespValue::error(format!("history get failed: {}", e)),
            }
        }
        "STATS" => {
            let key = args.get(1).and_then(|k| std::str::from_utf8(k).ok());
            match db.history_stats(key) {
                Ok(stats) => RespValue::Array(Some(vec![
                    RespValue::BulkString(Some(b"total_entries".to_vec())),
                    RespValue::Integer(stats.total_entries),
                    RespValue::BulkString(Some(b"oldest_timestamp".to_vec())),
                    stats
                        .oldest_timestamp
                        .map(RespValue::Integer)
                        .unwrap_or_else(RespValue::null),
                    RespValue::BulkString(Some(b"newest_timestamp".to_vec())),
                    stats
                        .newest_timestamp
                        .map(RespValue::Integer)
                        .unwrap_or_else(RespValue::null),
                    RespValue::BulkString(Some(b"storage_bytes".to_vec())),
                    RespValue::Integer(stats.storage_bytes),
                ])),
                Err(e) => RespValue::error(format!("history stats failed: {}", e)),
            }
        }
        "CLEAR" => {
            if args.len() < 2 {
                return RespValue::error("HISTORY CLEAR requires key");
            }
            let key = match std::str::from_utf8(&args[1]) {
                Ok(k) => k,
                Err(_) => return RespValue::error("invalid key"),
            };

            match db.history_clear_key(key, None) {
                Ok(count) => RespValue::Integer(count),
                Err(e) => RespValue::error(format!("history clear failed: {}", e)),
            }
        }
        "PRUNE" => {
            if args.len() < 3 {
                return RespValue::error("HISTORY PRUNE requires BEFORE <timestamp>");
            }
            let before_str = match std::str::from_utf8(&args[2]) {
                Ok(s) => s,
                Err(_) => return RespValue::error("invalid timestamp"),
            };
            let before: i64 = match before_str.parse() {
                Ok(t) => t,
                Err(_) => return RespValue::error("timestamp must be an integer"),
            };

            match db.history_prune(before) {
                Ok(count) => RespValue::Integer(count),
                Err(e) => RespValue::error(format!("history prune failed: {}", e)),
            }
        }
        "GET_AT" => {
            // HISTORY GET_AT key timestamp
            if args.len() < 3 {
                return RespValue::error("HISTORY GET_AT requires key and timestamp");
            }
            let key = match std::str::from_utf8(&args[1]) {
                Ok(k) => k,
                Err(_) => return RespValue::error("invalid key"),
            };
            let timestamp: i64 = match std::str::from_utf8(&args[2])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(t) => t,
                None => return RespValue::error("timestamp must be an integer"),
            };

            match db.history_get_at(key, timestamp) {
                Ok(Some(data)) => RespValue::BulkString(Some(data)),
                Ok(None) => RespValue::null(),
                Err(e) => RespValue::error(format!("history get_at failed: {}", e)),
            }
        }
        "KEYS" => {
            // HISTORY KEYS [pattern]
            let pattern = args.get(1).and_then(|p| std::str::from_utf8(p).ok());

            match db.history_list_keys(pattern) {
                Ok(keys) => {
                    let resp: Vec<RespValue> = keys
                        .into_iter()
                        .map(|k| RespValue::BulkString(Some(k.into_bytes())))
                        .collect();
                    RespValue::Array(Some(resp))
                }
                Err(e) => RespValue::error(format!("history keys failed: {}", e)),
            }
        }
        _ => RespValue::error(format!("unknown history subcommand '{}'", subcommand)),
    }
}

pub(crate) fn cmd_fts(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("FTS subcommand required");
    }

    let subcommand = match std::str::from_utf8(&args[0]) {
        Ok(s) => s.to_uppercase(),
        Err(_) => return RespValue::error("invalid subcommand"),
    };

    match subcommand.as_str() {
        "HELP" => return RespValue::Array(Some(vec![
            RespValue::from_string("FTS <subcommand> [<arg> ...]. Subcommands are:".to_string()),
            RespValue::from_string("DISABLE <GLOBAL|DATABASE|PATTERN|KEY> [<arg>]".to_string()),
            RespValue::from_string("    Disable full-text search indexing at the given level.".to_string()),
            RespValue::from_string("ENABLE <GLOBAL|DATABASE|PATTERN|KEY> [<arg>]".to_string()),
            RespValue::from_string("    Enable full-text search indexing at the given level.".to_string()),
            RespValue::from_string("INFO".to_string()),
            RespValue::from_string("    Return statistics about the full-text search index.".to_string()),
            RespValue::from_string("REINDEX <key>".to_string()),
            RespValue::from_string("    Re-index a specific key.".to_string()),
            RespValue::from_string("SEARCH <query> [LIMIT <n>] [HIGHLIGHT]".to_string()),
            RespValue::from_string("    Search the full-text index.".to_string()),
            RespValue::from_string("HELP".to_string()),
            RespValue::from_string("    Print this help message.".to_string()),
        ])),
        "ENABLE" => {
            if args.len() < 2 {
                return RespValue::error("FTS ENABLE requires level (GLOBAL|DATABASE|PATTERN|KEY)");
            }
            let level = match std::str::from_utf8(&args[1]) {
                Ok(s) => s.to_uppercase(),
                Err(_) => return RespValue::error("invalid level"),
            };
            match level.as_str() {
                "GLOBAL" => match db.fts_enable_global() {
                    Ok(()) => RespValue::ok(),
                    Err(e) => RespValue::error(e.to_string()),
                },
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
                    match db.fts_enable_database(db_num) {
                        Ok(()) => RespValue::ok(),
                        Err(e) => RespValue::error(e.to_string()),
                    }
                }
                "PATTERN" => {
                    if args.len() < 3 {
                        return RespValue::error("FTS ENABLE PATTERN requires pattern");
                    }
                    let pattern = match std::str::from_utf8(&args[2]) {
                        Ok(p) => p,
                        Err(_) => return RespValue::error("invalid pattern"),
                    };
                    match db.fts_enable_pattern(pattern) {
                        Ok(()) => RespValue::ok(),
                        Err(e) => RespValue::error(e.to_string()),
                    }
                }
                "KEY" => {
                    if args.len() < 3 {
                        return RespValue::error("FTS ENABLE KEY requires key name");
                    }
                    let key = match std::str::from_utf8(&args[2]) {
                        Ok(k) => k,
                        Err(_) => return RespValue::error("invalid key"),
                    };
                    match db.fts_enable_key(key) {
                        Ok(()) => RespValue::ok(),
                        Err(e) => RespValue::error(e.to_string()),
                    }
                }
                _ => RespValue::error("level must be GLOBAL, DATABASE, PATTERN, or KEY"),
            }
        }
        "DISABLE" => {
            if args.len() < 2 {
                return RespValue::error("FTS DISABLE requires level (GLOBAL|DATABASE|PATTERN|KEY)");
            }
            let level = match std::str::from_utf8(&args[1]) {
                Ok(s) => s.to_uppercase(),
                Err(_) => return RespValue::error("invalid level"),
            };
            match level.as_str() {
                "GLOBAL" => match db.fts_disable_global() {
                    Ok(()) => RespValue::ok(),
                    Err(e) => RespValue::error(e.to_string()),
                },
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
                    match db.fts_disable_database(db_num) {
                        Ok(()) => RespValue::ok(),
                        Err(e) => RespValue::error(e.to_string()),
                    }
                }
                "PATTERN" => {
                    if args.len() < 3 {
                        return RespValue::error("FTS DISABLE PATTERN requires pattern");
                    }
                    let pattern = match std::str::from_utf8(&args[2]) {
                        Ok(p) => p,
                        Err(_) => return RespValue::error("invalid pattern"),
                    };
                    match db.fts_disable_pattern(pattern) {
                        Ok(()) => RespValue::ok(),
                        Err(e) => RespValue::error(e.to_string()),
                    }
                }
                "KEY" => {
                    if args.len() < 3 {
                        return RespValue::error("FTS DISABLE KEY requires key name");
                    }
                    let key = match std::str::from_utf8(&args[2]) {
                        Ok(k) => k,
                        Err(_) => return RespValue::error("invalid key"),
                    };
                    match db.fts_disable_key(key) {
                        Ok(()) => RespValue::ok(),
                        Err(e) => RespValue::error(e.to_string()),
                    }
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
            let mut limit = None;
            let mut highlight = false;
            let mut i = 2;
            while i < args.len() {
                let arg = match std::str::from_utf8(&args[i]) {
                    Ok(s) => s.to_uppercase(),
                    Err(_) => { i += 1; continue; }
                };
                match arg.as_str() {
                    "LIMIT" if i + 1 < args.len() => {
                        limit = std::str::from_utf8(&args[i + 1])
                            .ok()
                            .and_then(|s| s.parse().ok());
                        i += 2;
                    }
                    "HIGHLIGHT" => { highlight = true; i += 1; }
                    _ => { i += 1; }
                }
            }
            match db.fts_search(query, limit, highlight) {
                Ok(results) => {
                    let resp: Vec<RespValue> = results
                        .into_iter()
                        .map(|r| {
                            let mut entry = vec![
                                RespValue::BulkString(Some(r.key.into_bytes())),
                                RespValue::BulkString(Some(r.content)),
                                RespValue::BulkString(Some(format!("{}", r.rank).into_bytes())),
                            ];
                            if let Some(snippet) = r.snippet {
                                entry.push(RespValue::BulkString(Some(snippet.into_bytes())));
                            }
                            RespValue::Array(Some(entry))
                        })
                        .collect();
                    RespValue::Array(Some(resp))
                }
                Err(e) => RespValue::error(format!("fts search failed: {}", e)),
            }
        }
        "REINDEX" => {
            if args.len() < 2 {
                return RespValue::error("FTS REINDEX requires key");
            }
            let key = match std::str::from_utf8(&args[1]) {
                Ok(k) => k,
                Err(_) => return RespValue::error("invalid key"),
            };
            match db.fts_reindex_key(key) {
                Ok(reindexed) => RespValue::Integer(if reindexed { 1 } else { 0 }),
                Err(e) => RespValue::error(format!("fts reindex failed: {}", e)),
            }
        }
        "INFO" => {
            match db.fts_info() {
                Ok(stats) => RespValue::Array(Some(vec![
                    RespValue::BulkString(Some(b"indexed_keys".to_vec())),
                    RespValue::Integer(stats.indexed_keys),
                    RespValue::BulkString(Some(b"total_tokens".to_vec())),
                    RespValue::Integer(stats.total_tokens),
                    RespValue::BulkString(Some(b"storage_bytes".to_vec())),
                    RespValue::Integer(stats.storage_bytes),
                ])),
                Err(e) => RespValue::error(format!("fts info failed: {}", e)),
            }
        }
        _ => RespValue::error(format!("unknown FTS subcommand '{}'", subcommand)),
    }
}

