//! Stream command handlers

use crate::db::Db;
use crate::error::KvError;
use crate::resp::RespValue;
use crate::types::StreamId;

// --- Session 13: Stream command handlers ---

pub(crate) fn cmd_xadd(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 4 {
        return RespValue::error("wrong number of arguments for 'xadd' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    // Parse options and find field-value pairs
    let mut i = 1;
    let mut nomkstream = false;
    let mut maxlen: Option<i64> = None;
    let mut minid: Option<StreamId> = None;
    let mut approximate = false;

    // Parse optional flags before the ID
    while i < args.len() {
        let arg = match std::str::from_utf8(&args[i]) {
            Ok(s) => s.to_uppercase(),
            Err(_) => break,
        };

        match arg.as_str() {
            "NOMKSTREAM" => {
                nomkstream = true;
                i += 1;
            }
            "MAXLEN" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                // Check for = or ~
                let next = match std::str::from_utf8(&args[i]) {
                    Ok(s) => s,
                    Err(_) => return RespValue::error("syntax error"),
                };
                if next == "~" {
                    approximate = true;
                    i += 1;
                } else if next == "=" {
                    i += 1;
                }
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                maxlen = match std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse().ok())
                {
                    Some(v) => Some(v),
                    None => return RespValue::error("value is not an integer or out of range"),
                };
                i += 1;
            }
            "MINID" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                // Check for = or ~
                let next = match std::str::from_utf8(&args[i]) {
                    Ok(s) => s,
                    Err(_) => return RespValue::error("syntax error"),
                };
                if next == "~" {
                    approximate = true;
                    i += 1;
                } else if next == "=" {
                    i += 1;
                }
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                let id_str = match std::str::from_utf8(&args[i]) {
                    Ok(s) => s,
                    Err(_) => return RespValue::error("invalid stream ID"),
                };
                minid = match StreamId::parse(id_str) {
                    Some(id) => Some(id),
                    None => return RespValue::error("invalid stream ID"),
                };
                i += 1;
            }
            _ => break, // Not an option, must be ID
        }
    }

    // Now args[i] should be the ID (or *)
    if i >= args.len() {
        return RespValue::error("wrong number of arguments for 'xadd' command");
    }

    let id_str = match std::str::from_utf8(&args[i]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid stream ID"),
    };
    i += 1;

    let id: Option<StreamId> = if id_str == "*" {
        None // Auto-generate
    } else {
        match StreamId::parse(id_str) {
            Some(id) => Some(id),
            None => return RespValue::error("invalid stream ID"),
        }
    };

    // Rest are field-value pairs
    let remaining = &args[i..];
    if remaining.len() < 2 || remaining.len() % 2 != 0 {
        return RespValue::error("wrong number of arguments for 'xadd' command");
    }

    let fields: Vec<(&[u8], &[u8])> = remaining
        .chunks(2)
        .map(|chunk| (chunk[0].as_slice(), chunk[1].as_slice()))
        .collect();

    match db.xadd(key, id, &fields, nomkstream, maxlen, minid, approximate) {
        Ok(Some(entry_id)) => RespValue::BulkString(Some(entry_id.to_string().into_bytes())),
        Ok(None) => RespValue::null(), // NOMKSTREAM and stream doesn't exist
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(KvError::InvalidData) => RespValue::error(
            "The ID specified in XADD is equal or smaller than the target stream top item",
        ),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_xlen(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'xlen' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.xlen(key) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_xrange(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 || args.len() > 5 {
        return RespValue::error("wrong number of arguments for 'xrange' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let start_str = match std::str::from_utf8(&args[1]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid start ID"),
    };
    let start = match StreamId::parse(start_str) {
        Some(id) => id,
        None => return RespValue::error("invalid stream ID"),
    };

    let end_str = match std::str::from_utf8(&args[2]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid end ID"),
    };
    let end = match StreamId::parse(end_str) {
        Some(id) => id,
        None => return RespValue::error("invalid stream ID"),
    };

    // Parse optional COUNT
    let mut count: Option<i64> = None;
    if args.len() >= 5 {
        let opt = match std::str::from_utf8(&args[3]) {
            Ok(s) => s.to_uppercase(),
            Err(_) => return RespValue::error("syntax error"),
        };
        if opt != "COUNT" {
            return RespValue::error("syntax error");
        }
        count = match std::str::from_utf8(&args[4])
            .ok()
            .and_then(|s| s.parse().ok())
        {
            Some(c) => Some(c),
            None => return RespValue::error("value is not an integer or out of range"),
        };
    }

    match db.xrange(key, start, end, count) {
        Ok(entries) => format_stream_entries(&entries),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_xrevrange(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 || args.len() > 5 {
        return RespValue::error("wrong number of arguments for 'xrevrange' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let end_str = match std::str::from_utf8(&args[1]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid end ID"),
    };
    let end = match StreamId::parse(end_str) {
        Some(id) => id,
        None => return RespValue::error("invalid stream ID"),
    };

    let start_str = match std::str::from_utf8(&args[2]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid start ID"),
    };
    let start = match StreamId::parse(start_str) {
        Some(id) => id,
        None => return RespValue::error("invalid stream ID"),
    };

    // Parse optional COUNT
    let mut count: Option<i64> = None;
    if args.len() >= 5 {
        let opt = match std::str::from_utf8(&args[3]) {
            Ok(s) => s.to_uppercase(),
            Err(_) => return RespValue::error("syntax error"),
        };
        if opt != "COUNT" {
            return RespValue::error("syntax error");
        }
        count = match std::str::from_utf8(&args[4])
            .ok()
            .and_then(|s| s.parse().ok())
        {
            Some(c) => Some(c),
            None => return RespValue::error("value is not an integer or out of range"),
        };
    }

    match db.xrevrange(key, end, start, count) {
        Ok(entries) => format_stream_entries(&entries),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) async fn cmd_xread(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'xread' command");
    }

    let mut i = 0;
    let mut count: Option<i64> = None;
    let mut block_timeout_ms: Option<i64> = None;

    // Parse optional COUNT, BLOCK
    while i < args.len() {
        let arg = match std::str::from_utf8(&args[i]) {
            Ok(s) => s.to_uppercase(),
            Err(_) => break,
        };

        match arg.as_str() {
            "COUNT" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                count = match std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse().ok())
                {
                    Some(c) => Some(c),
                    None => return RespValue::error("value is not an integer or out of range"),
                };
                i += 1;
            }
            "BLOCK" => {
                i += 1;
                if i >= args.len() {
                    return RespValue::error("syntax error");
                }
                block_timeout_ms = match std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse().ok())
                {
                    Some(t) => Some(t),
                    None => return RespValue::error("value is not an integer or out of range"),
                };
                i += 1;
            }
            "STREAMS" => {
                i += 1;
                break;
            }
            _ => {
                return RespValue::error("syntax error");
            }
        }
    }

    // Rest is keys... ids...
    let remaining = &args[i..];
    if remaining.is_empty() || remaining.len() % 2 != 0 {
        return RespValue::error("syntax error");
    }

    let half = remaining.len() / 2;
    let key_args = &remaining[..half];
    let id_args = &remaining[half..];

    let keys: Vec<&str> = match key_args
        .iter()
        .map(|k| std::str::from_utf8(k))
        .collect::<std::result::Result<Vec<_>, _>>()
    {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let ids: Vec<StreamId> = match id_args
        .iter()
        .map(|id| {
            let s = std::str::from_utf8(id).ok()?;
            if s == "$" {
                // $ means last ID - for non-blocking, this means "nothing new"
                Some(StreamId::max())
            } else {
                StreamId::parse(s)
            }
        })
        .collect::<Option<Vec<_>>>()
    {
        Some(ids) => ids,
        None => return RespValue::error("invalid stream ID"),
    };

    // Handle blocking variant
    if let Some(timeout_ms) = block_timeout_ms {
        match db.xread_block(&keys, &ids, count, timeout_ms).await {
            Ok(results) => {
                if results.is_empty() {
                    return RespValue::null();
                }
                let mut arr = Vec::new();
                for (key, entries) in results {
                    arr.push(RespValue::Array(Some(vec![
                        RespValue::BulkString(Some(key.into_bytes())),
                        format_stream_entries(&entries),
                    ])));
                }
                RespValue::Array(Some(arr))
            }
            Err(KvError::WrongType) => RespValue::wrong_type(),
            Err(e) => RespValue::error(e.to_string()),
        }
    } else {
        // Non-blocking variant
        match db.xread(&keys, &ids, count) {
            Ok(results) => {
                if results.is_empty() {
                    return RespValue::null();
                }
                let mut arr = Vec::new();
                for (key, entries) in results {
                    arr.push(RespValue::Array(Some(vec![
                        RespValue::BulkString(Some(key.into_bytes())),
                        format_stream_entries(&entries),
                    ])));
                }
                RespValue::Array(Some(arr))
            }
            Err(KvError::WrongType) => RespValue::wrong_type(),
            Err(e) => RespValue::error(e.to_string()),
        }
    }
}

pub(crate) fn cmd_xtrim(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'xtrim' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let strategy = match std::str::from_utf8(&args[1]) {
        Ok(s) => s.to_uppercase(),
        Err(_) => return RespValue::error("syntax error"),
    };

    let mut i = 2;
    let mut approximate = false;

    // Check for = or ~
    if i < args.len() {
        let next = std::str::from_utf8(&args[i]).unwrap_or("");
        if next == "~" {
            approximate = true;
            i += 1;
        } else if next == "=" {
            i += 1;
        }
    }

    if i >= args.len() {
        return RespValue::error("syntax error");
    }

    match strategy.as_str() {
        "MAXLEN" => {
            let maxlen: i64 = match std::str::from_utf8(&args[i])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(v) => v,
                None => return RespValue::error("value is not an integer or out of range"),
            };
            match db.xtrim(key, Some(maxlen), None, approximate) {
                Ok(deleted) => RespValue::Integer(deleted),
                Err(KvError::WrongType) => RespValue::wrong_type(),
                Err(e) => RespValue::error(e.to_string()),
            }
        }
        "MINID" => {
            let minid_str = match std::str::from_utf8(&args[i]) {
                Ok(s) => s,
                Err(_) => return RespValue::error("invalid stream ID"),
            };
            let minid = match StreamId::parse(minid_str) {
                Some(id) => id,
                None => return RespValue::error("invalid stream ID"),
            };
            match db.xtrim(key, None, Some(minid), approximate) {
                Ok(deleted) => RespValue::Integer(deleted),
                Err(KvError::WrongType) => RespValue::wrong_type(),
                Err(e) => RespValue::error(e.to_string()),
            }
        }
        _ => RespValue::error("syntax error"),
    }
}

pub(crate) fn cmd_xdel(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'xdel' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let ids: Vec<StreamId> = match args[1..]
        .iter()
        .map(|id| {
            let s = std::str::from_utf8(id).ok()?;
            StreamId::parse(s)
        })
        .collect::<Option<Vec<_>>>()
    {
        Some(ids) => ids,
        None => return RespValue::error("invalid stream ID"),
    };

    match db.xdel(key, &ids) {
        Ok(deleted) => RespValue::Integer(deleted),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_xinfo(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'xinfo' command");
    }

    let subcommand = match std::str::from_utf8(&args[0]) {
        Ok(s) => s.to_uppercase(),
        Err(_) => return RespValue::error("invalid subcommand"),
    };

    if subcommand == "HELP" {
        return RespValue::Array(Some(vec![
            RespValue::from_string("XINFO <subcommand> [<arg> ...]. Subcommands are:".to_string()),
            RespValue::from_string("CONSUMERS <key> <groupname>".to_string()),
            RespValue::from_string("    List the consumers in a group.".to_string()),
            RespValue::from_string("GROUPS <key>".to_string()),
            RespValue::from_string("    List the consumer groups of a stream.".to_string()),
            RespValue::from_string("STREAM <key>".to_string()),
            RespValue::from_string("    List information about a stream.".to_string()),
            RespValue::from_string("HELP".to_string()),
            RespValue::from_string("    Print this help message.".to_string()),
        ]));
    }

    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'xinfo' command");
    }

    let key = match std::str::from_utf8(&args[1]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match subcommand.as_str() {
        "STREAM" => {
            match db.xinfo_stream(key) {
                Ok(Some(info)) => {
                    let mut result = vec![
                        RespValue::BulkString(Some(b"length".to_vec())),
                        RespValue::Integer(info.length),
                        RespValue::BulkString(Some(b"radix-tree-keys".to_vec())),
                        RespValue::Integer(info.radix_tree_keys),
                        RespValue::BulkString(Some(b"radix-tree-nodes".to_vec())),
                        RespValue::Integer(info.radix_tree_nodes),
                        RespValue::BulkString(Some(b"last-generated-id".to_vec())),
                        RespValue::BulkString(Some(
                            info.last_generated_id.to_string().into_bytes(),
                        )),
                    ];

                    // Add first-entry
                    result.push(RespValue::BulkString(Some(b"first-entry".to_vec())));
                    if let Some(entry) = info.first_entry {
                        result.push(format_single_entry(&entry));
                    } else {
                        result.push(RespValue::null());
                    }

                    // Add last-entry
                    result.push(RespValue::BulkString(Some(b"last-entry".to_vec())));
                    if let Some(entry) = info.last_entry {
                        result.push(format_single_entry(&entry));
                    } else {
                        result.push(RespValue::null());
                    }

                    RespValue::Array(Some(result))
                }
                Ok(None) => RespValue::error("no such key"),
                Err(KvError::WrongType) => RespValue::wrong_type(),
                Err(e) => RespValue::error(e.to_string()),
            }
        }
        "GROUPS" => match db.xinfo_groups(key) {
            Ok(groups) => {
                let arr: Vec<RespValue> = groups
                    .iter()
                    .map(|g| {
                        RespValue::Array(Some(vec![
                            RespValue::BulkString(Some(b"name".to_vec())),
                            RespValue::BulkString(Some(g.name.clone().into_bytes())),
                            RespValue::BulkString(Some(b"consumers".to_vec())),
                            RespValue::Integer(g.consumers),
                            RespValue::BulkString(Some(b"pending".to_vec())),
                            RespValue::Integer(g.pending),
                            RespValue::BulkString(Some(b"last-delivered-id".to_vec())),
                            RespValue::BulkString(Some(
                                g.last_delivered_id.to_string().into_bytes(),
                            )),
                        ]))
                    })
                    .collect();
                RespValue::Array(Some(arr))
            }
            Err(KvError::WrongType) => RespValue::wrong_type(),
            Err(e) => RespValue::error(e.to_string()),
        },
        "CONSUMERS" => {
            if args.len() < 3 {
                return RespValue::error("wrong number of arguments for 'xinfo consumers' command");
            }
            let groupname = match std::str::from_utf8(&args[2]) {
                Ok(g) => g,
                Err(_) => return RespValue::error("invalid group name"),
            };
            match db.xinfo_consumers(key, groupname) {
                Ok(consumers) => {
                    let arr: Vec<RespValue> = consumers
                        .iter()
                        .map(|c| {
                            RespValue::Array(Some(vec![
                                RespValue::BulkString(Some(b"name".to_vec())),
                                RespValue::BulkString(Some(c.name.clone().into_bytes())),
                                RespValue::BulkString(Some(b"pending".to_vec())),
                                RespValue::Integer(c.pending),
                                RespValue::BulkString(Some(b"idle".to_vec())),
                                RespValue::Integer(c.idle),
                            ]))
                        })
                        .collect();
                    RespValue::Array(Some(arr))
                }
                Err(KvError::NoSuchKey) => RespValue::error("no such key"),
                Err(KvError::NoGroup) => RespValue::error("NOGROUP No such consumer group"),
                Err(KvError::WrongType) => RespValue::wrong_type(),
                Err(e) => RespValue::error(e.to_string()),
            }
        }
        _ => RespValue::error("unknown subcommand"),
    }
}

/// Format a list of stream entries for RESP response
fn format_stream_entries(entries: &[crate::types::StreamEntry]) -> RespValue {
    let arr: Vec<RespValue> = entries
        .iter()
        .map(|entry| format_single_entry(entry))
        .collect();
    RespValue::Array(Some(arr))
}

/// Format a single stream entry as [id, [field, value, ...]]
fn format_single_entry(entry: &crate::types::StreamEntry) -> RespValue {
    let fields: Vec<RespValue> = entry
        .fields
        .iter()
        .flat_map(|(k, v)| {
            vec![
                RespValue::BulkString(Some(k.clone())),
                RespValue::BulkString(Some(v.clone())),
            ]
        })
        .collect();

    RespValue::Array(Some(vec![
        RespValue::BulkString(Some(entry.id.to_string().into_bytes())),
        RespValue::Array(Some(fields)),
    ]))
}

// --- Consumer Group Commands (Session 14) ---

pub(crate) fn cmd_xgroup(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'xgroup' command");
    }

    let subcommand = match std::str::from_utf8(&args[0]) {
        Ok(s) => s.to_uppercase(),
        Err(_) => return RespValue::error("invalid subcommand"),
    };

    if subcommand == "HELP" {
        return RespValue::Array(Some(vec![
            RespValue::from_string("XGROUP <subcommand> [<arg> ...]. Subcommands are:".to_string()),
            RespValue::from_string("CREATE <key> <groupname> <id|$> [MKSTREAM]".to_string()),
            RespValue::from_string("    Create a consumer group.".to_string()),
            RespValue::from_string("CREATECONSUMER <key> <groupname> <consumername>".to_string()),
            RespValue::from_string("    Create a named consumer in a group.".to_string()),
            RespValue::from_string("DELCONSUMER <key> <groupname> <consumername>".to_string()),
            RespValue::from_string("    Delete a consumer from a group.".to_string()),
            RespValue::from_string("DESTROY <key> <groupname>".to_string()),
            RespValue::from_string("    Destroy a consumer group.".to_string()),
            RespValue::from_string("SETID <key> <groupname> <id|$>".to_string()),
            RespValue::from_string("    Set the last-delivered-id of a consumer group.".to_string()),
            RespValue::from_string("HELP".to_string()),
            RespValue::from_string("    Print this help message.".to_string()),
        ]));
    }

    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'xgroup' command");
    }

    match subcommand.as_str() {
        "CREATE" => {
            // XGROUP CREATE key groupname id|$ [MKSTREAM]
            if args.len() < 4 {
                return RespValue::error("wrong number of arguments for 'xgroup create' command");
            }
            let key = match std::str::from_utf8(&args[1]) {
                Ok(k) => k,
                Err(_) => return RespValue::error("invalid key"),
            };
            let groupname = match std::str::from_utf8(&args[2]) {
                Ok(g) => g,
                Err(_) => return RespValue::error("invalid group name"),
            };
            let id_str = match std::str::from_utf8(&args[3]) {
                Ok(s) => s,
                Err(_) => return RespValue::error("invalid ID"),
            };

            // Check for MKSTREAM option
            let mut mkstream = false;
            for arg in args[4..].iter() {
                let s = std::str::from_utf8(arg).unwrap_or("").to_uppercase();
                if s == "MKSTREAM" {
                    mkstream = true;
                }
            }

            // Parse ID - $ means use the last ID (resolved in DB layer)
            let id = if id_str == "$" {
                StreamId::max()
            } else if id_str == "0" || id_str == "0-0" {
                StreamId::new(0, 0)
            } else {
                match StreamId::parse(id_str) {
                    Some(id) => id,
                    None => return RespValue::error("invalid ID"),
                }
            };

            match db.xgroup_create(key, groupname, id, mkstream) {
                Ok(_) => RespValue::ok(),
                Err(KvError::NoSuchKey) => {
                    RespValue::error("The XGROUP subcommand requires the key to exist")
                }
                Err(KvError::BusyGroup) => {
                    RespValue::error("BUSYGROUP Consumer Group name already exists")
                }
                Err(KvError::WrongType) => RespValue::wrong_type(),
                Err(e) => RespValue::error(e.to_string()),
            }
        }
        "DESTROY" => {
            // XGROUP DESTROY key groupname
            if args.len() < 3 {
                return RespValue::error("wrong number of arguments for 'xgroup destroy' command");
            }
            let key = match std::str::from_utf8(&args[1]) {
                Ok(k) => k,
                Err(_) => return RespValue::error("invalid key"),
            };
            let groupname = match std::str::from_utf8(&args[2]) {
                Ok(g) => g,
                Err(_) => return RespValue::error("invalid group name"),
            };

            match db.xgroup_destroy(key, groupname) {
                Ok(destroyed) => RespValue::Integer(if destroyed { 1 } else { 0 }),
                Err(KvError::WrongType) => RespValue::wrong_type(),
                Err(e) => RespValue::error(e.to_string()),
            }
        }
        "SETID" => {
            // XGROUP SETID key groupname id|$
            if args.len() < 4 {
                return RespValue::error("wrong number of arguments for 'xgroup setid' command");
            }
            let key = match std::str::from_utf8(&args[1]) {
                Ok(k) => k,
                Err(_) => return RespValue::error("invalid key"),
            };
            let groupname = match std::str::from_utf8(&args[2]) {
                Ok(g) => g,
                Err(_) => return RespValue::error("invalid group name"),
            };
            let id_str = match std::str::from_utf8(&args[3]) {
                Ok(s) => s,
                Err(_) => return RespValue::error("invalid ID"),
            };

            let id = if id_str == "$" {
                StreamId::max()
            } else {
                match StreamId::parse(id_str) {
                    Some(id) => id,
                    None => return RespValue::error("invalid ID"),
                }
            };

            match db.xgroup_setid(key, groupname, id) {
                Ok(_) => RespValue::ok(),
                Err(KvError::NoSuchKey) => RespValue::error("no such key"),
                Err(KvError::NoGroup) => RespValue::error("NOGROUP No such consumer group"),
                Err(KvError::WrongType) => RespValue::wrong_type(),
                Err(e) => RespValue::error(e.to_string()),
            }
        }
        "CREATECONSUMER" => {
            // XGROUP CREATECONSUMER key groupname consumername
            if args.len() < 4 {
                return RespValue::error(
                    "wrong number of arguments for 'xgroup createconsumer' command",
                );
            }
            let key = match std::str::from_utf8(&args[1]) {
                Ok(k) => k,
                Err(_) => return RespValue::error("invalid key"),
            };
            let groupname = match std::str::from_utf8(&args[2]) {
                Ok(g) => g,
                Err(_) => return RespValue::error("invalid group name"),
            };
            let consumername = match std::str::from_utf8(&args[3]) {
                Ok(c) => c,
                Err(_) => return RespValue::error("invalid consumer name"),
            };

            match db.xgroup_createconsumer(key, groupname, consumername) {
                Ok(created) => RespValue::Integer(if created { 1 } else { 0 }),
                Err(KvError::NoSuchKey) => RespValue::error("no such key"),
                Err(KvError::NoGroup) => RespValue::error("NOGROUP No such consumer group"),
                Err(KvError::WrongType) => RespValue::wrong_type(),
                Err(e) => RespValue::error(e.to_string()),
            }
        }
        "DELCONSUMER" => {
            // XGROUP DELCONSUMER key groupname consumername
            if args.len() < 4 {
                return RespValue::error(
                    "wrong number of arguments for 'xgroup delconsumer' command",
                );
            }
            let key = match std::str::from_utf8(&args[1]) {
                Ok(k) => k,
                Err(_) => return RespValue::error("invalid key"),
            };
            let groupname = match std::str::from_utf8(&args[2]) {
                Ok(g) => g,
                Err(_) => return RespValue::error("invalid group name"),
            };
            let consumername = match std::str::from_utf8(&args[3]) {
                Ok(c) => c,
                Err(_) => return RespValue::error("invalid consumer name"),
            };

            match db.xgroup_delconsumer(key, groupname, consumername) {
                Ok(pending_count) => RespValue::Integer(pending_count),
                Err(KvError::NoSuchKey) => RespValue::error("no such key"),
                Err(KvError::NoGroup) => RespValue::error("NOGROUP No such consumer group"),
                Err(KvError::WrongType) => RespValue::wrong_type(),
                Err(e) => RespValue::error(e.to_string()),
            }
        }
        _ => RespValue::error(format!("unknown xgroup subcommand '{}'", subcommand)),
    }
}

pub(crate) async fn cmd_xreadgroup(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // XREADGROUP GROUP group consumer [COUNT count] [NOACK] [BLOCK timeout] STREAMS key [key ...] id [id ...]
    if args.len() < 6 {
        return RespValue::error("wrong number of arguments for 'xreadgroup' command");
    }

    // First arg must be GROUP
    let first = std::str::from_utf8(&args[0]).unwrap_or("").to_uppercase();
    if first != "GROUP" {
        return RespValue::error("syntax error: expected GROUP");
    }

    let group = match std::str::from_utf8(&args[1]) {
        Ok(g) => g,
        Err(_) => return RespValue::error("invalid group name"),
    };

    let consumer = match std::str::from_utf8(&args[2]) {
        Ok(c) => c,
        Err(_) => return RespValue::error("invalid consumer name"),
    };

    // Parse options
    let mut i = 3;
    let mut count: Option<i64> = None;
    let mut noack = false;
    let mut block_timeout_ms: Option<i64> = None;

    while i < args.len() {
        let arg = std::str::from_utf8(&args[i]).unwrap_or("").to_uppercase();
        if arg == "COUNT" {
            i += 1;
            if i >= args.len() {
                return RespValue::error("syntax error");
            }
            count = std::str::from_utf8(&args[i])
                .ok()
                .and_then(|s| s.parse().ok());
            if count.is_none() {
                return RespValue::error("value is not an integer or out of range");
            }
            i += 1;
        } else if arg == "NOACK" {
            noack = true;
            i += 1;
        } else if arg == "BLOCK" {
            i += 1;
            if i >= args.len() {
                return RespValue::error("syntax error");
            }
            block_timeout_ms = std::str::from_utf8(&args[i])
                .ok()
                .and_then(|s| s.parse().ok());
            if block_timeout_ms.is_none() {
                return RespValue::error("value is not an integer or out of range");
            }
            i += 1;
        } else if arg == "STREAMS" {
            i += 1;
            break;
        } else {
            return RespValue::error("syntax error");
        }
    }

    // Parse keys and IDs
    let remaining = &args[i..];
    if remaining.is_empty() || remaining.len() % 2 != 0 {
        return RespValue::error(
            "Unbalanced XREADGROUP list of streams: for each stream key an ID must be specified",
        );
    }

    let mid = remaining.len() / 2;
    let keys: Vec<&str> = match remaining[..mid]
        .iter()
        .map(|k| std::str::from_utf8(k))
        .collect::<std::result::Result<Vec<_>, _>>()
    {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let ids: Vec<&str> = match remaining[mid..]
        .iter()
        .map(|id| std::str::from_utf8(id))
        .collect::<std::result::Result<Vec<_>, _>>()
    {
        Ok(i) => i,
        Err(_) => return RespValue::error("invalid ID"),
    };

    // Handle blocking variant
    if let Some(timeout_ms) = block_timeout_ms {
        match db
            .xreadgroup_block(group, consumer, &keys, &ids, count, noack, timeout_ms)
            .await
        {
            Ok(results) => {
                if results.is_empty() {
                    return RespValue::null();
                }
                let arr: Vec<RespValue> = results
                    .iter()
                    .map(|(key, entries)| {
                        RespValue::Array(Some(vec![
                            RespValue::BulkString(Some(key.as_bytes().to_vec())),
                            format_stream_entries(entries),
                        ]))
                    })
                    .collect();
                RespValue::Array(Some(arr))
            }
            Err(KvError::NoGroup) => RespValue::error("NOGROUP No such consumer group"),
            Err(KvError::WrongType) => RespValue::wrong_type(),
            Err(KvError::SyntaxError) => RespValue::error("syntax error"),
            Err(e) => RespValue::error(e.to_string()),
        }
    } else {
        // Non-blocking variant
        match db.xreadgroup(group, consumer, &keys, &ids, count, noack) {
            Ok(results) => {
                if results.is_empty() {
                    return RespValue::null();
                }
                let arr: Vec<RespValue> = results
                    .iter()
                    .map(|(key, entries)| {
                        RespValue::Array(Some(vec![
                            RespValue::BulkString(Some(key.as_bytes().to_vec())),
                            format_stream_entries(entries),
                        ]))
                    })
                    .collect();
                RespValue::Array(Some(arr))
            }
            Err(KvError::NoGroup) => RespValue::error("NOGROUP No such consumer group"),
            Err(KvError::WrongType) => RespValue::wrong_type(),
            Err(KvError::SyntaxError) => RespValue::error("syntax error"),
            Err(e) => RespValue::error(e.to_string()),
        }
    }
}

pub(crate) fn cmd_xack(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // XACK key group id [id ...]
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'xack' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let group = match std::str::from_utf8(&args[1]) {
        Ok(g) => g,
        Err(_) => return RespValue::error("invalid group name"),
    };

    let ids: Vec<StreamId> = match args[2..]
        .iter()
        .map(|id| {
            let s = std::str::from_utf8(id).ok()?;
            StreamId::parse(s)
        })
        .collect::<Option<Vec<_>>>()
    {
        Some(ids) => ids,
        None => return RespValue::error("invalid stream ID"),
    };

    match db.xack(key, group, &ids) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_xpending(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // XPENDING key group [[IDLE min-idle-time] start end count [consumer]]
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'xpending' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let group = match std::str::from_utf8(&args[1]) {
        Ok(g) => g,
        Err(_) => return RespValue::error("invalid group name"),
    };

    if args.len() == 2 {
        // Summary form
        match db.xpending_summary(key, group) {
            Ok(summary) => {
                if summary.count == 0 {
                    return RespValue::Array(Some(vec![
                        RespValue::Integer(0),
                        RespValue::null(),
                        RespValue::null(),
                        RespValue::null(),
                    ]));
                }
                let consumers_arr: Vec<RespValue> = summary
                    .consumers
                    .iter()
                    .map(|(name, count)| {
                        RespValue::Array(Some(vec![
                            RespValue::BulkString(Some(name.as_bytes().to_vec())),
                            RespValue::BulkString(Some(count.to_string().into_bytes())),
                        ]))
                    })
                    .collect();

                RespValue::Array(Some(vec![
                    RespValue::Integer(summary.count),
                    summary.smallest_id.map_or(RespValue::null(), |id| {
                        RespValue::BulkString(Some(id.to_string().into_bytes()))
                    }),
                    summary.largest_id.map_or(RespValue::null(), |id| {
                        RespValue::BulkString(Some(id.to_string().into_bytes()))
                    }),
                    if consumers_arr.is_empty() {
                        RespValue::null()
                    } else {
                        RespValue::Array(Some(consumers_arr))
                    },
                ]))
            }
            Err(KvError::NoGroup) => RespValue::error("NOGROUP No such consumer group"),
            Err(KvError::WrongType) => RespValue::wrong_type(),
            Err(e) => RespValue::error(e.to_string()),
        }
    } else {
        // Range form: XPENDING key group [IDLE min-idle-time] start end count [consumer]
        let mut i = 2;
        let mut idle_time: Option<i64> = None;

        // Check for IDLE option
        let next = std::str::from_utf8(&args[i]).unwrap_or("").to_uppercase();
        if next == "IDLE" {
            i += 1;
            if i >= args.len() {
                return RespValue::error("syntax error");
            }
            idle_time = std::str::from_utf8(&args[i])
                .ok()
                .and_then(|s| s.parse().ok());
            if idle_time.is_none() {
                return RespValue::error("value is not an integer or out of range");
            }
            i += 1;
        }

        if args.len() < i + 3 {
            return RespValue::error("wrong number of arguments for 'xpending' command");
        }

        let start_str = std::str::from_utf8(&args[i]).unwrap_or("-");
        let end_str = std::str::from_utf8(&args[i + 1]).unwrap_or("+");
        let count: i64 = match std::str::from_utf8(&args[i + 2])
            .ok()
            .and_then(|s| s.parse().ok())
        {
            Some(c) => c,
            None => return RespValue::error("value is not an integer or out of range"),
        };

        let start = StreamId::parse(start_str).unwrap_or(StreamId::min());
        let end = StreamId::parse(end_str).unwrap_or(StreamId::max());

        let consumer = if args.len() > i + 3 {
            std::str::from_utf8(&args[i + 3]).ok()
        } else {
            None
        };

        match db.xpending_range(key, group, start, end, count, consumer, idle_time) {
            Ok(entries) => {
                let arr: Vec<RespValue> = entries
                    .iter()
                    .map(|e| {
                        RespValue::Array(Some(vec![
                            RespValue::BulkString(Some(e.id.to_string().into_bytes())),
                            RespValue::BulkString(Some(e.consumer.as_bytes().to_vec())),
                            RespValue::Integer(e.idle),
                            RespValue::Integer(e.delivery_count),
                        ]))
                    })
                    .collect();
                RespValue::Array(Some(arr))
            }
            Err(KvError::NoGroup) => RespValue::error("NOGROUP No such consumer group"),
            Err(KvError::WrongType) => RespValue::wrong_type(),
            Err(e) => RespValue::error(e.to_string()),
        }
    }
}

pub(crate) fn cmd_xclaim(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // XCLAIM key group consumer min-idle-time id [id ...] [IDLE ms] [TIME ms] [RETRYCOUNT count] [FORCE] [JUSTID]
    if args.len() < 5 {
        return RespValue::error("wrong number of arguments for 'xclaim' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let group = match std::str::from_utf8(&args[1]) {
        Ok(g) => g,
        Err(_) => return RespValue::error("invalid group name"),
    };

    let consumer = match std::str::from_utf8(&args[2]) {
        Ok(c) => c,
        Err(_) => return RespValue::error("invalid consumer name"),
    };

    let min_idle_time: i64 = match std::str::from_utf8(&args[3])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(t) => t,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    // Parse IDs and options
    let mut ids: Vec<StreamId> = Vec::new();
    let mut idle_ms: Option<i64> = None;
    let mut time_ms: Option<i64> = None;
    let mut retry_count: Option<i64> = None;
    let mut force = false;
    let mut justid = false;

    let mut i = 4;
    while i < args.len() {
        let arg = std::str::from_utf8(&args[i]).unwrap_or("");
        let arg_upper = arg.to_uppercase();

        if arg_upper == "IDLE" {
            i += 1;
            if i >= args.len() {
                return RespValue::error("syntax error");
            }
            idle_ms = std::str::from_utf8(&args[i])
                .ok()
                .and_then(|s| s.parse().ok());
            if idle_ms.is_none() {
                return RespValue::error("value is not an integer or out of range");
            }
        } else if arg_upper == "TIME" {
            i += 1;
            if i >= args.len() {
                return RespValue::error("syntax error");
            }
            time_ms = std::str::from_utf8(&args[i])
                .ok()
                .and_then(|s| s.parse().ok());
            if time_ms.is_none() {
                return RespValue::error("value is not an integer or out of range");
            }
        } else if arg_upper == "RETRYCOUNT" {
            i += 1;
            if i >= args.len() {
                return RespValue::error("syntax error");
            }
            retry_count = std::str::from_utf8(&args[i])
                .ok()
                .and_then(|s| s.parse().ok());
            if retry_count.is_none() {
                return RespValue::error("value is not an integer or out of range");
            }
        } else if arg_upper == "FORCE" {
            force = true;
        } else if arg_upper == "JUSTID" {
            justid = true;
        } else {
            // Try to parse as ID
            match StreamId::parse(arg) {
                Some(id) => ids.push(id),
                None => return RespValue::error("invalid stream ID"),
            }
        }
        i += 1;
    }

    if ids.is_empty() {
        return RespValue::error("wrong number of arguments for 'xclaim' command");
    }

    match db.xclaim(
        key,
        group,
        consumer,
        min_idle_time,
        &ids,
        idle_ms,
        time_ms,
        retry_count,
        force,
        justid,
    ) {
        Ok(entries) => {
            if justid {
                // Return just the IDs
                let arr: Vec<RespValue> = entries
                    .iter()
                    .map(|e| RespValue::BulkString(Some(e.id.to_string().into_bytes())))
                    .collect();
                RespValue::Array(Some(arr))
            } else {
                format_stream_entries(&entries)
            }
        }
        Err(KvError::NoGroup) => RespValue::error("NOGROUP No such consumer group"),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_xautoclaim(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // XAUTOCLAIM key group consumer min-idle-time start [COUNT count] [JUSTID]
    if args.len() < 5 {
        return RespValue::error("wrong number of arguments for 'xautoclaim' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let group = match std::str::from_utf8(&args[1]) {
        Ok(g) => g,
        Err(_) => return RespValue::error("invalid group name"),
    };

    let consumer = match std::str::from_utf8(&args[2]) {
        Ok(c) => c,
        Err(_) => return RespValue::error("invalid consumer name"),
    };

    let min_idle_time: i64 = match std::str::from_utf8(&args[3])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(t) => t,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    let start = match std::str::from_utf8(&args[4]).ok().and_then(StreamId::parse) {
        Some(id) => id,
        None => return RespValue::error("invalid stream ID"),
    };

    // Parse options
    let mut count: Option<i64> = None;
    let mut justid = false;

    let mut i = 5;
    while i < args.len() {
        let arg = std::str::from_utf8(&args[i]).unwrap_or("");
        let arg_upper = arg.to_uppercase();

        if arg_upper == "COUNT" {
            i += 1;
            if i >= args.len() {
                return RespValue::error("syntax error");
            }
            count = std::str::from_utf8(&args[i])
                .ok()
                .and_then(|s| s.parse().ok());
            if count.is_none() {
                return RespValue::error("value is not an integer or out of range");
            }
        } else if arg_upper == "JUSTID" {
            justid = true;
        } else {
            return RespValue::error("syntax error");
        }
        i += 1;
    }

    match db.xautoclaim(key, group, consumer, min_idle_time, start, count, justid) {
        Ok((entries, next_cursor, deleted_ids)) => {
            // XAUTOCLAIM returns an array with three elements:
            // 1. Next cursor (stream ID or "0-0" if no more entries)
            // 2. Array of claimed entries
            // 3. Array of IDs that were in pending but no longer exist in the stream
            let cursor_str = if next_cursor.ms == 0 && next_cursor.seq == 0 {
                "0-0".to_string()
            } else {
                next_cursor.to_string()
            };

            let entries_resp = if justid {
                let arr: Vec<RespValue> = entries
                    .iter()
                    .map(|e| RespValue::BulkString(Some(e.id.to_string().into_bytes())))
                    .collect();
                RespValue::Array(Some(arr))
            } else {
                format_stream_entries(&entries)
            };

            let deleted_resp: Vec<RespValue> = deleted_ids
                .iter()
                .map(|id| RespValue::BulkString(Some(id.to_string().into_bytes())))
                .collect();

            RespValue::Array(Some(vec![
                RespValue::BulkString(Some(cursor_str.into_bytes())),
                entries_resp,
                RespValue::Array(Some(deleted_resp)),
            ]))
        }
        Err(KvError::NoGroup) => RespValue::error("NOGROUP No such consumer group"),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// XSETID key last-id
pub fn cmd_xsetid(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'xsetid' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };
    let id_str = match std::str::from_utf8(&args[1]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid ID"),
    };

    let id = match StreamId::parse(id_str) {
        Some(id) => id,
        None => return RespValue::error("invalid stream ID"),
    };

    match db.xsetid(key, id) {
        Ok(()) => RespValue::ok(),
        Err(KvError::NoSuchKey) => RespValue::error("no such key"),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(KvError::InvalidData) => {
            RespValue::error("The ID specified in XSETID is smaller than the target stream top item")
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

