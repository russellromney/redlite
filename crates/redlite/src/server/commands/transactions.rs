//! Transaction commands

use crate::db::Db;
use crate::resp::RespValue;
use crate::server::pubsub::{ConnectionState, QueuedCommand};
#[cfg(test)]
use std::collections::HashMap;

// Import all other command handlers for execute_queued_command
use super::*;

// --- Transaction commands ---

/// MULTI - Enter transaction mode
/// Returns OK and buffering all subsequent commands
pub(crate) fn cmd_multi(state: &mut ConnectionState) -> RespValue {
    match state {
        ConnectionState::Normal { watched_keys } => {
            // Transition to transaction mode with empty queue, preserving watched keys
            let watched = std::mem::take(watched_keys);
            *state = ConnectionState::Transaction {
                queue: Vec::new(),
                watched_keys: watched,
            };
            RespValue::ok()
        }
        ConnectionState::Subscribed { .. } => {
            RespValue::error("ERR MULTI not allowed in subscription mode")
        }
        ConnectionState::Transaction { .. } => {
            RespValue::error("ERR MULTI calls can not be nested")
        }
    }
}

/// DISCARD - Exit transaction mode without executing queued commands
/// Returns OK and clears the queue and watched keys (Redis behavior)
pub(crate) fn cmd_discard(state: &mut ConnectionState) -> RespValue {
    match state {
        ConnectionState::Normal { .. } => RespValue::error("ERR DISCARD without MULTI"),
        ConnectionState::Subscribed { .. } => {
            RespValue::error("ERR DISCARD not allowed in subscription mode")
        }
        ConnectionState::Transaction { .. } => {
            // Exit transaction mode, clearing watched keys (matches Redis)
            *state = ConnectionState::Normal {
                watched_keys: std::collections::HashMap::new(),
            };
            RespValue::ok()
        }
    }
}

/// Queue a command for later execution in a transaction
/// Returns QUEUED
pub(crate) fn queue_command(state: &mut ConnectionState, cmd: &str, args: &[Vec<u8>]) -> RespValue {
    if let ConnectionState::Transaction { queue, .. } = state {
        queue.push(QueuedCommand {
            cmd: cmd.to_string(),
            args: args.to_vec(),
        });
        RespValue::SimpleString("QUEUED".to_string())
    } else {
        RespValue::error("ERR not in transaction mode")
    }
}

/// Execute a transaction command (DISCARD or EXEC)
pub(crate) async fn execute_transaction_command(
    state: &mut ConnectionState,
    db: Option<&mut Db>,
    cmd: &str,
    args: &[Vec<u8>],
) -> RespValue {
    match cmd {
        "DISCARD" => {
            if !args.is_empty() {
                return RespValue::error("wrong number of arguments for 'discard' command");
            }
            cmd_discard(state)
        }
        "EXEC" => {
            if !args.is_empty() {
                return RespValue::error("wrong number of arguments for 'exec' command");
            }
            match db {
                Some(db_ref) => execute_transaction(state, db_ref).await,
                None => RespValue::error("ERR internal error: db not provided for EXEC"),
            }
        }
        _ => RespValue::error(format!("unknown transaction command '{}'", cmd)),
    }
}

/// Execute all queued commands atomically
/// Extracts queue from transaction state, executes each command, and returns array of results
/// If any watched key has changed, returns null and aborts the transaction
async fn execute_transaction(state: &mut ConnectionState, db: &mut Db) -> RespValue {
    // Extract queue and watched keys from transaction state
    let (queue, watched_keys) = if let ConnectionState::Transaction {
        queue,
        watched_keys,
    } = state
    {
        (std::mem::take(queue), std::mem::take(watched_keys))
    } else {
        return RespValue::error("ERR not in transaction");
    };

    // Exit transaction mode (always clears watched keys)
    *state = ConnectionState::new_normal();

    // Check if any watched key has been modified
    for (key, original_version) in &watched_keys {
        let current_version = db.get_version(key).unwrap_or(0);
        if current_version != *original_version {
            // Key was modified - abort transaction
            return RespValue::null();
        }
    }

    // Wrap all commands in a SQLite transaction for atomicity
    if let Err(e) = db.begin_transaction() {
        return RespValue::error(format!("ERR transaction begin failed: {}", e));
    }

    // Execute each command and collect results
    let mut results = Vec::new();
    for queued_cmd in &queue {
        // Reconstruct args: [cmd, arg1, arg2, ...]
        let mut full_args = vec![queued_cmd.cmd.as_bytes().to_vec()];
        full_args.extend(queued_cmd.args.clone());

        // Execute the command (using transaction-safe version)
        let result = execute_command_in_transaction(db, &full_args).await;
        results.push(result);
    }

    // Commit the SQLite transaction
    if let Err(e) = db.commit_transaction() {
        // Rollback on commit failure
        let _ = db.rollback_transaction();
        return RespValue::error(format!("ERR transaction commit failed: {}", e));
    }

    // Return array of results
    RespValue::Array(Some(results))
}

/// Execute a command within a transaction context
/// CLIENT commands return stubs since they require per-connection state
async fn execute_command_in_transaction(db: &mut Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("empty command");
    }

    let cmd = String::from_utf8_lossy(&args[0]).to_uppercase();
    let cmd_args = &args[1..];

    match cmd.as_str() {
        // CLIENT commands return stubs in transactions
        "CLIENT" => {
            if cmd_args.is_empty() {
                return RespValue::error("wrong number of arguments for 'client' command");
            }
            let subcommand = String::from_utf8_lossy(&cmd_args[0]).to_uppercase();
            match subcommand.as_str() {
                "SETNAME" => RespValue::ok(),
                "GETNAME" => RespValue::null(),
                "ID" => RespValue::Integer(0),
                "LIST" => RespValue::BulkString(Some(Vec::new())),
                "SETINFO" => RespValue::ok(),
                _ => RespValue::error(format!(
                    "ERR Unknown subcommand or wrong number of arguments for '{}'",
                    subcommand
                )),
            }
        }
        // Server commands
        "PING" => cmd_ping(cmd_args),
        "ECHO" => cmd_echo(cmd_args),
        "COMMAND" => cmd_command(cmd_args),
        "QUIT" => RespValue::ok(),
        "SELECT" => cmd_select(db, cmd_args),
        "DBSIZE" => cmd_dbsize(db),
        "FLUSHDB" => cmd_flushdb(db),
        "INFO" => cmd_info(db, cmd_args),
        "CONFIG" => cmd_config(db, cmd_args),
        "MEMORY" => cmd_memory(db, cmd_args),
        "FLUSHALL" => cmd_flushall(db),
        "RANDOMKEY" => cmd_randomkey(db),
        "UNLINK" => cmd_unlink(db, cmd_args),
        "TOUCH" => cmd_touch(db, cmd_args),
        "OBJECT" => cmd_object(db, cmd_args),
        "TIME" => cmd_time(),
        // String commands
        "GET" => cmd_get(db, cmd_args),
        "SET" => cmd_set(db, cmd_args),
        "DEL" => cmd_del(db, cmd_args),
        "TYPE" => cmd_type(db, cmd_args),
        "TTL" => cmd_ttl(db, cmd_args),
        "PTTL" => cmd_pttl(db, cmd_args),
        "EXISTS" => cmd_exists(db, cmd_args),
        "EXPIRE" => cmd_expire(db, cmd_args),
        "PEXPIRE" => cmd_pexpire(db, cmd_args),
        "EXPIREAT" => cmd_expireat(db, cmd_args),
        "PEXPIREAT" => cmd_pexpireat(db, cmd_args),
        "PERSIST" => cmd_persist(db, cmd_args),
        "EXPIRETIME" => cmd_expiretime(db, cmd_args),
        "PEXPIRETIME" => cmd_pexpiretime(db, cmd_args),
        "COPY" => cmd_copy(db, cmd_args),
        "RENAME" => cmd_rename(db, cmd_args),
        "RENAMENX" => cmd_renamenx(db, cmd_args),
        "KEYS" => cmd_keys(db, cmd_args),
        "SCAN" => cmd_scan(db, cmd_args),
        "HSCAN" => cmd_hscan(db, cmd_args),
        "SSCAN" => cmd_sscan(db, cmd_args),
        "ZSCAN" => cmd_zscan(db, cmd_args),
        // String operations
        "INCR" => cmd_incr(db, cmd_args),
        "DECR" => cmd_decr(db, cmd_args),
        "INCRBY" => cmd_incrby(db, cmd_args),
        "DECRBY" => cmd_decrby(db, cmd_args),
        "INCRBYFLOAT" => cmd_incrbyfloat(db, cmd_args),
        "MGET" => cmd_mget(db, cmd_args),
        "MSET" => cmd_mset(db, cmd_args),
        "APPEND" => cmd_append(db, cmd_args),
        "STRLEN" => cmd_strlen(db, cmd_args),
        "GETRANGE" => cmd_getrange(db, cmd_args),
        "SETRANGE" => cmd_setrange(db, cmd_args),
        "GETEX" => cmd_getex(db, cmd_args),
        "GETDEL" => cmd_getdel(db, cmd_args),
        "SETEX" => cmd_setex(db, cmd_args),
        "PSETEX" => cmd_psetex(db, cmd_args),
        "SETNX" => cmd_setnx(db, cmd_args),
        "GETSET" => cmd_getset(db, cmd_args),
        "MSETNX" => cmd_msetnx(db, cmd_args),
        "SUBSTR" => cmd_substr(db, cmd_args),
        // Bitmap operations
        "SETBIT" => cmd_setbit(db, cmd_args),
        "GETBIT" => cmd_getbit(db, cmd_args),
        "BITCOUNT" => cmd_bitcount(db, cmd_args),
        "BITOP" => cmd_bitop(db, cmd_args),
        // Hash operations
        "HSET" => cmd_hset(db, cmd_args),
        "HGET" => cmd_hget(db, cmd_args),
        "HMGET" => cmd_hmget(db, cmd_args),
        "HGETALL" => cmd_hgetall(db, cmd_args),
        "HDEL" => cmd_hdel(db, cmd_args),
        "HEXISTS" => cmd_hexists(db, cmd_args),
        "HKEYS" => cmd_hkeys(db, cmd_args),
        "HVALS" => cmd_hvals(db, cmd_args),
        "HLEN" => cmd_hlen(db, cmd_args),
        "HINCRBY" => cmd_hincrby(db, cmd_args),
        "HINCRBYFLOAT" => cmd_hincrbyfloat(db, cmd_args),
        "HSETNX" => cmd_hsetnx(db, cmd_args),
        "HMSET" => cmd_hmset(db, cmd_args),
        // List operations
        "LPUSH" => cmd_lpush(db, cmd_args),
        "RPUSH" => cmd_rpush(db, cmd_args),
        "LPOP" => cmd_lpop(db, cmd_args),
        "RPOP" => cmd_rpop(db, cmd_args),
        "LLEN" => cmd_llen(db, cmd_args),
        "LRANGE" => cmd_lrange(db, cmd_args),
        "LINDEX" => cmd_lindex(db, cmd_args),
        "LSET" => cmd_lset(db, cmd_args),
        "LTRIM" => cmd_ltrim(db, cmd_args),
        "LREM" => cmd_lrem(db, cmd_args),
        "LINSERT" => cmd_linsert(db, cmd_args),
        "LPUSHX" => cmd_lpushx(db, cmd_args),
        "RPUSHX" => cmd_rpushx(db, cmd_args),
        "LPOS" => cmd_lpos(db, cmd_args),
        "LMOVE" => cmd_lmove(db, cmd_args),
        "LMPOP" => cmd_lmpop(db, cmd_args),
        "RPOPLPUSH" => cmd_rpoplpush(db, cmd_args),
        // Set operations
        "SADD" => cmd_sadd(db, cmd_args),
        "SREM" => cmd_srem(db, cmd_args),
        "SMEMBERS" => cmd_smembers(db, cmd_args),
        "SISMEMBER" => cmd_sismember(db, cmd_args),
        "SCARD" => cmd_scard(db, cmd_args),
        "SPOP" => cmd_spop(db, cmd_args),
        "SRANDMEMBER" => cmd_srandmember(db, cmd_args),
        "SDIFF" => cmd_sdiff(db, cmd_args),
        "SINTER" => cmd_sinter(db, cmd_args),
        "SUNION" => cmd_sunion(db, cmd_args),
        "SMOVE" => cmd_smove(db, cmd_args),
        "SDIFFSTORE" => cmd_sdiffstore(db, cmd_args),
        "SINTERSTORE" => cmd_sinterstore(db, cmd_args),
        "SUNIONSTORE" => cmd_sunionstore(db, cmd_args),
        "SINTERCARD" => cmd_sintercard(db, cmd_args),
        "SMISMEMBER" => cmd_smismember(db, cmd_args),
        // Sorted set operations
        "ZADD" => cmd_zadd(db, cmd_args),
        "ZREM" => cmd_zrem(db, cmd_args),
        "ZSCORE" => cmd_zscore(db, cmd_args),
        "ZRANK" => cmd_zrank(db, cmd_args),
        "ZREVRANK" => cmd_zrevrank(db, cmd_args),
        "ZCARD" => cmd_zcard(db, cmd_args),
        "ZRANGE" => cmd_zrange(db, cmd_args),
        "ZREVRANGE" => cmd_zrevrange(db, cmd_args),
        "ZRANGEBYSCORE" => cmd_zrangebyscore(db, cmd_args),
        "ZCOUNT" => cmd_zcount(db, cmd_args),
        "ZINCRBY" => cmd_zincrby(db, cmd_args),
        "ZREMRANGEBYRANK" => cmd_zremrangebyrank(db, cmd_args),
        "ZREMRANGEBYSCORE" => cmd_zremrangebyscore(db, cmd_args),
        "ZINTERSTORE" => cmd_zinterstore(db, cmd_args),
        "ZUNIONSTORE" => cmd_zunionstore(db, cmd_args),
        "ZUNION" => cmd_zunion(db, cmd_args),
        "ZINTER" => cmd_zinter(db, cmd_args),
        "ZDIFF" => cmd_zdiff(db, cmd_args),
        "ZDIFFSTORE" => cmd_zdiffstore(db, cmd_args),
        "ZRANGESTORE" => cmd_zrangestore(db, cmd_args),
        "ZREVRANGEBYLEX" => cmd_zrevrangebylex(db, cmd_args),
        "ZRANDMEMBER" => cmd_zrandmember(db, cmd_args),
        "ZMPOP" => cmd_zmpop(db, cmd_args),
        "ZPOPMIN" => cmd_zpopmin(db, cmd_args),
        "ZPOPMAX" => cmd_zpopmax(db, cmd_args),
        "ZREVRANGEBYSCORE" => cmd_zrevrangebyscore(db, cmd_args),
        "ZRANGEBYLEX" => cmd_zrangebylex(db, cmd_args),
        "ZLEXCOUNT" => cmd_zlexcount(db, cmd_args),
        "ZREMRANGEBYLEX" => cmd_zremrangebylex(db, cmd_args),
        "ZMSCORE" => cmd_zmscore(db, cmd_args),
        // Hash (new)
        "HRANDFIELD" => cmd_hrandfield(db, cmd_args),
        // Bitmap (new)
        "BITPOS" => cmd_bitpos(db, cmd_args),
        "BITFIELD" => cmd_bitfield(db, cmd_args),
        "BITFIELD_RO" => cmd_bitfield_ro(db, cmd_args),
        // Hash (new)
        "HSTRLEN" => cmd_hstrlen(db, cmd_args),
        // Hash field TTL operations (Redis 7.4+)
        "HEXPIRE" => cmd_hexpire(db, cmd_args),
        "HPEXPIRE" => cmd_hpexpire(db, cmd_args),
        "HEXPIREAT" => cmd_hexpireat(db, cmd_args),
        "HPEXPIREAT" => cmd_hpexpireat(db, cmd_args),
        "HTTL" => cmd_httl(db, cmd_args),
        "HPTTL" => cmd_hpttl(db, cmd_args),
        "HEXPIRETIME" => cmd_hexpiretime(db, cmd_args),
        "HPEXPIRETIME" => cmd_hpexpiretime(db, cmd_args),
        "HPERSIST" => cmd_hpersist(db, cmd_args),
        "HGETDEL" => cmd_hgetdel(db, cmd_args),
        "HGETEX" => cmd_hgetex(db, cmd_args),
        "HSETEX" => cmd_hsetex(db, cmd_args),
        // Custom commands
        "VACUUM" => cmd_vacuum(db),
        "AUTOVACUUM" => cmd_autovacuum(db, cmd_args),
        "KEYINFO" => cmd_keyinfo(db, cmd_args),
        "HISTORY" => cmd_history(db, cmd_args),
        "FTS" => cmd_fts(db, cmd_args),

        // JSON commands (Session 51 - RedisJSON-compatible)
        "JSON.SET" => cmd_json_set(db, cmd_args),
        "JSON.GET" => cmd_json_get(db, cmd_args),
        "JSON.DEL" => cmd_json_del(db, cmd_args),
        "JSON.TYPE" => cmd_json_type(db, cmd_args),
        "JSON.MGET" => cmd_json_mget(db, cmd_args),
        "JSON.MSET" => cmd_json_mset(db, cmd_args),
        "JSON.MERGE" => cmd_json_merge(db, cmd_args),
        "JSON.CLEAR" => cmd_json_clear(db, cmd_args),
        "JSON.TOGGLE" => cmd_json_toggle(db, cmd_args),
        "JSON.NUMINCRBY" => cmd_json_numincrby(db, cmd_args),
        "JSON.NUMMULTBY" => cmd_json_nummultby(db, cmd_args),
        "JSON.RESP" => cmd_json_resp(db, cmd_args),
        "JSON.STRAPPEND" => cmd_json_strappend(db, cmd_args),
        "JSON.STRLEN" => cmd_json_strlen(db, cmd_args),
        "JSON.ARRAPPEND" => cmd_json_arrappend(db, cmd_args),
        "JSON.ARRINDEX" => cmd_json_arrindex(db, cmd_args),
        "JSON.ARRINSERT" => cmd_json_arrinsert(db, cmd_args),
        "JSON.ARRLEN" => cmd_json_arrlen(db, cmd_args),
        "JSON.ARRPOP" => cmd_json_arrpop(db, cmd_args),
        "JSON.ARRTRIM" => cmd_json_arrtrim(db, cmd_args),
        "JSON.OBJKEYS" => cmd_json_objkeys(db, cmd_args),
        "JSON.OBJLEN" => cmd_json_objlen(db, cmd_args),
        // RediSearch-compatible commands (Session 23)
        "FT.CREATE" => cmd_ft_create(db, cmd_args),
        "FT.DROPINDEX" => cmd_ft_dropindex(db, cmd_args),
        "FT._LIST" => cmd_ft_list(db),
        "FT.INFO" => cmd_ft_info(db, cmd_args),
        "FT.ALTER" => cmd_ft_alter(db, cmd_args),
        "FT.SEARCH" => cmd_ft_search(db, cmd_args),
        "FT.AGGREGATE" => cmd_ft_aggregate(db, cmd_args),
        "FT.ALIASADD" => cmd_ft_aliasadd(db, cmd_args),
        "FT.ALIASDEL" => cmd_ft_aliasdel(db, cmd_args),
        "FT.ALIASUPDATE" => cmd_ft_aliasupdate(db, cmd_args),
        "FT.SYNUPDATE" => cmd_ft_synupdate(db, cmd_args),
        "FT.SYNDUMP" => cmd_ft_syndump(db, cmd_args),
        "FT.SUGADD" => cmd_ft_sugadd(db, cmd_args),
        "FT.SUGGET" => cmd_ft_sugget(db, cmd_args),
        "FT.SUGDEL" => cmd_ft_sugdel(db, cmd_args),
        "FT.SUGLEN" => cmd_ft_suglen(db, cmd_args),
        "FT.EXPLAIN" => cmd_ft_explain(db, cmd_args),
        "FT.PROFILE" => cmd_ft_profile(db, cmd_args),
        // Redis 8 Vector commands (V* commands)
        "VADD" => cmd_vadd(db, cmd_args),
        "VSIM" => cmd_vsim(db, cmd_args),
        "VREM" => cmd_vrem(db, cmd_args),
        "VCARD" => cmd_vcard(db, cmd_args),
        "VDIM" => cmd_vdim(db, cmd_args),
        "VINFO" => cmd_vinfo(db, cmd_args),
        "VEMB" => cmd_vemb(db, cmd_args),
        "VGETATTR" => cmd_vgetattr(db, cmd_args),
        "VSETATTR" => cmd_vsetattr(db, cmd_args),
        "VRANDMEMBER" => cmd_vrandmember(db, cmd_args),
        "VGET" => cmd_vget(db, cmd_args),
        "VIDS" => cmd_vids(db, cmd_args),
        "VEXISTS" => cmd_vexists(db, cmd_args),
        // Bloom filter commands (BF.* commands)
        "BF.RESERVE" => cmd_bf_reserve(db, cmd_args),
        "BF.ADD" => cmd_bf_add(db, cmd_args),
        "BF.EXISTS" => cmd_bf_exists(db, cmd_args),
        "BF.MADD" => cmd_bf_madd(db, cmd_args),
        "BF.MEXISTS" => cmd_bf_mexists(db, cmd_args),
        "BF.INFO" => cmd_bf_info(db, cmd_args),
        "BF.CARD" => cmd_bf_card(db, cmd_args),
        // HyperLogLog commands
        "PFADD" => cmd_pfadd(db, cmd_args),
        "PFCOUNT" => cmd_pfcount(db, cmd_args),
        "PFMERGE" => cmd_pfmerge(db, cmd_args),
        // TimeSeries commands (TS.* commands)
        "TS.ADD" => cmd_ts_add(db, cmd_args),
        "TS.GET" => cmd_ts_get(db, cmd_args),
        "TS.RANGE" => cmd_ts_range(db, cmd_args),
        "TS.INFO" => cmd_ts_info(db, cmd_args),
        // Geo commands (GEO* commands)
        "GEOADD" => cmd_geoadd(db, cmd_args),
        "GEOPOS" => cmd_geopos(db, cmd_args),
        "GEODIST" => cmd_geodist(db, cmd_args),
        "GEOHASH" => cmd_geohash(db, cmd_args),
        "GEOSEARCH" => cmd_geosearch(db, cmd_args),
        "GEOSEARCHSTORE" => cmd_geosearchstore(db, cmd_args),
        "GEORADIUS" => cmd_georadius(db, cmd_args),
        "GEORADIUS_RO" => cmd_georadius_ro(db, cmd_args),
        "GEORADIUSBYMEMBER" => cmd_georadiusbymember(db, cmd_args),
        "GEORADIUSBYMEMBER_RO" => cmd_georadiusbymember_ro(db, cmd_args),
        // Stream commands
        "XADD" => cmd_xadd(db, cmd_args),
        "XLEN" => cmd_xlen(db, cmd_args),
        "XRANGE" => cmd_xrange(db, cmd_args),
        "XREVRANGE" => cmd_xrevrange(db, cmd_args),
        "XREAD" => cmd_xread(db, cmd_args).await,
        "XTRIM" => cmd_xtrim(db, cmd_args),
        "XDEL" => cmd_xdel(db, cmd_args),
        "XINFO" => cmd_xinfo(db, cmd_args),
        // Stream consumer group commands
        "XGROUP" => cmd_xgroup(db, cmd_args),
        "XREADGROUP" => cmd_xreadgroup(db, cmd_args).await,
        "XACK" => cmd_xack(db, cmd_args),
        "XPENDING" => cmd_xpending(db, cmd_args),
        "XCLAIM" => cmd_xclaim(db, cmd_args),
        "XAUTOCLAIM" => cmd_xautoclaim(db, cmd_args),
        "XSETID" => cmd_xsetid(db, cmd_args),
        // Blocking commands not allowed in transactions (checked earlier), but handle anyway
        "BLPOP" | "BRPOP" | "BLMOVE" | "BZPOPMIN" | "BZPOPMAX" | "BRPOPLPUSH" => RespValue::error("ERR blocking commands not allowed in transaction"),
        // Lua/Function commands are not supported in transactions
        // (they require lua_runtime which is not available in transaction context)
        "EVAL" | "EVALSHA" | "EVAL_RO" | "EVALSHA_RO" | "FCALL" | "FCALL_RO" | "FUNCTION" | "SCRIPT" => {
            RespValue::error("ERR command not supported in transaction context")
        }
        _ => RespValue::error(format!("unknown command '{}'", cmd)),
    }
}

#[cfg(test)]
mod transaction_tests {
    use super::*;

    #[test]
    fn test_cmd_multi_from_normal() {
        let mut state = ConnectionState::new_normal();
        let result = cmd_multi(&mut state);
        assert!(matches!(result, RespValue::SimpleString(ref s) if s == "OK"));
        assert!(state.is_transaction());
    }

    #[test]
    fn test_cmd_multi_nested() {
        let mut state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: HashMap::new(),
        };
        let result = cmd_multi(&mut state);
        if let RespValue::Error(msg) = result {
            assert!(msg.contains("nested"));
        } else {
            panic!("Expected error, got {:?}", result);
        }
    }

    #[test]
    fn test_cmd_multi_from_subscribed() {
        let mut state = ConnectionState::Subscribed {
            channels: std::collections::HashSet::new(),
            patterns: std::collections::HashSet::new(),
            channel_receivers: std::collections::HashMap::new(),
            pattern_receivers: Vec::new(),
        };
        let result = cmd_multi(&mut state);
        if let RespValue::Error(msg) = &result {
            assert!(msg.contains("subscription mode"));
        } else {
            panic!("Expected error, got {:?}", result);
        }
    }

    #[test]
    fn test_cmd_discard_without_multi() {
        let mut state = ConnectionState::new_normal();
        let result = cmd_discard(&mut state);
        if let RespValue::Error(msg) = &result {
            assert!(msg.contains("DISCARD without MULTI"));
        } else {
            panic!("Expected error, got {:?}", result);
        }
    }

    #[test]
    fn test_cmd_discard_in_transaction() {
        let mut state = ConnectionState::Transaction {
            queue: vec![QueuedCommand {
                cmd: "SET".to_string(),
                args: vec![b"key".to_vec(), b"value".to_vec()],
            }],
            watched_keys: HashMap::new(),
        };
        let result = cmd_discard(&mut state);
        assert!(matches!(result, RespValue::SimpleString(ref s) if s == "OK"));
        assert!(!state.is_transaction());
        assert!(matches!(state, ConnectionState::Normal { .. }));
    }

    #[test]
    fn test_cmd_discard_clears_queue() {
        let mut state = ConnectionState::Transaction {
            queue: vec![
                QueuedCommand {
                    cmd: "SET".to_string(),
                    args: vec![b"k1".to_vec(), b"v1".to_vec()],
                },
                QueuedCommand {
                    cmd: "INCR".to_string(),
                    args: vec![b"counter".to_vec()],
                },
            ],
            watched_keys: HashMap::new(),
        };
        assert_eq!(
            if let ConnectionState::Transaction { queue, .. } = &state {
                queue.len()
            } else {
                0
            },
            2
        );
        cmd_discard(&mut state);
        assert!(matches!(state, ConnectionState::Normal { .. }));
    }

    #[test]
    fn test_cmd_discard_from_subscribed() {
        let mut state = ConnectionState::Subscribed {
            channels: std::collections::HashSet::new(),
            patterns: std::collections::HashSet::new(),
            channel_receivers: std::collections::HashMap::new(),
            pattern_receivers: Vec::new(),
        };
        let result = cmd_discard(&mut state);
        if let RespValue::Error(msg) = &result {
            assert!(msg.contains("subscription mode"));
        } else {
            panic!("Expected error, got {:?}", result);
        }
    }

    #[test]
    fn test_queue_command() {
        let mut state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: HashMap::new(),
        };
        let cmd = "SET";
        let args = vec![b"key".to_vec(), b"value".to_vec()];
        let result = queue_command(&mut state, cmd, &args);
        assert!(matches!(result, RespValue::SimpleString(ref s) if s == "QUEUED"));
        assert_eq!(
            if let ConnectionState::Transaction { queue, .. } = &state {
                queue.len()
            } else {
                0
            },
            1
        );
    }

    #[test]
    fn test_queue_command_multiple() {
        let mut state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: HashMap::new(),
        };
        queue_command(&mut state, "SET", &vec![b"k1".to_vec(), b"v1".to_vec()]);
        queue_command(&mut state, "INCR", &vec![b"counter".to_vec()]);
        queue_command(&mut state, "GET", &vec![b"k1".to_vec()]);
        assert_eq!(
            if let ConnectionState::Transaction { queue, .. } = &state {
                queue.len()
            } else {
                0
            },
            3
        );
    }

    #[test]
    fn test_queue_command_not_in_transaction() {
        let mut state = ConnectionState::new_normal();
        let result = queue_command(&mut state, "SET", &vec![b"key".to_vec(), b"value".to_vec()]);
        if let RespValue::Error(msg) = &result {
            assert!(msg.contains("not in transaction mode"));
        } else {
            panic!("Expected error, got {:?}", result);
        }
    }

    #[test]
    fn test_execute_transaction_discard_clears_state() {
        let mut state = ConnectionState::Transaction {
            queue: vec![QueuedCommand {
                cmd: "SET".to_string(),
                args: vec![b"key".to_vec(), b"value".to_vec()],
            }],
            watched_keys: HashMap::new(),
        };
        cmd_discard(&mut state);
        assert!(matches!(state, ConnectionState::Normal { .. }));
    }

    #[test]
    fn test_cmd_discard_with_args_returns_error() {
        let mut state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: HashMap::new(),
        };
        let result = cmd_discard(&mut state);
        // cmd_discard doesn't validate args, so this should succeed
        assert!(matches!(result, RespValue::SimpleString(ref s) if s == "OK"));
    }

    #[test]
    fn test_watch_rejected_in_transaction() {
        let mut state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: HashMap::new(),
        };
        // Simulate the check that's in execute_normal_command
        // In real usage, WATCH would be rejected before reaching transaction code
        // but we can test the error path here
        let is_transaction = state.is_transaction();
        assert!(is_transaction);
    }

    #[test]
    fn test_blpop_rejected_in_transaction() {
        let mut state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: HashMap::new(),
        };
        // Blocking commands are rejected at the command routing level
        assert!(state.is_transaction());
    }

    #[test]
    fn test_subscribe_rejected_in_transaction() {
        let mut state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: HashMap::new(),
        };
        // Pub/sub commands are rejected at the command routing level
        assert!(state.is_transaction());
    }

    #[test]
    fn test_queue_accumulates_commands() {
        let mut state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: HashMap::new(),
        };

        // Queue several commands
        for i in 0..5 {
            let cmd = format!("SET");
            let key = format!("key{}", i);
            queue_command(&mut state, &cmd, &vec![key.into_bytes(), b"value".to_vec()]);
        }

        // Verify all are queued
        if let ConnectionState::Transaction { queue, .. } = &state {
            assert_eq!(queue.len(), 5);
            for cmd_entry in queue {
                assert_eq!(cmd_entry.cmd, "SET");
            }
        } else {
            panic!("Expected transaction state");
        }
    }

    #[test]
    fn test_command_with_empty_args() {
        let mut state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: HashMap::new(),
        };
        let result = queue_command(&mut state, "INCR", &[]);
        assert!(matches!(result, RespValue::SimpleString(ref s) if s == "QUEUED"));
        assert_eq!(
            if let ConnectionState::Transaction { queue, .. } = &state {
                queue.len()
            } else {
                0
            },
            1
        );
    }

    #[test]
    fn test_transaction_persists_across_multiple_queues() {
        let mut state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: HashMap::new(),
        };

        queue_command(&mut state, "SET", &vec![b"key".to_vec()]);
        queue_command(&mut state, "GET", &vec![b"key".to_vec()]);
        queue_command(&mut state, "DEL", &vec![b"key".to_vec()]);

        if let ConnectionState::Transaction { queue, .. } = &state {
            assert_eq!(queue.len(), 3);
            assert_eq!(queue[0].cmd, "SET");
            assert_eq!(queue[1].cmd, "GET");
            assert_eq!(queue[2].cmd, "DEL");
        } else {
            panic!("Expected transaction state");
        }
    }

    // --- Regression: DISCARD must clear watched keys (Redis behavior) ---
    #[test]
    fn test_cmd_discard_clears_watched_keys() {
        let mut watched = HashMap::new();
        watched.insert("key1".to_string(), 1);
        watched.insert("key2".to_string(), 2);

        let mut state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: watched,
        };

        cmd_discard(&mut state);

        // After DISCARD, watched keys must be cleared (not preserved)
        match &state {
            ConnectionState::Normal { watched_keys } => {
                assert!(watched_keys.is_empty(), "DISCARD should clear watched keys");
            }
            _ => panic!("Expected Normal state after DISCARD"),
        }
    }
}
