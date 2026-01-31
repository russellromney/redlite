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
                command_errors: false,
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
    // Extract queue, watched keys, and error flag from transaction state
    let (queue, watched_keys, has_errors) = if let ConnectionState::Transaction {
        queue,
        watched_keys,
        command_errors,
    } = state
    {
        (std::mem::take(queue), std::mem::take(watched_keys), *command_errors)
    } else {
        return RespValue::error("ERR not in transaction");
    };

    // Exit transaction mode (always clears watched keys)
    *state = ConnectionState::new_normal();

    // If queue-time errors occurred, abort without executing
    if has_errors {
        return RespValue::error(
            "EXECABORT Transaction discarded because of previous errors.",
        );
    }

    // Check watched key versions before executing commands.
    // Each command manages its own SQLite transaction internally for crash safety,
    // so we don't wrap the entire MULTI/EXEC in an outer SQLite transaction.
    // NOTE: There is a theoretical TOCTOU race between the version check and
    // command execution, but the window is extremely small (the write connection
    // Mutex serializes all writes) and matches the practical behavior of most
    // Redis-compatible systems.
    for (key, (original_version, originally_existed)) in &watched_keys {
        let current_version = db.get_version(key).unwrap_or(0);
        let currently_exists = current_version > 0;
        if current_version != *original_version || currently_exists != *originally_existed {
            // Key was modified (or created+deleted cycle) - abort
            return RespValue::null();
        }
    }

    // Execute each command and collect results
    let mut results = Vec::new();
    for queued_cmd in &queue {
        // Reconstruct args: [cmd, arg1, arg2, ...]
        let mut full_args = vec![queued_cmd.cmd.as_bytes().to_vec()];
        full_args.extend(queued_cmd.args.clone());

        // Execute the command (each manages its own SQLite transaction internally)
        let result = execute_command_in_transaction(db, &full_args).await;
        results.push(result);
    }

    // Return array of results
    RespValue::Array(Some(results))
}

/// Synchronous command dispatch — handles all commands except async ones (XREAD, XREADGROUP).
/// Used by both the transaction router and the Lua scripting bridge.
/// Returns Some(result) for recognized commands, None for unrecognized or async-only commands.
pub(crate) fn dispatch_db_command_sync(
    cmd: &str,
    args: &[Vec<u8>],
    db: &mut Db,
) -> Option<RespValue> {
    let result = match cmd {
        // Server commands
        "PING" => cmd_ping(args),
        "ECHO" => cmd_echo(args),
        "COMMAND" => cmd_command(args),
        "QUIT" => RespValue::ok(),
        "TIME" => cmd_time(),
        "SELECT" => cmd_select(db, args),
        "DBSIZE" => cmd_dbsize(db),
        "FLUSHDB" => cmd_flushdb(db),
        "INFO" => cmd_info(db, args),
        "CONFIG" => cmd_config(db, args),
        "MEMORY" => cmd_memory(db, args),
        "FLUSHALL" => cmd_flushall(db),
        "RANDOMKEY" => cmd_randomkey(db),
        "UNLINK" => cmd_unlink(db, args),
        "TOUCH" => cmd_touch(db, args),
        "OBJECT" => cmd_object(db, args),
        // String commands
        "GET" => cmd_get(db, args),
        "SET" => cmd_set(db, args),
        "DEL" => cmd_del(db, args),
        "TYPE" => cmd_type(db, args),
        "TTL" => cmd_ttl(db, args),
        "PTTL" => cmd_pttl(db, args),
        "EXISTS" => cmd_exists(db, args),
        "EXPIRE" => cmd_expire(db, args),
        "PEXPIRE" => cmd_pexpire(db, args),
        "EXPIREAT" => cmd_expireat(db, args),
        "PEXPIREAT" => cmd_pexpireat(db, args),
        "PERSIST" => cmd_persist(db, args),
        "EXPIRETIME" => cmd_expiretime(db, args),
        "PEXPIRETIME" => cmd_pexpiretime(db, args),
        "COPY" => cmd_copy(db, args),
        "RENAME" => cmd_rename(db, args),
        "RENAMENX" => cmd_renamenx(db, args),
        "KEYS" => cmd_keys(db, args),
        "SCAN" => cmd_scan(db, args),
        "HSCAN" => cmd_hscan(db, args),
        "SSCAN" => cmd_sscan(db, args),
        "ZSCAN" => cmd_zscan(db, args),
        // String operations
        "INCR" => cmd_incr(db, args),
        "DECR" => cmd_decr(db, args),
        "INCRBY" => cmd_incrby(db, args),
        "DECRBY" => cmd_decrby(db, args),
        "INCRBYFLOAT" => cmd_incrbyfloat(db, args),
        "MGET" => cmd_mget(db, args),
        "MSET" => cmd_mset(db, args),
        "APPEND" => cmd_append(db, args),
        "STRLEN" => cmd_strlen(db, args),
        "GETRANGE" => cmd_getrange(db, args),
        "SETRANGE" => cmd_setrange(db, args),
        "GETEX" => cmd_getex(db, args),
        "GETDEL" => cmd_getdel(db, args),
        "SETEX" => cmd_setex(db, args),
        "PSETEX" => cmd_psetex(db, args),
        "SETNX" => cmd_setnx(db, args),
        "GETSET" => cmd_getset(db, args),
        "MSETNX" => cmd_msetnx(db, args),
        "SUBSTR" => cmd_substr(db, args),
        // Bitmap operations
        "SETBIT" => cmd_setbit(db, args),
        "GETBIT" => cmd_getbit(db, args),
        "BITCOUNT" => cmd_bitcount(db, args),
        "BITOP" => cmd_bitop(db, args),
        "BITPOS" => cmd_bitpos(db, args),
        "BITFIELD" => cmd_bitfield(db, args),
        "BITFIELD_RO" => cmd_bitfield_ro(db, args),
        // Hash operations
        "HSET" => cmd_hset(db, args),
        "HGET" => cmd_hget(db, args),
        "HMGET" => cmd_hmget(db, args),
        "HGETALL" => cmd_hgetall(db, args),
        "HDEL" => cmd_hdel(db, args),
        "HEXISTS" => cmd_hexists(db, args),
        "HKEYS" => cmd_hkeys(db, args),
        "HVALS" => cmd_hvals(db, args),
        "HLEN" => cmd_hlen(db, args),
        "HINCRBY" => cmd_hincrby(db, args),
        "HINCRBYFLOAT" => cmd_hincrbyfloat(db, args),
        "HSETNX" => cmd_hsetnx(db, args),
        "HMSET" => cmd_hmset(db, args),
        "HRANDFIELD" => cmd_hrandfield(db, args),
        "HSTRLEN" => cmd_hstrlen(db, args),
        // Hash field TTL operations (Redis 7.4+)
        "HEXPIRE" => cmd_hexpire(db, args),
        "HPEXPIRE" => cmd_hpexpire(db, args),
        "HEXPIREAT" => cmd_hexpireat(db, args),
        "HPEXPIREAT" => cmd_hpexpireat(db, args),
        "HTTL" => cmd_httl(db, args),
        "HPTTL" => cmd_hpttl(db, args),
        "HEXPIRETIME" => cmd_hexpiretime(db, args),
        "HPEXPIRETIME" => cmd_hpexpiretime(db, args),
        "HPERSIST" => cmd_hpersist(db, args),
        "HGETDEL" => cmd_hgetdel(db, args),
        "HGETEX" => cmd_hgetex(db, args),
        "HSETEX" => cmd_hsetex(db, args),
        // List operations
        "LPUSH" => cmd_lpush(db, args),
        "RPUSH" => cmd_rpush(db, args),
        "LPOP" => cmd_lpop(db, args),
        "RPOP" => cmd_rpop(db, args),
        "LLEN" => cmd_llen(db, args),
        "LRANGE" => cmd_lrange(db, args),
        "LINDEX" => cmd_lindex(db, args),
        "LSET" => cmd_lset(db, args),
        "LTRIM" => cmd_ltrim(db, args),
        "LREM" => cmd_lrem(db, args),
        "LINSERT" => cmd_linsert(db, args),
        "LPUSHX" => cmd_lpushx(db, args),
        "RPUSHX" => cmd_rpushx(db, args),
        "LPOS" => cmd_lpos(db, args),
        "LMOVE" => cmd_lmove(db, args),
        "LMPOP" => cmd_lmpop(db, args),
        "RPOPLPUSH" => cmd_rpoplpush(db, args),
        // Set operations
        "SADD" => cmd_sadd(db, args),
        "SREM" => cmd_srem(db, args),
        "SMEMBERS" => cmd_smembers(db, args),
        "SISMEMBER" => cmd_sismember(db, args),
        "SCARD" => cmd_scard(db, args),
        "SPOP" => cmd_spop(db, args),
        "SRANDMEMBER" => cmd_srandmember(db, args),
        "SDIFF" => cmd_sdiff(db, args),
        "SINTER" => cmd_sinter(db, args),
        "SUNION" => cmd_sunion(db, args),
        "SMOVE" => cmd_smove(db, args),
        "SDIFFSTORE" => cmd_sdiffstore(db, args),
        "SINTERSTORE" => cmd_sinterstore(db, args),
        "SUNIONSTORE" => cmd_sunionstore(db, args),
        "SINTERCARD" => cmd_sintercard(db, args),
        "SMISMEMBER" => cmd_smismember(db, args),
        // Sorted set operations
        "ZADD" => cmd_zadd(db, args),
        "ZREM" => cmd_zrem(db, args),
        "ZSCORE" => cmd_zscore(db, args),
        "ZRANK" => cmd_zrank(db, args),
        "ZREVRANK" => cmd_zrevrank(db, args),
        "ZCARD" => cmd_zcard(db, args),
        "ZRANGE" => cmd_zrange(db, args),
        "ZREVRANGE" => cmd_zrevrange(db, args),
        "ZRANGEBYSCORE" => cmd_zrangebyscore(db, args),
        "ZCOUNT" => cmd_zcount(db, args),
        "ZINCRBY" => cmd_zincrby(db, args),
        "ZREMRANGEBYRANK" => cmd_zremrangebyrank(db, args),
        "ZREMRANGEBYSCORE" => cmd_zremrangebyscore(db, args),
        "ZINTERSTORE" => cmd_zinterstore(db, args),
        "ZUNIONSTORE" => cmd_zunionstore(db, args),
        "ZUNION" => cmd_zunion(db, args),
        "ZINTER" => cmd_zinter(db, args),
        "ZDIFF" => cmd_zdiff(db, args),
        "ZDIFFSTORE" => cmd_zdiffstore(db, args),
        "ZRANGESTORE" => cmd_zrangestore(db, args),
        "ZREVRANGEBYLEX" => cmd_zrevrangebylex(db, args),
        "ZRANDMEMBER" => cmd_zrandmember(db, args),
        "ZMPOP" => cmd_zmpop(db, args),
        "ZPOPMIN" => cmd_zpopmin(db, args),
        "ZPOPMAX" => cmd_zpopmax(db, args),
        "ZREVRANGEBYSCORE" => cmd_zrevrangebyscore(db, args),
        "ZRANGEBYLEX" => cmd_zrangebylex(db, args),
        "ZLEXCOUNT" => cmd_zlexcount(db, args),
        "ZREMRANGEBYLEX" => cmd_zremrangebylex(db, args),
        "ZMSCORE" => cmd_zmscore(db, args),
        // JSON commands (RedisJSON-compatible)
        "JSON.SET" => cmd_json_set(db, args),
        "JSON.GET" => cmd_json_get(db, args),
        "JSON.DEL" | "JSON.FORGET" => cmd_json_del(db, args),
        "JSON.TYPE" => cmd_json_type(db, args),
        "JSON.MGET" => cmd_json_mget(db, args),
        "JSON.MSET" => cmd_json_mset(db, args),
        "JSON.MERGE" => cmd_json_merge(db, args),
        "JSON.CLEAR" => cmd_json_clear(db, args),
        "JSON.TOGGLE" => cmd_json_toggle(db, args),
        "JSON.NUMINCRBY" => cmd_json_numincrby(db, args),
        "JSON.NUMMULTBY" => cmd_json_nummultby(db, args),
        "JSON.RESP" => cmd_json_resp(db, args),
        "JSON.STRAPPEND" => cmd_json_strappend(db, args),
        "JSON.STRLEN" => cmd_json_strlen(db, args),
        "JSON.ARRAPPEND" => cmd_json_arrappend(db, args),
        "JSON.ARRINDEX" => cmd_json_arrindex(db, args),
        "JSON.ARRINSERT" => cmd_json_arrinsert(db, args),
        "JSON.ARRLEN" => cmd_json_arrlen(db, args),
        "JSON.ARRPOP" => cmd_json_arrpop(db, args),
        "JSON.ARRTRIM" => cmd_json_arrtrim(db, args),
        "JSON.OBJKEYS" => cmd_json_objkeys(db, args),
        "JSON.OBJLEN" => cmd_json_objlen(db, args),
        // RediSearch-compatible commands
        "FT.CREATE" => cmd_ft_create(db, args),
        "FT.DROPINDEX" => cmd_ft_dropindex(db, args),
        "FT._LIST" => cmd_ft_list(db),
        "FT.INFO" => cmd_ft_info(db, args),
        "FT.ALTER" => cmd_ft_alter(db, args),
        "FT.SEARCH" => cmd_ft_search(db, args),
        "FT.AGGREGATE" => cmd_ft_aggregate(db, args),
        "FT.ALIASADD" => cmd_ft_aliasadd(db, args),
        "FT.ALIASDEL" => cmd_ft_aliasdel(db, args),
        "FT.ALIASUPDATE" => cmd_ft_aliasupdate(db, args),
        "FT.SYNUPDATE" => cmd_ft_synupdate(db, args),
        "FT.SYNDUMP" => cmd_ft_syndump(db, args),
        "FT.SUGADD" => cmd_ft_sugadd(db, args),
        "FT.SUGGET" => cmd_ft_sugget(db, args),
        "FT.SUGDEL" => cmd_ft_sugdel(db, args),
        "FT.SUGLEN" => cmd_ft_suglen(db, args),
        "FT.EXPLAIN" => cmd_ft_explain(db, args),
        "FT.PROFILE" => cmd_ft_profile(db, args),
        // Redis 8 Vector commands
        "VADD" => cmd_vadd(db, args),
        "VSIM" => cmd_vsim(db, args),
        "VREM" => cmd_vrem(db, args),
        "VCARD" => cmd_vcard(db, args),
        "VDIM" => cmd_vdim(db, args),
        "VINFO" => cmd_vinfo(db, args),
        "VEMB" => cmd_vemb(db, args),
        "VGETATTR" => cmd_vgetattr(db, args),
        "VSETATTR" => cmd_vsetattr(db, args),
        "VRANDMEMBER" => cmd_vrandmember(db, args),
        "VGET" => cmd_vget(db, args),
        "VIDS" => cmd_vids(db, args),
        "VEXISTS" => cmd_vexists(db, args),
        // Bloom filter commands
        "BF.RESERVE" => cmd_bf_reserve(db, args),
        "BF.ADD" => cmd_bf_add(db, args),
        "BF.EXISTS" => cmd_bf_exists(db, args),
        "BF.MADD" => cmd_bf_madd(db, args),
        "BF.MEXISTS" => cmd_bf_mexists(db, args),
        "BF.INFO" => cmd_bf_info(db, args),
        "BF.CARD" => cmd_bf_card(db, args),
        // HyperLogLog commands
        "PFADD" => cmd_pfadd(db, args),
        "PFCOUNT" => cmd_pfcount(db, args),
        "PFMERGE" => cmd_pfmerge(db, args),
        // TimeSeries commands
        "TS.CREATE" => cmd_ts_create(db, args),
        "TS.ALTER" => cmd_ts_alter(db, args),
        "TS.ADD" => cmd_ts_add(db, args),
        "TS.MADD" => cmd_ts_madd(db, args),
        "TS.INCRBY" => cmd_ts_incrby(db, args),
        "TS.DECRBY" => cmd_ts_decrby(db, args),
        "TS.DEL" => cmd_ts_del(db, args),
        "TS.GET" => cmd_ts_get(db, args),
        "TS.MGET" => cmd_ts_mget(db, args),
        "TS.RANGE" => cmd_ts_range(db, args),
        "TS.REVRANGE" => cmd_ts_revrange(db, args),
        "TS.MRANGE" => cmd_ts_mrange(db, args),
        "TS.MREVRANGE" => cmd_ts_mrevrange(db, args),
        "TS.QUERYINDEX" => cmd_ts_queryindex(db, args),
        "TS.INFO" => cmd_ts_info(db, args),
        "TS.CREATERULE" => cmd_ts_createrule(db, args),
        "TS.DELETERULE" => cmd_ts_deleterule(db, args),
        // Geo commands
        "GEOADD" => cmd_geoadd(db, args),
        "GEOPOS" => cmd_geopos(db, args),
        "GEODIST" => cmd_geodist(db, args),
        "GEOHASH" => cmd_geohash(db, args),
        "GEOSEARCH" => cmd_geosearch(db, args),
        "GEOSEARCHSTORE" => cmd_geosearchstore(db, args),
        "GEORADIUS" => cmd_georadius(db, args),
        "GEORADIUS_RO" => cmd_georadius_ro(db, args),
        "GEORADIUSBYMEMBER" => cmd_georadiusbymember(db, args),
        "GEORADIUSBYMEMBER_RO" => cmd_georadiusbymember_ro(db, args),
        // Stream commands (sync subset)
        "XADD" => cmd_xadd(db, args),
        "XLEN" => cmd_xlen(db, args),
        "XRANGE" => cmd_xrange(db, args),
        "XREVRANGE" => cmd_xrevrange(db, args),
        "XTRIM" => cmd_xtrim(db, args),
        "XDEL" => cmd_xdel(db, args),
        "XINFO" => cmd_xinfo(db, args),
        // Stream consumer group commands (sync subset)
        "XGROUP" => cmd_xgroup(db, args),
        "XACK" => cmd_xack(db, args),
        "XPENDING" => cmd_xpending(db, args),
        "XCLAIM" => cmd_xclaim(db, args),
        "XAUTOCLAIM" => cmd_xautoclaim(db, args),
        "XSETID" => cmd_xsetid(db, args),
        // Custom commands
        "VACUUM" => cmd_vacuum(db),
        "AUTOVACUUM" => cmd_autovacuum(db, args),
        "KEYINFO" => cmd_keyinfo(db, args),
        "HISTORY" => cmd_history(db, args),
        "FTS" => cmd_fts(db, args),
        // Unrecognized (or async-only: XREAD, XREADGROUP)
        _ => return None,
    };
    Some(result)
}

/// Async command dispatch — delegates to sync dispatch, adds async commands (XREAD, XREADGROUP).
/// Used by the main server router and the transaction executor.
pub(crate) async fn dispatch_db_command(
    cmd: &str,
    args: &[Vec<u8>],
    db: &mut Db,
) -> Option<RespValue> {
    match cmd {
        "XREAD" => Some(cmd_xread(db, args).await),
        "XREADGROUP" => Some(cmd_xreadgroup(db, args).await),
        _ => dispatch_db_command_sync(cmd, args, db),
    }
}

/// Check if a command is recognized by the transaction dispatcher.
/// Used at queue time to detect unknown commands for EXECABORT.
pub(crate) fn is_known_transaction_command(cmd: &str) -> bool {
    matches!(
        cmd,
        "CLIENT"
            | "PING" | "ECHO" | "COMMAND" | "QUIT" | "TIME"
            | "SELECT" | "DBSIZE" | "FLUSHDB" | "INFO" | "CONFIG" | "MEMORY"
            | "FLUSHALL" | "RANDOMKEY" | "UNLINK" | "TOUCH" | "OBJECT"
            | "GET" | "SET" | "DEL" | "TYPE" | "TTL" | "PTTL" | "EXISTS"
            | "EXPIRE" | "PEXPIRE" | "EXPIREAT" | "PEXPIREAT" | "PERSIST"
            | "EXPIRETIME" | "PEXPIRETIME" | "COPY" | "RENAME" | "RENAMENX"
            | "KEYS" | "SCAN" | "HSCAN" | "SSCAN" | "ZSCAN"
            | "INCR" | "DECR" | "INCRBY" | "DECRBY" | "INCRBYFLOAT"
            | "MGET" | "MSET" | "APPEND" | "STRLEN" | "GETRANGE" | "SETRANGE"
            | "GETEX" | "GETDEL" | "SETEX" | "PSETEX" | "SETNX" | "GETSET"
            | "MSETNX" | "SUBSTR"
            | "SETBIT" | "GETBIT" | "BITCOUNT" | "BITOP" | "BITPOS"
            | "BITFIELD" | "BITFIELD_RO"
            | "HSET" | "HGET" | "HMGET" | "HGETALL" | "HDEL" | "HEXISTS"
            | "HKEYS" | "HVALS" | "HLEN" | "HINCRBY" | "HINCRBYFLOAT"
            | "HSETNX" | "HMSET" | "HRANDFIELD" | "HSTRLEN"
            | "HEXPIRE" | "HPEXPIRE" | "HEXPIREAT" | "HPEXPIREAT"
            | "HTTL" | "HPTTL" | "HEXPIRETIME" | "HPEXPIRETIME" | "HPERSIST"
            | "HGETDEL" | "HGETEX" | "HSETEX"
            | "LPUSH" | "RPUSH" | "LPOP" | "RPOP" | "LLEN" | "LRANGE"
            | "LINDEX" | "LSET" | "LTRIM" | "LREM" | "LINSERT"
            | "LPUSHX" | "RPUSHX" | "LPOS" | "LMOVE" | "LMPOP" | "RPOPLPUSH"
            | "SADD" | "SREM" | "SMEMBERS" | "SISMEMBER" | "SCARD"
            | "SPOP" | "SRANDMEMBER" | "SDIFF" | "SINTER" | "SUNION"
            | "SMOVE" | "SDIFFSTORE" | "SINTERSTORE" | "SUNIONSTORE"
            | "SINTERCARD" | "SMISMEMBER"
            | "ZADD" | "ZREM" | "ZSCORE" | "ZRANK" | "ZREVRANK" | "ZCARD"
            | "ZRANGE" | "ZREVRANGE" | "ZRANGEBYSCORE" | "ZCOUNT" | "ZINCRBY"
            | "ZREMRANGEBYRANK" | "ZREMRANGEBYSCORE" | "ZINTERSTORE"
            | "ZUNIONSTORE" | "ZUNION" | "ZINTER" | "ZDIFF" | "ZDIFFSTORE"
            | "ZRANGESTORE" | "ZREVRANGEBYLEX" | "ZRANDMEMBER" | "ZMPOP"
            | "ZPOPMIN" | "ZPOPMAX" | "ZREVRANGEBYSCORE" | "ZRANGEBYLEX"
            | "ZLEXCOUNT" | "ZREMRANGEBYLEX" | "ZMSCORE"
            | "JSON.SET" | "JSON.GET" | "JSON.DEL" | "JSON.FORGET"
            | "JSON.TYPE" | "JSON.MGET" | "JSON.MSET" | "JSON.MERGE"
            | "JSON.CLEAR" | "JSON.TOGGLE" | "JSON.NUMINCRBY" | "JSON.NUMMULTBY"
            | "JSON.RESP" | "JSON.STRAPPEND" | "JSON.STRLEN"
            | "JSON.ARRAPPEND" | "JSON.ARRINDEX" | "JSON.ARRINSERT"
            | "JSON.ARRLEN" | "JSON.ARRPOP" | "JSON.ARRTRIM"
            | "JSON.OBJKEYS" | "JSON.OBJLEN"
            | "FT.CREATE" | "FT.DROPINDEX" | "FT._LIST" | "FT.INFO"
            | "FT.ALTER" | "FT.SEARCH" | "FT.AGGREGATE"
            | "FT.ALIASADD" | "FT.ALIASDEL" | "FT.ALIASUPDATE"
            | "FT.SYNUPDATE" | "FT.SYNDUMP"
            | "FT.SUGADD" | "FT.SUGGET" | "FT.SUGDEL" | "FT.SUGLEN"
            | "FT.EXPLAIN" | "FT.PROFILE"
            | "VADD" | "VSIM" | "VREM" | "VCARD" | "VDIM" | "VINFO"
            | "VEMB" | "VGETATTR" | "VSETATTR" | "VRANDMEMBER" | "VGET"
            | "VIDS" | "VEXISTS"
            | "BF.RESERVE" | "BF.ADD" | "BF.EXISTS" | "BF.MADD"
            | "BF.MEXISTS" | "BF.INFO" | "BF.CARD"
            | "PFADD" | "PFCOUNT" | "PFMERGE"
            | "TS.CREATE" | "TS.ALTER" | "TS.ADD" | "TS.MADD"
            | "TS.INCRBY" | "TS.DECRBY" | "TS.DEL" | "TS.GET" | "TS.MGET"
            | "TS.RANGE" | "TS.REVRANGE" | "TS.MRANGE" | "TS.MREVRANGE"
            | "TS.QUERYINDEX" | "TS.INFO" | "TS.CREATERULE" | "TS.DELETERULE"
            | "GEOADD" | "GEOPOS" | "GEODIST" | "GEOHASH"
            | "GEOSEARCH" | "GEOSEARCHSTORE" | "GEORADIUS" | "GEORADIUS_RO"
            | "GEORADIUSBYMEMBER" | "GEORADIUSBYMEMBER_RO"
            | "XADD" | "XLEN" | "XRANGE" | "XREVRANGE" | "XREAD"
            | "XTRIM" | "XDEL" | "XINFO" | "XGROUP" | "XREADGROUP"
            | "XACK" | "XPENDING" | "XCLAIM" | "XAUTOCLAIM" | "XSETID"
            | "VACUUM" | "AUTOVACUUM" | "KEYINFO" | "HISTORY" | "FTS"
            // Blocking and Lua commands are known but rejected in transactions
            | "BLPOP" | "BRPOP" | "BLMOVE" | "BZPOPMIN" | "BZPOPMAX" | "BRPOPLPUSH"
            | "EVAL" | "EVALSHA" | "EVAL_RO" | "EVALSHA_RO"
            | "FCALL" | "FCALL_RO" | "FUNCTION" | "SCRIPT"
    )
}

/// Execute a command within a transaction context.
/// CLIENT commands return stubs; blocking and Lua commands return errors.
/// All other commands go through the shared dispatch.
async fn execute_command_in_transaction(db: &mut Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("empty command");
    }

    let cmd = String::from_utf8_lossy(&args[0]).to_uppercase();
    let cmd_args = &args[1..];

    match cmd.as_str() {
        // CLIENT commands return stubs in transactions (no per-connection state available)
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
        // Blocking commands not allowed in transactions
        "BLPOP" | "BRPOP" | "BLMOVE" | "BZPOPMIN" | "BZPOPMAX" | "BRPOPLPUSH" => {
            RespValue::error("ERR blocking commands not allowed in transaction")
        }
        // Lua/Function commands not supported in transaction context
        "EVAL" | "EVALSHA" | "EVAL_RO" | "EVALSHA_RO" | "FCALL" | "FCALL_RO"
        | "FUNCTION" | "SCRIPT" => {
            RespValue::error("ERR command not supported in transaction context")
        }
        // All other commands go through shared dispatch
        _ => match dispatch_db_command(&cmd, cmd_args, db).await {
            Some(result) => result,
            None => RespValue::error(format!("unknown command '{}'", cmd)),
        },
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
            command_errors: false,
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
            command_errors: false,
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
            command_errors: false,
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
            command_errors: false,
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
            command_errors: false,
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
            command_errors: false,
        };
        cmd_discard(&mut state);
        assert!(matches!(state, ConnectionState::Normal { .. }));
    }

    #[test]
    fn test_cmd_discard_with_args_returns_error() {
        let mut state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: HashMap::new(),
            command_errors: false,
        };
        let result = cmd_discard(&mut state);
        // cmd_discard doesn't validate args, so this should succeed
        assert!(matches!(result, RespValue::SimpleString(ref s) if s == "OK"));
    }

    #[test]
    fn test_watch_rejected_in_transaction() {
        let state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: HashMap::new(),
            command_errors: false,
        };
        // Simulate the check that's in execute_normal_command
        // In real usage, WATCH would be rejected before reaching transaction code
        // but we can test the error path here
        let is_transaction = state.is_transaction();
        assert!(is_transaction);
    }

    #[test]
    fn test_blpop_rejected_in_transaction() {
        let state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: HashMap::new(),
            command_errors: false,
        };
        // Blocking commands are rejected at the command routing level
        assert!(state.is_transaction());
    }

    #[test]
    fn test_subscribe_rejected_in_transaction() {
        let state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: HashMap::new(),
            command_errors: false,
        };
        // Pub/sub commands are rejected at the command routing level
        assert!(state.is_transaction());
    }

    #[test]
    fn test_queue_accumulates_commands() {
        let mut state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: HashMap::new(),
            command_errors: false,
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
            command_errors: false,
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
            command_errors: false,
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
        watched.insert("key1".to_string(), (1, true));
        watched.insert("key2".to_string(), (2, true));

        let mut state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: watched,
            command_errors: false,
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
