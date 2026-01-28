use rusqlite::{params, Connection};
use std::collections::HashMap;

use super::Db;
use crate::error::{KvError, Result};
use crate::types::{
    ConsumerGroupInfo, ConsumerInfo, KeyType, PendingEntry, PendingSummary, StreamEntry,
    StreamId, StreamInfo,
};

impl Db {
    // --- Session 13: Stream Operations ---

    /// Get or create a stream key, returning the key_id
    fn get_or_create_stream_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        // Check if key exists and is correct type
        let existing: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match existing {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Expired - delete and create new
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        return self.create_stream_key(conn, key);
                    }
                }
                // Check type
                if key_type != KeyType::Stream as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(key_id)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => self.create_stream_key(conn, key),
            Err(e) => Err(e.into()),
        }
    }

    fn create_stream_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        conn.execute(
            "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1)",
            params![db, key, KeyType::Stream as i32, now],
        )?;

        Ok(conn.last_insert_rowid())
    }

    /// Get stream key_id if it exists and is the correct type
    fn get_stream_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        return Ok(None);
                    }
                }
                // Check type
                if key_type != KeyType::Stream as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Encode field-value pairs as MessagePack
    fn encode_stream_fields(fields: &[(&[u8], &[u8])]) -> Vec<u8> {
        // Convert to owned vecs for serialization
        let data: Vec<(Vec<u8>, Vec<u8>)> = fields
            .iter()
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .collect();
        rmp_serde::to_vec(&data).unwrap_or_default()
    }

    /// Decode MessagePack to field-value pairs
    fn decode_stream_fields(data: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        rmp_serde::from_slice(data).unwrap_or_default()
    }

    /// Get the last entry ID for a stream, or (0, 0) if empty
    fn get_last_stream_id(&self, conn: &Connection, key_id: i64) -> StreamId {
        let result: std::result::Result<(i64, i64), _> = conn.query_row(
            "SELECT entry_ms, entry_seq FROM streams WHERE key_id = ?1 ORDER BY entry_ms DESC, entry_seq DESC LIMIT 1",
            params![key_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        );

        match result {
            Ok((ms, seq)) => StreamId::new(ms, seq),
            Err(_) => StreamId::new(0, 0),
        }
    }

    /// XADD key [NOMKSTREAM] [MAXLEN|MINID [=|~] threshold] *|id field value [field value ...]
    /// Returns the entry ID that was added
    pub fn xadd(
        &self,
        key: &str,
        id: Option<StreamId>, // None means auto-generate with *
        fields: &[(&[u8], &[u8])],
        nomkstream: bool,
        maxlen: Option<i64>,
        minid: Option<StreamId>,
        approximate: bool,
    ) -> Result<Option<StreamId>> {
        if fields.is_empty() {
            return Err(KvError::SyntaxError);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        // Check if stream exists
        let existing_key_id = self.get_stream_key_id(&conn, key)?;

        // Handle NOMKSTREAM - don't create if stream doesn't exist
        if nomkstream && existing_key_id.is_none() {
            return Ok(None);
        }

        let key_id = match existing_key_id {
            Some(id) => id,
            None => self.create_stream_key(&conn, key)?,
        };

        // Determine the entry ID
        let last_id = self.get_last_stream_id(&conn, key_id);
        let entry_id = match id {
            Some(explicit_id) => {
                // Explicit ID must be greater than last ID
                if explicit_id <= last_id && last_id != StreamId::new(0, 0) {
                    return Err(KvError::InvalidData); // ID is equal or smaller than last
                }
                if explicit_id.ms == 0 && explicit_id.seq == 0 {
                    return Err(KvError::InvalidData); // 0-0 is not allowed
                }
                explicit_id
            }
            None => {
                // Auto-generate: use current time, increment seq if same ms
                if now > last_id.ms {
                    StreamId::new(now, 0)
                } else {
                    StreamId::new(last_id.ms, last_id.seq + 1)
                }
            }
        };

        // Encode fields as MessagePack
        let data = Self::encode_stream_fields(fields);

        // Insert the entry
        conn.execute(
            "INSERT INTO streams (key_id, entry_ms, entry_seq, data, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![key_id, entry_id.ms, entry_id.seq, data, now],
        )?;

        // Update key timestamp
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Apply MAXLEN trimming
        if let Some(max) = maxlen {
            self.trim_stream_maxlen(&conn, key_id, max, approximate)?;
        }

        // Apply MINID trimming
        if let Some(min) = minid {
            self.trim_stream_minid(&conn, key_id, min)?;
        }

        // Release lock before async notification
        drop(conn);

        // Record history for XADD operation
        let _ = self.record_history(self.selected_db, key, "XADD", None);

        // Notify waiting readers in server mode
        if self.is_server_mode() {
            let key = key.to_string();
            let db = self.clone();
            tokio::spawn(async move {
                let _ = db.notify_key(&key).await;
            });
        }

        Ok(Some(entry_id))
    }

    /// Trim stream to MAXLEN
    fn trim_stream_maxlen(
        &self,
        conn: &Connection,
        key_id: i64,
        maxlen: i64,
        _approximate: bool, // For now, we always do exact trimming
    ) -> Result<i64> {
        // Delete oldest entries to keep at most maxlen entries
        let deleted = conn.execute(
            "DELETE FROM streams WHERE key_id = ?1 AND id NOT IN (
                SELECT id FROM streams WHERE key_id = ?1
                ORDER BY entry_ms DESC, entry_seq DESC
                LIMIT ?2
            )",
            params![key_id, maxlen],
        )?;
        Ok(deleted as i64)
    }

    /// Trim stream by MINID
    fn trim_stream_minid(&self, conn: &Connection, key_id: i64, minid: StreamId) -> Result<i64> {
        // Delete entries with ID less than minid
        let deleted = conn.execute(
            "DELETE FROM streams WHERE key_id = ?1 AND (entry_ms < ?2 OR (entry_ms = ?2 AND entry_seq < ?3))",
            params![key_id, minid.ms, minid.seq],
        )?;
        Ok(deleted as i64)
    }

    /// XLEN key - get number of entries in stream
    pub fn xlen(&self, key: &str) -> Result<i64> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM streams WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        Ok(count)
    }

    /// XRANGE key start end [COUNT count] - get entries in ID range
    pub fn xrange(
        &self,
        key: &str,
        start: StreamId,
        end: StreamId,
        count: Option<i64>,
    ) -> Result<Vec<StreamEntry>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };


        // Use a large default limit if no count specified
        let limit = count.unwrap_or(i64::MAX);

        let mut stmt = conn.prepare(
            "SELECT entry_ms, entry_seq, data FROM streams
             WHERE key_id = ?1
             AND (entry_ms > ?2 OR (entry_ms = ?2 AND entry_seq >= ?3))
             AND (entry_ms < ?4 OR (entry_ms = ?4 AND entry_seq <= ?5))
             ORDER BY entry_ms ASC, entry_seq ASC
             LIMIT ?6",
        )?;

        let entries: Vec<StreamEntry> = stmt
            .query_map(
                params![key_id, start.ms, start.seq, end.ms, end.seq, limit],
                |row| {
                    let ms: i64 = row.get(0)?;
                    let seq: i64 = row.get(1)?;
                    let data: Vec<u8> = row.get(2)?;
                    Ok(StreamEntry::new(
                        StreamId::new(ms, seq),
                        Self::decode_stream_fields(&data),
                    ))
                },
            )?
            .filter_map(|r| r.ok())
            .collect();

        Ok(entries)
    }

    /// XREVRANGE key end start [COUNT count] - get entries in reverse ID range
    pub fn xrevrange(
        &self,
        key: &str,
        end: StreamId,
        start: StreamId,
        count: Option<i64>,
    ) -> Result<Vec<StreamEntry>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        // Use a large default limit if no count specified
        let limit = count.unwrap_or(i64::MAX);

        let mut stmt = conn.prepare(
            "SELECT entry_ms, entry_seq, data FROM streams
             WHERE key_id = ?1
             AND (entry_ms > ?2 OR (entry_ms = ?2 AND entry_seq >= ?3))
             AND (entry_ms < ?4 OR (entry_ms = ?4 AND entry_seq <= ?5))
             ORDER BY entry_ms DESC, entry_seq DESC
             LIMIT ?6",
        )?;

        let entries: Vec<StreamEntry> = stmt
            .query_map(
                params![key_id, start.ms, start.seq, end.ms, end.seq, limit],
                |row| {
                    let ms: i64 = row.get(0)?;
                    let seq: i64 = row.get(1)?;
                    let data: Vec<u8> = row.get(2)?;
                    Ok(StreamEntry::new(
                        StreamId::new(ms, seq),
                        Self::decode_stream_fields(&data),
                    ))
                },
            )?
            .filter_map(|r| r.ok())
            .collect();

        Ok(entries)
    }

    /// XREAD [COUNT count] STREAMS key [key ...] id [id ...]
    /// Returns entries from multiple streams starting after the given IDs
    pub fn xread(
        &self,
        keys: &[&str],
        ids: &[StreamId],
        count: Option<i64>,
    ) -> Result<Vec<(String, Vec<StreamEntry>)>> {
        if keys.len() != ids.len() {
            return Err(KvError::SyntaxError);
        }

        self.maybe_autovacuum();
        let mut results = Vec::new();

        for (key, id) in keys.iter().zip(ids.iter()) {
            // Get entries after the given ID (exclusive)
            let start = if id.seq == i64::MAX {
                StreamId::new(id.ms + 1, 0)
            } else {
                StreamId::new(id.ms, id.seq + 1)
            };
            let entries = self.xrange(key, start, StreamId::max(), count)?;
            if !entries.is_empty() {
                results.push(((*key).to_string(), entries));
            }
        }

        Ok(results)
    }

    /// XTRIM key MAXLEN|MINID [=|~] threshold
    pub fn xtrim(
        &self,
        key: &str,
        maxlen: Option<i64>,
        minid: Option<StreamId>,
        _approximate: bool,
    ) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let deleted = if let Some(max) = maxlen {
            self.trim_stream_maxlen(&conn, key_id, max, _approximate)?
        } else if let Some(min) = minid {
            self.trim_stream_minid(&conn, key_id, min)?
        } else {
            0
        };

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(deleted)
    }

    /// XDEL key id [id ...] - delete specific entries
    pub fn xdel(&self, key: &str, ids: &[StreamId]) -> Result<i64> {
        if ids.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let mut deleted = 0i64;
        for id in ids {
            let count = conn.execute(
                "DELETE FROM streams WHERE key_id = ?1 AND entry_ms = ?2 AND entry_seq = ?3",
                params![key_id, id.ms, id.seq],
            )?;
            deleted += count as i64;
        }

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(deleted)
    }

    /// XINFO STREAM key - get stream info
    pub fn xinfo_stream(&self, key: &str) -> Result<Option<StreamInfo>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        // Get length
        let length: i64 = conn.query_row(
            "SELECT COUNT(*) FROM streams WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        // Get last generated ID
        let last_id = self.get_last_stream_id(&conn, key_id);

        // Get first entry
        let first_entry: Option<StreamEntry> = conn
            .query_row(
                "SELECT entry_ms, entry_seq, data FROM streams WHERE key_id = ?1 ORDER BY entry_ms ASC, entry_seq ASC LIMIT 1",
                params![key_id],
                |row| {
                    let ms: i64 = row.get(0)?;
                    let seq: i64 = row.get(1)?;
                    let data: Vec<u8> = row.get(2)?;
                    Ok(StreamEntry::new(StreamId::new(ms, seq), Self::decode_stream_fields(&data)))
                },
            )
            .ok();

        // Get last entry
        let last_entry: Option<StreamEntry> = conn
            .query_row(
                "SELECT entry_ms, entry_seq, data FROM streams WHERE key_id = ?1 ORDER BY entry_ms DESC, entry_seq DESC LIMIT 1",
                params![key_id],
                |row| {
                    let ms: i64 = row.get(0)?;
                    let seq: i64 = row.get(1)?;
                    let data: Vec<u8> = row.get(2)?;
                    Ok(StreamEntry::new(StreamId::new(ms, seq), Self::decode_stream_fields(&data)))
                },
            )
            .ok();

        Ok(Some(StreamInfo {
            length,
            radix_tree_keys: 0,
            radix_tree_nodes: 0,
            last_generated_id: last_id,
            first_entry,
            last_entry,
        }))
    }

    // ==================== Consumer Group Operations ====================

    /// XGROUP CREATE key groupname id|$ [MKSTREAM]
    /// Creates a consumer group for a stream
    pub fn xgroup_create(
        &self,
        key: &str,
        group: &str,
        id: StreamId,
        mkstream: bool,
    ) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Check if stream exists
        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => {
                if mkstream {
                    // Create empty stream
                    self.create_stream_key(&conn, key)?
                } else {
                    return Err(KvError::NoSuchKey);
                }
            }
        };

        // Check if group already exists
        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM stream_groups WHERE key_id = ?1 AND name = ?2",
                params![key_id, group],
                |_| Ok(true),
            )
            .unwrap_or(false);

        if exists {
            return Err(KvError::BusyGroup);
        }

        // Resolve StreamId::max() (representing "$") to the actual last entry ID
        let resolved_id = if id.ms == i64::MAX && id.seq == i64::MAX {
            self.get_last_stream_id(&conn, key_id)
        } else {
            id
        };

        // Create the group
        conn.execute(
            "INSERT INTO stream_groups (key_id, name, last_ms, last_seq) VALUES (?1, ?2, ?3, ?4)",
            params![key_id, group, resolved_id.ms, resolved_id.seq],
        )?;

        Ok(true)
    }

    /// XGROUP DESTROY key groupname
    /// Destroys a consumer group
    pub fn xgroup_destroy(&self, key: &str, group: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(false),
        };

        let deleted = conn.execute(
            "DELETE FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
        )?;

        Ok(deleted > 0)
    }

    /// XGROUP SETID key groupname id|$
    /// Sets the last delivered ID for a consumer group
    pub fn xgroup_setid(&self, key: &str, group: &str, id: StreamId) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Err(KvError::NoSuchKey),
        };

        let updated = conn.execute(
            "UPDATE stream_groups SET last_ms = ?1, last_seq = ?2 WHERE key_id = ?3 AND name = ?4",
            params![id.ms, id.seq, key_id, group],
        )?;

        if updated == 0 {
            return Err(KvError::NoGroup);
        }

        Ok(true)
    }

    /// XGROUP CREATECONSUMER key groupname consumername
    /// Creates a consumer in a consumer group
    pub fn xgroup_createconsumer(&self, key: &str, group: &str, consumer: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Err(KvError::NoSuchKey),
        };

        // Get group_id
        let group_id: i64 = match conn.query_row(
            "SELECT id FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
            |row| row.get(0),
        ) {
            Ok(id) => id,
            Err(_) => return Err(KvError::NoGroup),
        };

        // Check if consumer exists
        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM stream_consumers WHERE group_id = ?1 AND name = ?2",
                params![group_id, consumer],
                |_| Ok(true),
            )
            .unwrap_or(false);

        if exists {
            return Ok(false); // Consumer already exists
        }

        // Create consumer
        conn.execute(
            "INSERT INTO stream_consumers (group_id, name, seen_time) VALUES (?1, ?2, ?3)",
            params![group_id, consumer, now],
        )?;

        Ok(true)
    }

    /// XGROUP DELCONSUMER key groupname consumername
    /// Deletes a consumer from a consumer group
    /// Returns the number of pending entries that were deleted
    pub fn xgroup_delconsumer(&self, key: &str, group: &str, consumer: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Err(KvError::NoSuchKey),
        };

        // Get group_id
        let group_id: i64 = match conn.query_row(
            "SELECT id FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
            |row| row.get(0),
        ) {
            Ok(id) => id,
            Err(_) => return Err(KvError::NoGroup),
        };

        // Count pending entries for this consumer
        let pending_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM stream_pending WHERE group_id = ?1 AND consumer = ?2",
                params![group_id, consumer],
                |row| row.get(0),
            )
            .unwrap_or(0);

        // Delete pending entries for this consumer
        conn.execute(
            "DELETE FROM stream_pending WHERE group_id = ?1 AND consumer = ?2",
            params![group_id, consumer],
        )?;

        // Delete consumer
        conn.execute(
            "DELETE FROM stream_consumers WHERE group_id = ?1 AND name = ?2",
            params![group_id, consumer],
        )?;

        Ok(pending_count)
    }

    /// Helper: Get or create a consumer in a group
    fn get_or_create_consumer(
        &self,
        conn: &Connection,
        group_id: i64,
        consumer: &str,
    ) -> Result<i64> {
        let now = Self::now_ms();

        // Try to get existing consumer
        let result = conn.query_row(
            "SELECT id FROM stream_consumers WHERE group_id = ?1 AND name = ?2",
            params![group_id, consumer],
            |row| row.get(0),
        );

        match result {
            Ok(id) => {
                // Update seen_time
                conn.execute(
                    "UPDATE stream_consumers SET seen_time = ?1 WHERE id = ?2",
                    params![now, id],
                )?;
                Ok(id)
            }
            Err(_) => {
                // Create new consumer
                conn.execute(
                    "INSERT INTO stream_consumers (group_id, name, seen_time) VALUES (?1, ?2, ?3)",
                    params![group_id, consumer, now],
                )?;
                Ok(conn.last_insert_rowid())
            }
        }
    }

    /// Helper: Get group info (id, last_ms, last_seq) for a stream
    fn get_group_info(
        &self,
        conn: &Connection,
        key_id: i64,
        group: &str,
    ) -> Result<Option<(i64, i64, i64)>> {
        let result = conn.query_row(
            "SELECT id, last_ms, last_seq FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok(info) => Ok(Some(info)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Helper: Get stream entry by stream_id (ms, seq)
    fn get_stream_entry_id(
        &self,
        conn: &Connection,
        key_id: i64,
        stream_id: &StreamId,
    ) -> Option<i64> {
        conn.query_row(
            "SELECT id FROM streams WHERE key_id = ?1 AND entry_ms = ?2 AND entry_seq = ?3",
            params![key_id, stream_id.ms, stream_id.seq],
            |row| row.get(0),
        )
        .ok()
    }

    /// XREADGROUP GROUP group consumer [COUNT count] [NOACK] STREAMS key [key ...] id [id ...]
    /// Reads from streams as part of a consumer group
    pub fn xreadgroup(
        &self,
        group: &str,
        consumer: &str,
        keys: &[&str],
        ids: &[&str], // ">" means new, other IDs mean pending
        count: Option<i64>,
        noack: bool,
    ) -> Result<Vec<(String, Vec<StreamEntry>)>> {
        if keys.len() != ids.len() {
            return Err(KvError::SyntaxError);
        }

        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();
        let mut results = Vec::new();

        for (key, id_str) in keys.iter().zip(ids.iter()) {
            let key_id = match self.get_stream_key_id(&conn, key)? {
                Some(id) => id,
                None => continue,
            };

            let (group_id, last_ms, last_seq) = match self.get_group_info(&conn, key_id, group)? {
                Some(info) => info,
                None => return Err(KvError::NoGroup),
            };

            // Ensure consumer exists
            self.get_or_create_consumer(&conn, group_id, consumer)?;

            let entries: Vec<StreamEntry> = if *id_str == ">" {
                // Read new entries (after last_delivered_id)
                let start = StreamId::new(last_ms, last_seq.saturating_add(1));

                let limit = count.unwrap_or(i64::MAX);

                let mut stmt = conn.prepare(
                    "SELECT id, entry_ms, entry_seq, data FROM streams
                     WHERE key_id = ?1
                     AND (entry_ms > ?2 OR (entry_ms = ?2 AND entry_seq >= ?3))
                     ORDER BY entry_ms ASC, entry_seq ASC
                     LIMIT ?4",
                )?;

                let entries: Vec<(i64, StreamEntry)> = stmt
                    .query_map(params![key_id, start.ms, start.seq, limit], |row| {
                        let db_id: i64 = row.get(0)?;
                        let ms: i64 = row.get(1)?;
                        let seq: i64 = row.get(2)?;
                        let data: Vec<u8> = row.get(3)?;
                        Ok((
                            db_id,
                            StreamEntry::new(
                                StreamId::new(ms, seq),
                                Self::decode_stream_fields(&data),
                            ),
                        ))
                    })?
                    .filter_map(|r| r.ok())
                    .collect();

                // Update last_delivered_id and add to pending (unless NOACK)
                // Safety: we check is_empty() above, but use if-let to avoid unwrap
                if let Some(last_entry) = entries.last() {
                    conn.execute(
                        "UPDATE stream_groups SET last_ms = ?1, last_seq = ?2 WHERE id = ?3",
                        params![last_entry.1.id.ms, last_entry.1.id.seq, group_id],
                    )?;

                    if !noack {
                        for (db_id, _entry) in &entries {
                            conn.execute(
                                "INSERT OR REPLACE INTO stream_pending
                                 (key_id, group_id, entry_id, consumer, delivered_at, delivery_count)
                                 VALUES (?1, ?2, ?3, ?4, ?5, 1)",
                                params![key_id, group_id, db_id, consumer, now],
                            )?;
                        }
                    }
                }

                entries.into_iter().map(|(_, e)| e).collect()
            } else {
                // Read pending entries for this consumer (re-delivery)
                let start_id = if *id_str == "0" || *id_str == "0-0" {
                    StreamId::min()
                } else {
                    match StreamId::parse(id_str) {
                        Some(id) => id,
                        None => return Err(KvError::SyntaxError),
                    }
                };

                let limit = count.unwrap_or(i64::MAX);

                // Get pending entries for this consumer
                let mut stmt = conn.prepare(
                    "SELECT s.id, s.entry_ms, s.entry_seq, s.data, sp.id as pending_id
                     FROM stream_pending sp
                     JOIN streams s ON s.id = sp.entry_id
                     WHERE sp.group_id = ?1 AND sp.consumer = ?2
                     AND (s.entry_ms > ?3 OR (s.entry_ms = ?3 AND s.entry_seq >= ?4))
                     ORDER BY s.entry_ms ASC, s.entry_seq ASC
                     LIMIT ?5",
                )?;

                let entries: Vec<(i64, StreamEntry, i64)> = stmt
                    .query_map(
                        params![group_id, consumer, start_id.ms, start_id.seq, limit],
                        |row| {
                            let db_id: i64 = row.get(0)?;
                            let ms: i64 = row.get(1)?;
                            let seq: i64 = row.get(2)?;
                            let data: Vec<u8> = row.get(3)?;
                            let pending_id: i64 = row.get(4)?;
                            Ok((
                                db_id,
                                StreamEntry::new(
                                    StreamId::new(ms, seq),
                                    Self::decode_stream_fields(&data),
                                ),
                                pending_id,
                            ))
                        },
                    )?
                    .filter_map(|r| r.ok())
                    .collect();

                // Update delivery count and time
                for (_, _, pending_id) in &entries {
                    conn.execute(
                        "UPDATE stream_pending SET delivered_at = ?1, delivery_count = delivery_count + 1 WHERE id = ?2",
                        params![now, pending_id],
                    )?;
                }

                entries.into_iter().map(|(_, e, _)| e).collect()
            };

            if !entries.is_empty() {
                results.push(((*key).to_string(), entries));
            }
        }

        Ok(results)
    }

    /// XACK key group id [id ...]
    /// Acknowledges messages, removing them from the pending list
    pub fn xack(&self, key: &str, group: &str, ids: &[StreamId]) -> Result<i64> {
        if ids.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let group_id: i64 = match conn.query_row(
            "SELECT id FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
            |row| row.get(0),
        ) {
            Ok(id) => id,
            Err(_) => return Ok(0), // Group doesn't exist
        };

        let mut acked = 0i64;
        for id in ids {
            // Find the stream entry id
            if let Some(entry_id) = self.get_stream_entry_id(&conn, key_id, id) {
                let deleted = conn.execute(
                    "DELETE FROM stream_pending WHERE group_id = ?1 AND entry_id = ?2",
                    params![group_id, entry_id],
                )?;
                acked += deleted as i64;
            }
        }

        Ok(acked)
    }

    /// XPENDING key group [[IDLE min-idle-time] start end count [consumer]]
    /// Returns pending entries info
    pub fn xpending_summary(&self, key: &str, group: &str) -> Result<PendingSummary> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => {
                return Ok(PendingSummary {
                    count: 0,
                    smallest_id: None,
                    largest_id: None,
                    consumers: vec![],
                })
            }
        };

        let group_id: i64 = match conn.query_row(
            "SELECT id FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
            |row| row.get(0),
        ) {
            Ok(id) => id,
            Err(_) => return Err(KvError::NoGroup),
        };

        // Get total count
        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM stream_pending WHERE group_id = ?1",
            params![group_id],
            |row| row.get(0),
        )?;

        if count == 0 {
            return Ok(PendingSummary {
                count: 0,
                smallest_id: None,
                largest_id: None,
                consumers: vec![],
            });
        }

        // Get smallest ID
        let smallest_id: Option<StreamId> = conn
            .query_row(
                "SELECT s.entry_ms, s.entry_seq FROM stream_pending sp
             JOIN streams s ON s.id = sp.entry_id
             WHERE sp.group_id = ?1
             ORDER BY s.entry_ms ASC, s.entry_seq ASC LIMIT 1",
                params![group_id],
                |row| Ok(StreamId::new(row.get(0)?, row.get(1)?)),
            )
            .ok();

        // Get largest ID
        let largest_id: Option<StreamId> = conn
            .query_row(
                "SELECT s.entry_ms, s.entry_seq FROM stream_pending sp
             JOIN streams s ON s.id = sp.entry_id
             WHERE sp.group_id = ?1
             ORDER BY s.entry_ms DESC, s.entry_seq DESC LIMIT 1",
                params![group_id],
                |row| Ok(StreamId::new(row.get(0)?, row.get(1)?)),
            )
            .ok();

        // Get per-consumer counts
        let mut stmt = conn.prepare(
            "SELECT consumer, COUNT(*) FROM stream_pending WHERE group_id = ?1 GROUP BY consumer",
        )?;
        let consumers: Vec<(String, i64)> = stmt
            .query_map(params![group_id], |row| Ok((row.get(0)?, row.get(1)?)))?
            .filter_map(|r| r.ok())
            .collect();

        Ok(PendingSummary {
            count,
            smallest_id,
            largest_id,
            consumers,
        })
    }

    /// XPENDING key group [IDLE min-idle-time] start end count [consumer]
    /// Returns detailed pending entries
    pub fn xpending_range(
        &self,
        key: &str,
        group: &str,
        start: StreamId,
        end: StreamId,
        count: i64,
        consumer: Option<&str>,
        idle_time: Option<i64>,
    ) -> Result<Vec<PendingEntry>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let group_id: i64 = match conn.query_row(
            "SELECT id FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
            |row| row.get(0),
        ) {
            Ok(id) => id,
            Err(_) => return Err(KvError::NoGroup),
        };

        // Build query based on options
        let (sql, params_vec): (String, Vec<Box<dyn rusqlite::ToSql>>) =
            if let Some(c) = consumer {
                if let Some(idle) = idle_time {
                    let idle_cutoff = now - idle;
                    (
                    "SELECT s.entry_ms, s.entry_seq, sp.consumer, sp.delivered_at, sp.delivery_count
                     FROM stream_pending sp
                     JOIN streams s ON s.id = sp.entry_id
                     WHERE sp.group_id = ?1 AND sp.consumer = ?2 AND sp.delivered_at <= ?3
                     AND (s.entry_ms > ?4 OR (s.entry_ms = ?4 AND s.entry_seq >= ?5))
                     AND (s.entry_ms < ?6 OR (s.entry_ms = ?6 AND s.entry_seq <= ?7))
                     ORDER BY s.entry_ms ASC, s.entry_seq ASC
                     LIMIT ?8".to_string(),
                    vec![
                        Box::new(group_id) as Box<dyn rusqlite::ToSql>,
                        Box::new(c.to_string()),
                        Box::new(idle_cutoff),
                        Box::new(start.ms),
                        Box::new(start.seq),
                        Box::new(end.ms),
                        Box::new(end.seq),
                        Box::new(count),
                    ],
                )
                } else {
                    (
                    "SELECT s.entry_ms, s.entry_seq, sp.consumer, sp.delivered_at, sp.delivery_count
                     FROM stream_pending sp
                     JOIN streams s ON s.id = sp.entry_id
                     WHERE sp.group_id = ?1 AND sp.consumer = ?2
                     AND (s.entry_ms > ?3 OR (s.entry_ms = ?3 AND s.entry_seq >= ?4))
                     AND (s.entry_ms < ?5 OR (s.entry_ms = ?5 AND s.entry_seq <= ?6))
                     ORDER BY s.entry_ms ASC, s.entry_seq ASC
                     LIMIT ?7".to_string(),
                    vec![
                        Box::new(group_id) as Box<dyn rusqlite::ToSql>,
                        Box::new(c.to_string()),
                        Box::new(start.ms),
                        Box::new(start.seq),
                        Box::new(end.ms),
                        Box::new(end.seq),
                        Box::new(count),
                    ],
                )
                }
            } else if let Some(idle) = idle_time {
                let idle_cutoff = now - idle;
                (
                "SELECT s.entry_ms, s.entry_seq, sp.consumer, sp.delivered_at, sp.delivery_count
                 FROM stream_pending sp
                 JOIN streams s ON s.id = sp.entry_id
                 WHERE sp.group_id = ?1 AND sp.delivered_at <= ?2
                 AND (s.entry_ms > ?3 OR (s.entry_ms = ?3 AND s.entry_seq >= ?4))
                 AND (s.entry_ms < ?5 OR (s.entry_ms = ?5 AND s.entry_seq <= ?6))
                 ORDER BY s.entry_ms ASC, s.entry_seq ASC
                 LIMIT ?7".to_string(),
                vec![
                    Box::new(group_id) as Box<dyn rusqlite::ToSql>,
                    Box::new(idle_cutoff),
                    Box::new(start.ms),
                    Box::new(start.seq),
                    Box::new(end.ms),
                    Box::new(end.seq),
                    Box::new(count),
                ],
            )
            } else {
                (
                "SELECT s.entry_ms, s.entry_seq, sp.consumer, sp.delivered_at, sp.delivery_count
                 FROM stream_pending sp
                 JOIN streams s ON s.id = sp.entry_id
                 WHERE sp.group_id = ?1
                 AND (s.entry_ms > ?2 OR (s.entry_ms = ?2 AND s.entry_seq >= ?3))
                 AND (s.entry_ms < ?4 OR (s.entry_ms = ?4 AND s.entry_seq <= ?5))
                 ORDER BY s.entry_ms ASC, s.entry_seq ASC
                 LIMIT ?6".to_string(),
                vec![
                    Box::new(group_id) as Box<dyn rusqlite::ToSql>,
                    Box::new(start.ms),
                    Box::new(start.seq),
                    Box::new(end.ms),
                    Box::new(end.seq),
                    Box::new(count),
                ],
            )
            };

        let mut stmt = conn.prepare(&sql)?;
        let params_refs: Vec<&dyn rusqlite::ToSql> =
            params_vec.iter().map(|p| p.as_ref()).collect();

        let entries: Vec<PendingEntry> = stmt
            .query_map(params_refs.as_slice(), |row| {
                let ms: i64 = row.get(0)?;
                let seq: i64 = row.get(1)?;
                let consumer: String = row.get(2)?;
                let delivered_at: i64 = row.get(3)?;
                let delivery_count: i64 = row.get(4)?;
                Ok(PendingEntry {
                    id: StreamId::new(ms, seq),
                    consumer,
                    idle: now - delivered_at,
                    delivery_count,
                })
            })?
            .filter_map(|r| r.ok())
            .collect();

        Ok(entries)
    }

    /// XCLAIM key group consumer min-idle-time id [id ...] [IDLE ms] [TIME ms] [RETRYCOUNT count] [FORCE] [JUSTID]
    /// Claims pending entries and transfers them to a different consumer
    pub fn xclaim(
        &self,
        key: &str,
        group: &str,
        consumer: &str,
        min_idle_time: i64,
        ids: &[StreamId],
        idle_ms: Option<i64>,
        time_ms: Option<i64>,
        retry_count: Option<i64>,
        force: bool,
        justid: bool,
    ) -> Result<Vec<StreamEntry>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let group_id: i64 = match conn.query_row(
            "SELECT id FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
            |row| row.get(0),
        ) {
            Ok(id) => id,
            Err(_) => return Err(KvError::NoGroup),
        };

        // Ensure consumer exists
        self.get_or_create_consumer(&conn, group_id, consumer)?;

        let idle_cutoff = now - min_idle_time;
        let new_delivered_at = time_ms.unwrap_or(now);
        let new_idle = if let Some(idle) = idle_ms {
            now - idle
        } else {
            new_delivered_at
        };

        let mut claimed = Vec::new();

        for id in ids {
            // Get the stream entry
            let entry_result: std::result::Result<(i64, Vec<u8>), _> = conn.query_row(
                "SELECT id, data FROM streams WHERE key_id = ?1 AND entry_ms = ?2 AND entry_seq = ?3",
                params![key_id, id.ms, id.seq],
                |row| Ok((row.get(0)?, row.get(1)?)),
            );

            let (entry_id, data) = match entry_result {
                Ok((eid, d)) => (eid, d),
                Err(_) => continue, // Entry doesn't exist
            };

            // Check if entry is in pending list and meets idle requirement
            let pending_info: Option<(i64, i64, i64)> = conn
                .query_row(
                    "SELECT id, delivered_at, delivery_count FROM stream_pending
                 WHERE group_id = ?1 AND entry_id = ?2",
                    params![group_id, entry_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .ok();

            match pending_info {
                Some((pending_id, delivered_at, old_count)) => {
                    // Check if idle enough
                    if delivered_at > idle_cutoff && !force {
                        continue; // Not idle enough
                    }

                    // Update pending entry
                    let new_count = retry_count.unwrap_or(old_count + 1);
                    conn.execute(
                        "UPDATE stream_pending SET consumer = ?1, delivered_at = ?2, delivery_count = ?3 WHERE id = ?4",
                        params![consumer, new_idle, new_count, pending_id],
                    )?;
                }
                None => {
                    // Entry not in pending list
                    if force {
                        // Add to pending list
                        let new_count = retry_count.unwrap_or(1);
                        conn.execute(
                            "INSERT INTO stream_pending (key_id, group_id, entry_id, consumer, delivered_at, delivery_count)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                            params![key_id, group_id, entry_id, consumer, new_idle, new_count],
                        )?;
                    } else {
                        continue;
                    }
                }
            }

            if !justid {
                claimed.push(StreamEntry::new(*id, Self::decode_stream_fields(&data)));
            } else {
                claimed.push(StreamEntry::new(*id, vec![]));
            }
        }

        Ok(claimed)
    }

    /// XAUTOCLAIM key group consumer min-idle-time start [COUNT count] [JUSTID]
    /// Automatically claims pending entries that have been idle for at least min-idle-time
    /// Returns (entries, next_cursor) where next_cursor is the ID to use for the next XAUTOCLAIM call
    pub fn xautoclaim(
        &self,
        key: &str,
        group: &str,
        consumer: &str,
        min_idle_time: i64,
        start: StreamId,
        count: Option<i64>,
        justid: bool,
    ) -> Result<(Vec<StreamEntry>, StreamId)> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok((vec![], StreamId::new(0, 0))),
        };

        let group_id: i64 = match conn.query_row(
            "SELECT id FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
            |row| row.get(0),
        ) {
            Ok(id) => id,
            Err(_) => return Err(KvError::NoGroup),
        };

        // Ensure consumer exists
        self.get_or_create_consumer(&conn, group_id, consumer)?;

        let limit = count.unwrap_or(100); // Default to 100 like Redis
        let idle_cutoff = now - min_idle_time;

        // Find pending entries that meet the idle time requirement
        let sql = "SELECT s.entry_ms, s.entry_seq, s.data, sp.id, sp.delivered_at, sp.delivery_count
                   FROM stream_pending sp
                   JOIN streams s ON s.id = sp.entry_id
                   WHERE sp.group_id = ?1 AND sp.delivered_at <= ?2
                   AND (s.entry_ms > ?3 OR (s.entry_ms = ?3 AND s.entry_seq >= ?4))
                   ORDER BY s.entry_ms ASC, s.entry_seq ASC
                   LIMIT ?5";

        let mut stmt = conn.prepare(sql)?;
        let rows = stmt.query_map(
            params![group_id, idle_cutoff, start.ms, start.seq, limit],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,     // entry_ms
                    row.get::<_, i64>(1)?,     // entry_seq
                    row.get::<_, Vec<u8>>(2)?, // data
                    row.get::<_, i64>(3)?,     // pending_id
                    row.get::<_, i64>(4)?,     // delivered_at
                    row.get::<_, i64>(5)?,     // delivery_count
                ))
            },
        )?;

        let mut claimed = Vec::new();
        let mut next_cursor = StreamId::new(0, 0);

        for row_result in rows {
            let (entry_ms, entry_seq, data, pending_id, _delivered_at, old_count) = row_result?;

            let entry_id = StreamId::new(entry_ms, entry_seq);

            // Update pending entry to transfer to new consumer
            conn.execute(
                "UPDATE stream_pending SET consumer = ?1, delivered_at = ?2, delivery_count = ?3 WHERE id = ?4",
                params![consumer, now, old_count + 1, pending_id],
            )?;

            // Add to claimed results
            if !justid {
                claimed.push(StreamEntry::new(entry_id, Self::decode_stream_fields(&data)));
            } else {
                claimed.push(StreamEntry::new(entry_id, vec![]));
            }

            // Track the last entry ID for the cursor
            next_cursor = entry_id;
        }

        // If we got fewer results than requested, return 0-0 to indicate no more entries
        if claimed.len() < limit as usize {
            next_cursor = StreamId::new(0, 0);
        }

        Ok((claimed, next_cursor))
    }

    /// XINFO GROUPS key - get consumer groups for a stream
    pub fn xinfo_groups(&self, key: &str) -> Result<Vec<ConsumerGroupInfo>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let mut stmt = conn.prepare(
            "SELECT sg.id, sg.name, sg.last_ms, sg.last_seq FROM stream_groups sg WHERE sg.key_id = ?1",
        )?;

        let groups: Vec<(i64, String, i64, i64)> = stmt
            .query_map(params![key_id], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })?
            .filter_map(|r| r.ok())
            .collect();

        let mut result = Vec::new();
        for (group_id, name, last_ms, last_seq) in groups {
            // Count consumers
            let consumers: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM stream_consumers WHERE group_id = ?1",
                    params![group_id],
                    |row| row.get(0),
                )
                .unwrap_or(0);

            // Count pending
            let pending: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM stream_pending WHERE group_id = ?1",
                    params![group_id],
                    |row| row.get(0),
                )
                .unwrap_or(0);

            result.push(ConsumerGroupInfo {
                name,
                consumers,
                pending,
                last_delivered_id: StreamId::new(last_ms, last_seq),
            });
        }

        Ok(result)
    }

    /// XINFO CONSUMERS key groupname - get consumers in a group
    pub fn xinfo_consumers(&self, key: &str, group: &str) -> Result<Vec<ConsumerInfo>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_stream_key_id(&conn, key)? {
            Some(id) => id,
            None => return Err(KvError::NoSuchKey),
        };

        let group_id: i64 = match conn.query_row(
            "SELECT id FROM stream_groups WHERE key_id = ?1 AND name = ?2",
            params![key_id, group],
            |row| row.get(0),
        ) {
            Ok(id) => id,
            Err(_) => return Err(KvError::NoGroup),
        };

        let mut stmt = conn.prepare(
            "SELECT sc.name, sc.seen_time FROM stream_consumers sc WHERE sc.group_id = ?1",
        )?;

        let consumers: Vec<(String, i64)> = stmt
            .query_map(params![group_id], |row| Ok((row.get(0)?, row.get(1)?)))?
            .filter_map(|r| r.ok())
            .collect();

        let mut result = Vec::new();
        for (name, seen_time) in consumers {
            // Count pending for this consumer
            let pending: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM stream_pending WHERE group_id = ?1 AND consumer = ?2",
                    params![group_id, name],
                    |row| row.get(0),
                )
                .unwrap_or(0);

            result.push(ConsumerInfo {
                name: name.clone(),
                pending,
                idle: now - seen_time,
            });
        }

        Ok(result)
    }
}
