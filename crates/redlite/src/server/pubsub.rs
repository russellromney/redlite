use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};
use tokio::sync::broadcast;

use super::connection::ConnectionPool;
use crate::resp::RespValue;

/// Message published to a pub/sub channel
#[derive(Debug, Clone)]
pub struct PubSubMessage {
    pub channel: String,
    pub payload: Vec<u8>,
}

/// Command queued during MULTI
///
/// Stores a command for deferred execution in a transaction.
/// Commands are buffered as-is and executed atomically on EXEC.
#[derive(Debug, Clone)]
pub struct QueuedCommand {
    /// Command name (uppercase) for dispatcher routing
    pub cmd: String,
    /// Command arguments (raw bytes, no parsing overhead)
    pub args: Vec<Vec<u8>>,
}

/// Tracks the connection's subscription state
#[derive(Debug)]
pub enum ConnectionState {
    /// Normal command processing mode
    Normal {
        /// Keys being watched for WATCH/UNWATCH optimistic locking
        /// Maps key name to (version, existed_at_watch_time)
        watched_keys: HashMap<String, (u64, bool)>,
    },
    /// Subscription mode - receiving messages from channels/patterns
    Subscribed {
        /// Exact channel subscriptions
        channels: HashSet<String>,
        /// Pattern subscriptions
        patterns: HashSet<String>,
        /// Receivers for each exact channel
        channel_receivers: HashMap<String, broadcast::Receiver<PubSubMessage>>,
        /// Receivers for each pattern (pattern, receiver) tuples
        pattern_receivers: Vec<(String, broadcast::Receiver<PubSubMessage>)>,
    },
    /// Transaction mode - buffering commands for atomic execution
    Transaction {
        /// Commands queued for execution
        queue: Vec<QueuedCommand>,
        /// Keys being watched (preserved from Normal state)
        watched_keys: HashMap<String, (u64, bool)>,
        /// Set true if any command returned a queue-time error (triggers EXECABORT)
        command_errors: bool,
    },
}

impl ConnectionState {
    /// Create a new Normal state with no watched keys
    pub fn new_normal() -> Self {
        ConnectionState::Normal {
            watched_keys: HashMap::new(),
        }
    }

    /// Get total subscription count (exact channels + patterns)
    pub fn subscription_count(&self) -> usize {
        match self {
            ConnectionState::Normal { .. } => 0,
            ConnectionState::Subscribed {
                channels, patterns, ..
            } => channels.len() + patterns.len(),
            ConnectionState::Transaction { .. } => 0,
        }
    }

    /// Check if currently in subscription mode with any subscriptions
    pub fn is_subscribed(&self) -> bool {
        self.subscription_count() > 0
    }

    /// Check if currently in transaction mode
    pub fn is_transaction(&self) -> bool {
        matches!(self, ConnectionState::Transaction { .. })
    }

    /// Alias for is_transaction (for API consistency)
    pub fn in_transaction(&self) -> bool {
        self.is_transaction()
    }

    /// Get exact channel subscription count
    #[allow(dead_code)]
    pub fn channel_subscription_count(&self) -> usize {
        match self {
            ConnectionState::Subscribed { channels, .. } => channels.len(),
            _ => 0,
        }
    }

    /// Get pattern subscription count
    pub fn pattern_subscription_count(&self) -> usize {
        match self {
            ConnectionState::Subscribed { patterns, .. } => patterns.len(),
            _ => 0,
        }
    }

    /// Get watched keys (if in Normal or Transaction mode)
    #[allow(dead_code)]
    pub fn watched_keys(&self) -> Option<&HashMap<String, (u64, bool)>> {
        match self {
            ConnectionState::Normal { watched_keys } => Some(watched_keys),
            ConnectionState::Transaction { watched_keys, .. } => Some(watched_keys),
            ConnectionState::Subscribed { .. } => None,
        }
    }

    /// Get mutable watched keys (only in Normal mode)
    #[allow(dead_code)]
    pub fn watched_keys_mut(&mut self) -> Option<&mut HashMap<String, (u64, bool)>> {
        match self {
            ConnectionState::Normal { watched_keys } => Some(watched_keys),
            _ => None,
        }
    }
}

/// PUBLISH channel message
/// Publish message to a channel and all matching patterns.
/// Returns the number of subscribers that received the message.
pub fn cmd_publish(
    args: &[Vec<u8>],
    pubsub_channels: &Arc<RwLock<HashMap<String, broadcast::Sender<PubSubMessage>>>>,
) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'publish' command");
    }

    let channel = match std::str::from_utf8(&args[0]) {
        Ok(c) => c.to_string(),
        Err(_) => return RespValue::error("invalid channel name"),
    };

    let payload = args[1].clone();
    let msg = PubSubMessage {
        channel: channel.clone(),
        payload,
    };

    let channels_map = pubsub_channels.read().unwrap_or_else(|e| e.into_inner());

    // Count subscribers to exact channels
    let mut subscriber_count = 0;

    // Send to exact channel subscribers
    if let Some(sender) = channels_map.get(&channel) {
        subscriber_count += sender.send(msg.clone()).unwrap_or(0);
    }

    // Send to pattern subscribers
    for (pattern_key, sender) in channels_map.iter() {
        if pattern_key.starts_with("pattern:") {
            let pattern = &pattern_key[8..]; // Remove "pattern:" prefix
            if glob_match(&channel, pattern) {
                subscriber_count += sender.send(msg.clone()).unwrap_or(0);
            }
        }
    }

    RespValue::Integer(subscriber_count as i64)
}

/// SUBSCRIBE channel [channel ...]
/// Subscribe to one or more channels.
/// Transitions connection to subscription mode.
pub fn cmd_subscribe(
    state: &mut ConnectionState,
    args: &[Vec<u8>],
    pubsub_channels: &Arc<RwLock<HashMap<String, broadcast::Sender<PubSubMessage>>>>,
) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'subscribe' command");
    }

    // Check for transaction mode
    if let ConnectionState::Transaction { .. } = state {
        return RespValue::error("ERR pub/sub commands not allowed in transaction");
    }

    // Parse channel names
    let mut new_channels = Vec::new();
    for arg in args {
        match std::str::from_utf8(arg) {
            Ok(channel) => new_channels.push(channel.to_string()),
            Err(_) => return RespValue::error("invalid channel name"),
        }
    }

    // Initialize or access subscription state
    if matches!(state, ConnectionState::Normal { .. }) {
        // Transition to subscribed mode
        *state = ConnectionState::Subscribed {
            channels: HashSet::new(),
            patterns: HashSet::new(),
            channel_receivers: HashMap::new(),
            pattern_receivers: Vec::new(),
        };
    }

    // Extract mutable references from state
    let (channels, channel_receivers, patterns) = match state {
        ConnectionState::Subscribed {
            channels,
            channel_receivers,
            patterns,
            ..
        } => (channels, channel_receivers, patterns),
        _ => return RespValue::error("ERR internal state error"),
    };

    // Subscribe to each channel
    let mut responses = Vec::new();
    let mut pubsub_map = pubsub_channels.write().unwrap_or_else(|e| e.into_inner());

    for channel in new_channels {
        // Skip if already subscribed to this channel
        if channels.contains(&channel) {
            continue;
        }

        // Get or create broadcast channel
        let sender = pubsub_map.entry(channel.clone()).or_insert_with(|| {
            let (tx, _) = broadcast::channel(128);
            tx
        });

        // Subscribe
        let receiver = sender.subscribe();
        channel_receivers.insert(channel.clone(), receiver);
        channels.insert(channel.clone());

        // Send subscription confirmation
        let count = channels.len() + patterns.len();
        responses.push(RespValue::Array(Some(vec![
            RespValue::from_string("subscribe".to_string()),
            RespValue::from_bytes(channel.into_bytes()),
            RespValue::Integer(count as i64),
        ])));
    }

    // Return all confirmations (one per channel, as Redis does)
    if responses.is_empty() {
        RespValue::Array(Some(vec![
            RespValue::from_string("subscribe".to_string()),
            RespValue::null(),
            RespValue::Integer(state.subscription_count() as i64),
        ]))
    } else if responses.len() == 1 {
        responses.swap_remove(0)
    } else {
        RespValue::Batch(responses)
    }
}

/// UNSUBSCRIBE [channel ...]
/// Unsubscribe from channels. If no channels specified, unsubscribe from all.
/// Cleans up empty channels from the shared pubsub_channels map.
pub fn cmd_unsubscribe(
    state: &mut ConnectionState,
    args: &[Vec<u8>],
    pubsub_channels: &Arc<RwLock<HashMap<String, broadcast::Sender<PubSubMessage>>>>,
) -> RespValue {
    match state {
        ConnectionState::Normal { .. } => {
            // Not in subscription mode
            RespValue::Array(Some(vec![
                RespValue::from_string("unsubscribe".to_string()),
                RespValue::null(),
                RespValue::Integer(0),
            ]))
        }
        ConnectionState::Subscribed {
            channels,
            channel_receivers,
            patterns,
            ..
        } => {
            let mut responses = Vec::new();
            let mut removed_channels = Vec::new();

            if args.is_empty() {
                // Unsubscribe from all channels
                let all_channels: Vec<String> = channels.iter().cloned().collect();
                for channel in all_channels {
                    channels.remove(&channel);
                    channel_receivers.remove(&channel);
                    removed_channels.push(channel.clone());

                    // Calculate count from current state
                    let count = channels.len() + patterns.len();
                    responses.push(RespValue::Array(Some(vec![
                        RespValue::from_string("unsubscribe".to_string()),
                        RespValue::from_bytes(channel.into_bytes()),
                        RespValue::Integer(count as i64),
                    ])));
                }
            } else {
                // Unsubscribe from specific channels
                for arg in args {
                    let channel = match std::str::from_utf8(arg) {
                        Ok(c) => c.to_string(),
                        Err(_) => continue,
                    };

                    if channels.remove(&channel) {
                        channel_receivers.remove(&channel);
                        removed_channels.push(channel.clone());

                        // Calculate count from current state
                        let count = channels.len() + patterns.len();
                        responses.push(RespValue::Array(Some(vec![
                            RespValue::from_string("unsubscribe".to_string()),
                            RespValue::from_bytes(channel.into_bytes()),
                            RespValue::Integer(count as i64),
                        ])));
                    }
                }
            }

            // Clean up channels with no remaining subscribers from the shared map
            if !removed_channels.is_empty() {
                if let Ok(mut map) = pubsub_channels.write() {
                    for ch in &removed_channels {
                        if let Some(sender) = map.get(ch) {
                            if sender.receiver_count() == 0 {
                                map.remove(ch);
                            }
                        }
                    }
                }
            }

            // Exit subscription mode if no subscriptions remain
            if channels.is_empty() && patterns.is_empty() {
                *state = ConnectionState::new_normal();
            }

            if responses.is_empty() {
                RespValue::Array(Some(vec![
                    RespValue::from_string("unsubscribe".to_string()),
                    RespValue::null(),
                    RespValue::Integer(0),
                ]))
            } else if responses.len() == 1 {
                responses.swap_remove(0)
            } else {
                RespValue::Batch(responses)
            }
        }
        ConnectionState::Transaction { .. } => {
            RespValue::error("ERR pub/sub commands not allowed in transaction")
        }
    }
}

/// PSUBSCRIBE pattern [pattern ...]
/// Subscribe to channels matching glob patterns.
pub fn cmd_psubscribe(
    state: &mut ConnectionState,
    args: &[Vec<u8>],
    pubsub_channels: &Arc<RwLock<HashMap<String, broadcast::Sender<PubSubMessage>>>>,
) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'psubscribe' command");
    }

    // Check for transaction mode
    if let ConnectionState::Transaction { .. } = state {
        return RespValue::error("ERR pub/sub commands not allowed in transaction");
    }

    // Parse patterns
    let mut new_patterns = Vec::new();
    for arg in args {
        match std::str::from_utf8(arg) {
            Ok(pattern) => new_patterns.push(pattern.to_string()),
            Err(_) => return RespValue::error("invalid pattern"),
        }
    }

    // Initialize or access subscription state
    if matches!(state, ConnectionState::Normal { .. }) {
        // Transition to subscribed mode
        *state = ConnectionState::Subscribed {
            channels: HashSet::new(),
            patterns: HashSet::new(),
            channel_receivers: HashMap::new(),
            pattern_receivers: Vec::new(),
        };
    }

    // Extract mutable references from state
    let (patterns, pattern_receivers, channels) = match state {
        ConnectionState::Subscribed {
            patterns,
            pattern_receivers,
            channels,
            ..
        } => (patterns, pattern_receivers, channels),
        _ => return RespValue::error("ERR internal state error"),
    };

    // Subscribe to each pattern
    let mut responses = Vec::new();
    let mut pubsub_map = pubsub_channels.write().unwrap_or_else(|e| e.into_inner());

    for pattern in new_patterns {
        // Skip if already subscribed to this pattern
        if patterns.contains(&pattern) {
            continue;
        }

        // Create a special channel key for patterns
        let pattern_key = format!("pattern:{}", pattern);
        let sender = pubsub_map.entry(pattern_key).or_insert_with(|| {
            let (tx, _) = broadcast::channel(128);
            tx
        });

        // Subscribe
        let receiver = sender.subscribe();
        pattern_receivers.push((pattern.clone(), receiver));
        patterns.insert(pattern.clone());

        // Send subscription confirmation
        let count = channels.len() + patterns.len();
        responses.push(RespValue::Array(Some(vec![
            RespValue::from_string("psubscribe".to_string()),
            RespValue::from_bytes(pattern.into_bytes()),
            RespValue::Integer(count as i64),
        ])));
    }

    if responses.is_empty() {
        RespValue::Array(Some(vec![
            RespValue::from_string("psubscribe".to_string()),
            RespValue::null(),
            RespValue::Integer(state.subscription_count() as i64),
        ]))
    } else if responses.len() == 1 {
        responses.swap_remove(0)
    } else {
        RespValue::Batch(responses)
    }
}

/// PUNSUBSCRIBE [pattern ...]
/// Unsubscribe from pattern subscriptions.
/// Cleans up empty pattern channels from the shared pubsub_channels map.
pub fn cmd_punsubscribe(
    state: &mut ConnectionState,
    args: &[Vec<u8>],
    pubsub_channels: &Arc<RwLock<HashMap<String, broadcast::Sender<PubSubMessage>>>>,
) -> RespValue {
    match state {
        ConnectionState::Normal { .. } => {
            // Not in subscription mode
            RespValue::Array(Some(vec![
                RespValue::from_string("punsubscribe".to_string()),
                RespValue::null(),
                RespValue::Integer(0),
            ]))
        }
        ConnectionState::Subscribed {
            patterns,
            pattern_receivers,
            channels,
            ..
        } => {
            let mut responses = Vec::new();
            let mut removed_patterns = Vec::new();

            if args.is_empty() {
                // Unsubscribe from all patterns
                let all_patterns: Vec<String> = patterns.iter().cloned().collect();
                for pattern in all_patterns {
                    patterns.remove(&pattern);
                    pattern_receivers.retain(|(p, _)| p != &pattern);
                    removed_patterns.push(pattern.clone());

                    // Calculate count from current state
                    let count = channels.len() + patterns.len();
                    responses.push(RespValue::Array(Some(vec![
                        RespValue::from_string("punsubscribe".to_string()),
                        RespValue::from_bytes(pattern.into_bytes()),
                        RespValue::Integer(count as i64),
                    ])));
                }
            } else {
                // Unsubscribe from specific patterns
                for arg in args {
                    let pattern = match std::str::from_utf8(arg) {
                        Ok(p) => p.to_string(),
                        Err(_) => continue,
                    };

                    if patterns.remove(&pattern) {
                        pattern_receivers.retain(|(p, _)| p != &pattern);
                        removed_patterns.push(pattern.clone());

                        // Calculate count from current state
                        let count = channels.len() + patterns.len();
                        responses.push(RespValue::Array(Some(vec![
                            RespValue::from_string("punsubscribe".to_string()),
                            RespValue::from_bytes(pattern.into_bytes()),
                            RespValue::Integer(count as i64),
                        ])));
                    }
                }
            }

            // Clean up pattern channels with no remaining subscribers
            if !removed_patterns.is_empty() {
                if let Ok(mut map) = pubsub_channels.write() {
                    for pat in &removed_patterns {
                        let key = format!("pattern:{}", pat);
                        if let Some(sender) = map.get(&key) {
                            if sender.receiver_count() == 0 {
                                map.remove(&key);
                            }
                        }
                    }
                }
            }

            // Exit subscription mode if no subscriptions remain
            if channels.is_empty() && patterns.is_empty() {
                *state = ConnectionState::new_normal();
            }

            if responses.is_empty() {
                RespValue::Array(Some(vec![
                    RespValue::from_string("punsubscribe".to_string()),
                    RespValue::null(),
                    RespValue::Integer(0),
                ]))
            } else if responses.len() == 1 {
                responses.swap_remove(0)
            } else {
                RespValue::Batch(responses)
            }
        }
        ConnectionState::Transaction { .. } => {
            RespValue::error("ERR pub/sub commands not allowed in transaction")
        }
    }
}

/// Receive a message from subscribed channels or patterns.
///
/// This function awaits until a message is available on any subscribed channel
/// or pattern. It is designed to be used in a `tokio::select!` alongside
/// `reader.read_command()` so that the connection can both receive pubsub
/// messages and process client commands (SUBSCRIBE, UNSUBSCRIBE, PING, QUIT).
///
/// Returns Some(RespValue) when a message arrives, or None if all receivers
/// are closed (no active subscriptions).
pub async fn receive_pubsub_message(state: &mut ConnectionState) -> Option<RespValue> {
    match state {
        ConnectionState::Normal { .. } | ConnectionState::Transaction { .. } => {
            // Not in subscription mode; pend forever so the select! picks the
            // command-reading branch instead.
            std::future::pending::<Option<RespValue>>().await
        }
        ConnectionState::Subscribed {
            channel_receivers,
            pattern_receivers,
            ..
        } => {
            if channel_receivers.is_empty() && pattern_receivers.is_empty() {
                // No subscriptions; pend forever.
                return std::future::pending::<Option<RespValue>>().await;
            }

            loop {
                // Poll exact channel receivers
                for (channel, rx) in channel_receivers.iter_mut() {
                    match rx.try_recv() {
                        Ok(msg) => {
                            return Some(RespValue::Array(Some(vec![
                                RespValue::from_string("message".to_string()),
                                RespValue::from_bytes(channel.as_bytes().to_vec()),
                                RespValue::from_bytes(msg.payload),
                            ])));
                        }
                        Err(broadcast::error::TryRecvError::Empty) => continue,
                        Err(broadcast::error::TryRecvError::Closed) => continue,
                        Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
                    }
                }

                // Poll pattern receivers
                for (pattern, rx) in pattern_receivers.iter_mut() {
                    match rx.try_recv() {
                        Ok(msg) => {
                            return Some(RespValue::Array(Some(vec![
                                RespValue::from_string("pmessage".to_string()),
                                RespValue::from_bytes(pattern.as_bytes().to_vec()),
                                RespValue::from_bytes(msg.channel.as_bytes().to_vec()),
                                RespValue::from_bytes(msg.payload),
                            ])));
                        }
                        Err(_) => continue,
                    }
                }

                // No messages available; yield and sleep briefly before polling
                // again. This avoids busy-looping while still delivering messages
                // promptly. The sleep is short enough that message latency stays
                // under 10ms in practice.
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }
    }
}

/// WATCH key [key ...]
/// Mark keys for modification detection (optimistic locking).
/// If any watched key is modified before EXEC, the transaction aborts.
pub fn cmd_watch(
    state: &mut ConnectionState,
    args: &[Vec<u8>],
    get_version: impl Fn(&str) -> (u64, bool),
) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'watch' command");
    }

    // WATCH not allowed in subscription mode
    if matches!(state, ConnectionState::Subscribed { .. }) {
        return RespValue::error("ERR WATCH not allowed in subscription mode");
    }

    // WATCH not allowed in transaction mode (already handled in server/mod.rs)
    if matches!(state, ConnectionState::Transaction { .. }) {
        return RespValue::error("ERR WATCH not allowed in transaction");
    }

    // Get or initialize watched_keys
    let watched_keys = match state {
        ConnectionState::Normal { watched_keys } => watched_keys,
        _ => return RespValue::error("ERR unexpected state"),
    };

    // Watch each key: record (version, exists) for create+delete cycle detection
    for arg in args {
        let key = match std::str::from_utf8(arg) {
            Ok(k) => k.to_string(),
            Err(_) => return RespValue::error("invalid key name"),
        };

        let (version, exists) = get_version(&key);
        watched_keys.insert(key, (version, exists));
    }

    RespValue::ok()
}

/// UNWATCH
/// Clear all watched keys for this connection.
pub fn cmd_unwatch(state: &mut ConnectionState) -> RespValue {
    match state {
        ConnectionState::Normal { watched_keys } => {
            watched_keys.clear();
            RespValue::ok()
        }
        // UNWATCH inside MULTI is intercepted by the command router in mod.rs
        // as a silent no-op (returns OK without clearing watches). This arm is
        // unreachable in practice but kept for defensive completeness.
        ConnectionState::Transaction { .. } => RespValue::ok(),
        ConnectionState::Subscribed { .. } => {
            RespValue::error("ERR UNWATCH not allowed in subscription mode")
        }
    }
}

/// PUBSUB subcommand [argument ...]
/// Introspection into the pub/sub subsystem.
pub fn cmd_pubsub(
    args: &[Vec<u8>],
    pubsub_channels: &Arc<RwLock<HashMap<String, broadcast::Sender<PubSubMessage>>>>,
    pool: &ConnectionPool,
) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'pubsub' command");
    }

    let subcmd = String::from_utf8_lossy(&args[0]).to_uppercase();
    match subcmd.as_str() {
        "CHANNELS" => {
            // PUBSUB CHANNELS [pattern]
            let channels = pubsub_channels.read().unwrap_or_else(|e| e.into_inner());
            let pattern = args.get(1).and_then(|p| std::str::from_utf8(p).ok());

            let result: Vec<RespValue> = channels
                .keys()
                .filter(|ch| !ch.starts_with("pattern:"))
                .filter(|ch| match pattern {
                    Some(pat) => glob_match(ch, pat),
                    None => true,
                })
                .map(|ch| RespValue::BulkString(Some(ch.as_bytes().to_vec())))
                .collect();
            RespValue::Array(Some(result))
        }
        "NUMSUB" => {
            // PUBSUB NUMSUB [channel ...]
            let channels = pubsub_channels.read().unwrap_or_else(|e| e.into_inner());
            let mut result = Vec::new();
            for ch_arg in &args[1..] {
                let ch_name = String::from_utf8_lossy(ch_arg).to_string();
                let count = channels
                    .get(&ch_name)
                    .map(|sender| sender.receiver_count() as i64)
                    .unwrap_or(0);
                result.push(RespValue::BulkString(Some(ch_name.into_bytes())));
                result.push(RespValue::Integer(count));
            }
            if args.len() == 1 {
                // No channels specified, return empty array
                return RespValue::Array(Some(vec![]));
            }
            RespValue::Array(Some(result))
        }
        "NUMPAT" => {
            // PUBSUB NUMPAT - total number of pattern subscriptions across all connections
            let total = pool
                .get_all()
                .iter()
                .filter_map(|c| c.read().ok())
                .map(|info| info.psub_count as i64)
                .sum::<i64>();
            RespValue::Integer(total)
        }
        _ => RespValue::error(format!("Unknown PUBSUB subcommand '{}'", subcmd)),
    }
}

/// Simple glob pattern matching supporting Redis patterns.
/// Patterns:
/// - `*` matches any sequence of characters
/// - `?` matches a single character
/// - `[abc]` matches any character in the set (basic support)
fn glob_match(text: &str, pattern: &str) -> bool {
    let mut text_idx = 0;
    let mut pattern_idx = 0;
    let text_bytes = text.as_bytes();
    let pattern_bytes = pattern.as_bytes();

    while pattern_idx < pattern_bytes.len() {
        match pattern_bytes[pattern_idx] {
            b'*' => {
                // Skip consecutive '*'
                while pattern_idx < pattern_bytes.len() && pattern_bytes[pattern_idx] == b'*' {
                    pattern_idx += 1;
                }

                // If pattern ends with '*', it matches the rest
                if pattern_idx >= pattern_bytes.len() {
                    return true;
                }

                // Find next match position
                let remaining_pattern =
                    std::str::from_utf8(&pattern_bytes[pattern_idx..]).unwrap_or("");
                while text_idx <= text_bytes.len() {
                    if glob_match(&text[text_idx..], remaining_pattern) {
                        return true;
                    }
                    text_idx += 1;
                }
                return false;
            }
            b'?' => {
                // Match single character
                if text_idx >= text_bytes.len() {
                    return false;
                }
                text_idx += 1;
                pattern_idx += 1;
            }
            b'[' => {
                // Character set matching - basic implementation
                pattern_idx += 1;
                let mut found = false;
                let mut negate = false;

                if pattern_idx < pattern_bytes.len() && pattern_bytes[pattern_idx] == b'^' {
                    negate = true;
                    pattern_idx += 1;
                }

                while pattern_idx < pattern_bytes.len() && pattern_bytes[pattern_idx] != b']' {
                    let ch = pattern_bytes[pattern_idx];
                    // Check for range pattern: a-z
                    if pattern_idx + 2 < pattern_bytes.len()
                        && pattern_bytes[pattern_idx + 1] == b'-'
                        && pattern_bytes[pattern_idx + 2] != b']'
                    {
                        let range_end = pattern_bytes[pattern_idx + 2];
                        let (lo, hi) = if ch <= range_end {
                            (ch, range_end)
                        } else {
                            (range_end, ch)
                        };
                        if text_idx < text_bytes.len()
                            && text_bytes[text_idx] >= lo
                            && text_bytes[text_idx] <= hi
                        {
                            found = true;
                        }
                        pattern_idx += 3;
                    } else {
                        if text_idx < text_bytes.len() && text_bytes[text_idx] == ch {
                            found = true;
                        }
                        pattern_idx += 1;
                    }
                }

                if found == negate {
                    return false;
                }

                if pattern_idx < pattern_bytes.len() && pattern_bytes[pattern_idx] == b']' {
                    pattern_idx += 1;
                }

                text_idx += 1;
            }
            _ => {
                // Literal character
                if text_idx >= text_bytes.len()
                    || text_bytes[text_idx] != pattern_bytes[pattern_idx]
                {
                    return false;
                }
                text_idx += 1;
                pattern_idx += 1;
            }
        }
    }

    text_idx == text_bytes.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_glob_match_exact() {
        assert!(glob_match("events", "events"));
        assert!(!glob_match("events", "other"));
    }

    #[test]
    fn test_glob_match_wildcard() {
        assert!(glob_match("events.login", "events.*"));
        assert!(glob_match("events.logout", "events.*"));
        assert!(!glob_match("other.login", "events.*"));
        assert!(glob_match("hello", "*"));
        assert!(glob_match("", "*"));
    }

    #[test]
    fn test_glob_match_question() {
        assert!(glob_match("events1", "events?"));
        assert!(glob_match("events2", "events?"));
        assert!(!glob_match("events12", "events?"));
        assert!(!glob_match("events", "events?"));
    }

    #[test]
    fn test_glob_match_multiple_wildcards() {
        assert!(glob_match("a.b.c", "*.*.*"));
        assert!(glob_match("events.user.login", "events.*.*"));
        assert!(!glob_match("a.b", "*.*.*"));
    }

    #[test]
    fn test_glob_match_mixed() {
        assert!(glob_match("events.login123", "events.login???"));
        assert!(!glob_match("events.login", "events.login???"));
    }

    #[test]
    fn test_connection_state_counts() {
        let state = ConnectionState::new_normal();
        assert_eq!(state.subscription_count(), 0);
        assert!(!state.is_subscribed());

        let state = ConnectionState::Subscribed {
            channels: {
                let mut set = HashSet::new();
                set.insert("ch1".to_string());
                set.insert("ch2".to_string());
                set
            },
            patterns: {
                let mut set = HashSet::new();
                set.insert("pattern1".to_string());
                set
            },
            channel_receivers: HashMap::new(),
            pattern_receivers: Vec::new(),
        };

        assert_eq!(state.subscription_count(), 3);
        assert!(state.is_subscribed());
    }

    #[test]
    fn test_transaction_state_creation() {
        let state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: HashMap::new(),
            command_errors: false,
        };
        assert!(state.is_transaction());
        assert!(!state.is_subscribed());
        assert_eq!(state.subscription_count(), 0);
    }

    #[test]
    fn test_normal_state_not_transaction() {
        let state = ConnectionState::new_normal();
        assert!(!state.is_transaction());
        assert!(!state.is_subscribed());
    }

    #[test]
    fn test_subscribed_state_not_transaction() {
        let state = ConnectionState::Subscribed {
            channels: HashSet::new(),
            patterns: HashSet::new(),
            channel_receivers: HashMap::new(),
            pattern_receivers: Vec::new(),
        };
        assert!(!state.is_transaction());
        assert!(!state.is_subscribed());
    }

    #[test]
    fn test_queued_command_creation() {
        let cmd = QueuedCommand {
            cmd: "SET".to_string(),
            args: vec![b"key".to_vec(), b"value".to_vec()],
        };
        assert_eq!(cmd.cmd, "SET");
        assert_eq!(cmd.args.len(), 2);
        assert_eq!(cmd.args[0], b"key");
        assert_eq!(cmd.args[1], b"value");
    }

    #[test]
    fn test_transaction_queue_operations() {
        let mut state = ConnectionState::Transaction {
            queue: Vec::new(),
            watched_keys: HashMap::new(),
            command_errors: false,
        };

        if let ConnectionState::Transaction { queue, .. } = &mut state {
            queue.push(QueuedCommand {
                cmd: "SET".to_string(),
                args: vec![b"k1".to_vec(), b"v1".to_vec()],
            });
            queue.push(QueuedCommand {
                cmd: "INCR".to_string(),
                args: vec![b"counter".to_vec()],
            });
            assert_eq!(queue.len(), 2);
        } else {
            panic!("Expected Transaction state");
        }
    }

    #[test]
    fn test_glob_match_empty_pattern() {
        assert!(glob_match("", ""));
        assert!(!glob_match("a", ""));
        assert!(glob_match("a", "*"));
    }

    #[test]
    fn test_glob_match_bracket_set() {
        assert!(glob_match("a", "[abc]"));
        assert!(glob_match("b", "[abc]"));
        assert!(!glob_match("d", "[abc]"));
    }
}
