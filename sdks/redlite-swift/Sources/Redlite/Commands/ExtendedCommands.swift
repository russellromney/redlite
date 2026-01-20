import CRedlite
import Foundation

// MARK: - JSON Commands (ReJSON-compatible)
extension Database {

    /// JSON.SET key path value [NX|XX]
    ///
    /// - Parameters:
    ///   - key: The key to set
    ///   - path: JSON path (use "$" for root)
    ///   - value: JSON-encoded value
    ///   - options: NX/XX options
    /// - Returns: true if set, false if NX/XX condition not met
    public func jsonSet(_ key: String, path: String, value: String, options: JsonSetOptions = JsonSetOptions()) throws -> Bool {
        try withHandle { db in
            let result = key.withCString { keyPtr in
                path.withCString { pathPtr in
                    value.withCString { valuePtr in
                        redlite_json_set(db, keyPtr, pathPtr, valuePtr, options.nx ? 1 : 0, options.xx ? 1 : 0)
                    }
                }
            }
            if result < 0 {
                throw getLastError()
            }
            return result == 1
        }
    }

    /// JSON.GET key [path ...]
    ///
    /// - Parameters:
    ///   - key: The key to get
    ///   - paths: JSON paths to get (defaults to ["$"])
    /// - Returns: JSON-encoded result or nil if not found
    public func jsonGet(_ key: String, paths: [String] = ["$"]) throws -> String? {
        try withHandle { db in
            let pathPtrs = paths.map { UnsafeMutablePointer(mutating: ($0 as NSString).utf8String) }
            defer {
                // No need to free - these are autoreleased
            }
            return pathPtrs.withUnsafeBufferPointer { buffer in
                let result = key.withCString { keyPtr in
                    redlite_json_get(db, keyPtr, buffer.baseAddress, paths.count)
                }
                guard let ptr = result else { return nil }
                let str = String(cString: ptr)
                redlite_free_string(ptr)
                return str
            }
        }
    }

    /// JSON.DEL key [path]
    ///
    /// - Parameters:
    ///   - key: The key
    ///   - path: JSON path (defaults to "$")
    /// - Returns: Number of paths deleted
    public func jsonDel(_ key: String, path: String = "$") throws -> Int64 {
        try withHandle { db in
            key.withCString { keyPtr in
                path.withCString { pathPtr in
                    redlite_json_del(db, keyPtr, pathPtr)
                }
            }
        }
    }

    /// JSON.TYPE key [path]
    ///
    /// - Parameters:
    ///   - key: The key
    ///   - path: JSON path (defaults to "$")
    /// - Returns: Type name or nil if not found
    public func jsonType(_ key: String, path: String = "$") throws -> String? {
        try withHandle { db in
            let result = key.withCString { keyPtr in
                path.withCString { pathPtr in
                    redlite_json_type(db, keyPtr, pathPtr)
                }
            }
            guard let ptr = result else { return nil }
            let str = String(cString: ptr)
            redlite_free_string(ptr)
            return str
        }
    }

    /// JSON.NUMINCRBY key path increment
    ///
    /// - Parameters:
    ///   - key: The key
    ///   - path: JSON path
    ///   - increment: Amount to increment
    /// - Returns: New value as JSON string
    public func jsonNumIncrBy(_ key: String, path: String, increment: Double) throws -> String? {
        try withHandle { db in
            let result = key.withCString { keyPtr in
                path.withCString { pathPtr in
                    redlite_json_numincrby(db, keyPtr, pathPtr, increment)
                }
            }
            guard let ptr = result else { return nil }
            let str = String(cString: ptr)
            redlite_free_string(ptr)
            return str
        }
    }

    /// JSON.STRAPPEND key path value
    ///
    /// - Parameters:
    ///   - key: The key
    ///   - path: JSON path
    ///   - value: String to append (JSON-encoded)
    /// - Returns: New length of string
    public func jsonStrAppend(_ key: String, path: String, value: String) throws -> Int64 {
        try withHandle { db in
            let result = key.withCString { keyPtr in
                path.withCString { pathPtr in
                    value.withCString { valuePtr in
                        redlite_json_strappend(db, keyPtr, pathPtr, valuePtr)
                    }
                }
            }
            if result < 0 {
                throw getLastError()
            }
            return result
        }
    }

    /// JSON.STRLEN key [path]
    ///
    /// - Parameters:
    ///   - key: The key
    ///   - path: JSON path (defaults to "$")
    /// - Returns: Length of string
    public func jsonStrLen(_ key: String, path: String = "$") throws -> Int64 {
        try withHandle { db in
            key.withCString { keyPtr in
                path.withCString { pathPtr in
                    redlite_json_strlen(db, keyPtr, pathPtr)
                }
            }
        }
    }

    /// JSON.ARRAPPEND key path value [value ...]
    ///
    /// - Parameters:
    ///   - key: The key
    ///   - path: JSON path
    ///   - values: JSON-encoded values to append
    /// - Returns: New length of array
    public func jsonArrAppend(_ key: String, path: String, values: [String]) throws -> Int64 {
        try withHandle { db in
            let valuePtrs = values.map { UnsafeMutablePointer(mutating: ($0 as NSString).utf8String) }
            return valuePtrs.withUnsafeBufferPointer { buffer in
                let result = key.withCString { keyPtr in
                    path.withCString { pathPtr in
                        redlite_json_arrappend(db, keyPtr, pathPtr, buffer.baseAddress, values.count)
                    }
                }
                if result < 0 {
                    // Error - would need to throw but we're in a closure
                    return result
                }
                return result
            }
        }
    }

    /// JSON.ARRLEN key [path]
    ///
    /// - Parameters:
    ///   - key: The key
    ///   - path: JSON path (defaults to "$")
    /// - Returns: Length of array
    public func jsonArrLen(_ key: String, path: String = "$") throws -> Int64 {
        try withHandle { db in
            key.withCString { keyPtr in
                path.withCString { pathPtr in
                    redlite_json_arrlen(db, keyPtr, pathPtr)
                }
            }
        }
    }

    /// JSON.ARRPOP key [path [index]]
    ///
    /// - Parameters:
    ///   - key: The key
    ///   - path: JSON path (defaults to "$")
    ///   - index: Index to pop from (defaults to -1, last element)
    /// - Returns: Popped value as JSON string
    public func jsonArrPop(_ key: String, path: String = "$", index: Int64 = -1) throws -> String? {
        try withHandle { db in
            let result = key.withCString { keyPtr in
                path.withCString { pathPtr in
                    redlite_json_arrpop(db, keyPtr, pathPtr, index)
                }
            }
            guard let ptr = result else { return nil }
            let str = String(cString: ptr)
            redlite_free_string(ptr)
            return str
        }
    }

    /// JSON.CLEAR key [path]
    ///
    /// - Parameters:
    ///   - key: The key
    ///   - path: JSON path (defaults to "$")
    /// - Returns: Number of values cleared
    public func jsonClear(_ key: String, path: String = "$") throws -> Int64 {
        try withHandle { db in
            key.withCString { keyPtr in
                path.withCString { pathPtr in
                    redlite_json_clear(db, keyPtr, pathPtr)
                }
            }
        }
    }
}

// MARK: - History Commands
extension Database {

    /// Enable history tracking globally
    ///
    /// - Parameters:
    ///   - retentionType: "unlimited", "time", or "count"
    ///   - retentionValue: Value for time (ms) or count retention
    public func historyEnableGlobal(retentionType: String = "unlimited", retentionValue: Int64 = 0) throws {
        try withHandle { db in
            let result = retentionType.withCString { typePtr in
                redlite_history_enable_global(db, typePtr, retentionValue)
            }
            if result < 0 {
                throw getLastError()
            }
        }
    }

    /// Enable history tracking for a specific database
    ///
    /// - Parameters:
    ///   - dbNum: Database number
    ///   - retentionType: "unlimited", "time", or "count"
    ///   - retentionValue: Value for time (ms) or count retention
    public func historyEnableDatabase(_ dbNum: Int32, retentionType: String = "unlimited", retentionValue: Int64 = 0) throws {
        try withHandle { db in
            let result = retentionType.withCString { typePtr in
                redlite_history_enable_database(db, dbNum, typePtr, retentionValue)
            }
            if result < 0 {
                throw getLastError()
            }
        }
    }

    /// Enable history tracking for a specific key
    ///
    /// - Parameters:
    ///   - key: Key to enable history for
    ///   - retentionType: "unlimited", "time", or "count"
    ///   - retentionValue: Value for time (ms) or count retention
    public func historyEnableKey(_ key: String, retentionType: String = "unlimited", retentionValue: Int64 = 0) throws {
        try withHandle { db in
            let result = key.withCString { keyPtr in
                retentionType.withCString { typePtr in
                    redlite_history_enable_key(db, keyPtr, typePtr, retentionValue)
                }
            }
            if result < 0 {
                throw getLastError()
            }
        }
    }

    /// Disable history tracking globally
    public func historyDisableGlobal() throws {
        try withHandle { db in
            let result = redlite_history_disable_global(db)
            if result < 0 {
                throw getLastError()
            }
        }
    }

    /// Disable history tracking for a specific database
    ///
    /// - Parameter dbNum: Database number
    public func historyDisableDatabase(_ dbNum: Int32) throws {
        try withHandle { db in
            let result = redlite_history_disable_database(db, dbNum)
            if result < 0 {
                throw getLastError()
            }
        }
    }

    /// Disable history tracking for a specific key
    ///
    /// - Parameter key: Key to disable history for
    public func historyDisableKey(_ key: String) throws {
        try withHandle { db in
            let result = key.withCString { keyPtr in
                redlite_history_disable_key(db, keyPtr)
            }
            if result < 0 {
                throw getLastError()
            }
        }
    }

    /// Check if history tracking is enabled for a key
    ///
    /// - Parameter key: Key to check
    /// - Returns: true if history is enabled
    public func isHistoryEnabled(_ key: String) throws -> Bool {
        try withHandle { db in
            key.withCString { keyPtr in
                redlite_is_history_enabled(db, keyPtr) == 1
            }
        }
    }
}

// MARK: - FTS (Full-Text Search) Commands
extension Database {

    /// Enable FTS indexing globally
    public func ftsEnableGlobal() throws {
        try withHandle { db in
            let result = redlite_fts_enable_global(db)
            if result < 0 {
                throw getLastError()
            }
        }
    }

    /// Enable FTS indexing for a specific database
    ///
    /// - Parameter dbNum: Database number
    public func ftsEnableDatabase(_ dbNum: Int32) throws {
        try withHandle { db in
            let result = redlite_fts_enable_database(db, dbNum)
            if result < 0 {
                throw getLastError()
            }
        }
    }

    /// Enable FTS indexing for keys matching a pattern
    ///
    /// - Parameter pattern: Glob pattern
    public func ftsEnablePattern(_ pattern: String) throws {
        try withHandle { db in
            let result = pattern.withCString { patternPtr in
                redlite_fts_enable_pattern(db, patternPtr)
            }
            if result < 0 {
                throw getLastError()
            }
        }
    }

    /// Enable FTS indexing for a specific key
    ///
    /// - Parameter key: Key to enable FTS for
    public func ftsEnableKey(_ key: String) throws {
        try withHandle { db in
            let result = key.withCString { keyPtr in
                redlite_fts_enable_key(db, keyPtr)
            }
            if result < 0 {
                throw getLastError()
            }
        }
    }

    /// Disable FTS indexing globally
    public func ftsDisableGlobal() throws {
        try withHandle { db in
            let result = redlite_fts_disable_global(db)
            if result < 0 {
                throw getLastError()
            }
        }
    }

    /// Disable FTS indexing for a specific database
    ///
    /// - Parameter dbNum: Database number
    public func ftsDisableDatabase(_ dbNum: Int32) throws {
        try withHandle { db in
            let result = redlite_fts_disable_database(db, dbNum)
            if result < 0 {
                throw getLastError()
            }
        }
    }

    /// Disable FTS indexing for keys matching a pattern
    ///
    /// - Parameter pattern: Glob pattern
    public func ftsDisablePattern(_ pattern: String) throws {
        try withHandle { db in
            let result = pattern.withCString { patternPtr in
                redlite_fts_disable_pattern(db, patternPtr)
            }
            if result < 0 {
                throw getLastError()
            }
        }
    }

    /// Disable FTS indexing for a specific key
    ///
    /// - Parameter key: Key to disable FTS for
    public func ftsDisableKey(_ key: String) throws {
        try withHandle { db in
            let result = key.withCString { keyPtr in
                redlite_fts_disable_key(db, keyPtr)
            }
            if result < 0 {
                throw getLastError()
            }
        }
    }

    /// Check if FTS indexing is enabled for a key
    ///
    /// - Parameter key: Key to check
    /// - Returns: true if FTS is enabled
    public func isFtsEnabled(_ key: String) throws -> Bool {
        try withHandle { db in
            key.withCString { keyPtr in
                redlite_is_fts_enabled(db, keyPtr) == 1
            }
        }
    }
}

// MARK: - KeyInfo Command
extension Database {

    /// KEYINFO - Get detailed information about a key
    ///
    /// - Parameter key: Key to get info for
    /// - Returns: KeyInfo or nil if key doesn't exist
    public func keyinfo(_ key: String) throws -> KeyInfo? {
        try withHandle { db in
            let info = key.withCString { keyPtr in
                redlite_keyinfo(db, keyPtr)
            }

            guard info.valid != 0 else {
                var mutableInfo = info
                redlite_free_keyinfo(mutableInfo)
                return nil
            }

            let keyType = info.key_type != nil ? String(cString: info.key_type) : "none"
            let result = KeyInfo(
                keyType: keyType,
                ttl: info.ttl,
                createdAt: info.created_at,
                updatedAt: info.updated_at
            )

            var mutableInfo = info
            redlite_free_keyinfo(mutableInfo)
            return result
        }
    }
}

// MARK: - HyperLogLog Commands
extension Database {

    /// PFADD - Add elements to HyperLogLog
    ///
    /// - Parameters:
    ///   - key: Key for the HyperLogLog
    ///   - elements: Elements to add
    /// - Returns: true if HyperLogLog was modified
    public func pfadd(_ key: String, elements: [Data]) throws -> Bool {
        try withHandle { db in
            var redliteBytes = elements.map { data in
                data.withUnsafeBytes { ptr in
                    RedliteBytes(data: ptr.baseAddress?.assumingMemoryBound(to: UInt8.self), len: data.count)
                }
            }

            return redliteBytes.withUnsafeMutableBufferPointer { buffer in
                key.withCString { keyPtr in
                    let result = redlite_pfadd(db, keyPtr, buffer.baseAddress, elements.count)
                    return result == 1
                }
            }
        }
    }

    /// PFCOUNT - Get approximated cardinality of HyperLogLog(s)
    ///
    /// - Parameter keys: Keys to count
    /// - Returns: Approximated cardinality
    public func pfcount(_ keys: String...) throws -> Int64 {
        try withHandle { db in
            let cKeys = keys.map { UnsafeMutablePointer(mutating: ($0 as NSString).utf8String) }
            return cKeys.withUnsafeBufferPointer { buffer in
                redlite_pfcount(db, buffer.baseAddress, keys.count)
            }
        }
    }

    /// PFMERGE - Merge multiple HyperLogLogs
    ///
    /// - Parameters:
    ///   - destkey: Destination key
    ///   - sourcekeys: Source keys to merge
    public func pfmerge(_ destkey: String, sourcekeys: String...) throws {
        try withHandle { db in
            let cKeys = sourcekeys.map { UnsafeMutablePointer(mutating: ($0 as NSString).utf8String) }
            let result = destkey.withCString { destPtr in
                cKeys.withUnsafeBufferPointer { buffer in
                    redlite_pfmerge(db, destPtr, buffer.baseAddress, sourcekeys.count)
                }
            }
            if result != 0 {
                throw getLastError()
            }
        }
    }
}

// MARK: - Bloom Filter Commands
extension Database {

    /// BF.RESERVE - Create empty Bloom filter
    ///
    /// - Parameters:
    ///   - key: Key for the filter
    ///   - errorRate: Error rate (e.g., 0.01 for 1%)
    ///   - capacity: Expected capacity
    public func bfReserve(_ key: String, errorRate: Double, capacity: Int64) throws {
        try withHandle { db in
            let result = key.withCString { keyPtr in
                redlite_bf_reserve(db, keyPtr, errorRate, capacity)
            }
            if result != 0 {
                throw getLastError()
            }
        }
    }

    /// BF.ADD - Add item to Bloom filter
    ///
    /// - Parameters:
    ///   - key: Key for the filter
    ///   - item: Item to add
    /// - Returns: true if item was newly added
    public func bfAdd(_ key: String, item: Data) throws -> Bool {
        try withHandle { db in
            item.withUnsafeBytes { ptr in
                key.withCString { keyPtr in
                    let redliteBytes = RedliteBytes(data: ptr.baseAddress?.assumingMemoryBound(to: UInt8.self), len: item.count)
                    return redlite_bf_add(db, keyPtr, redliteBytes) == 1
                }
            }
        }
    }

    /// BF.EXISTS - Check if item exists in Bloom filter
    ///
    /// - Parameters:
    ///   - key: Key for the filter
    ///   - item: Item to check
    /// - Returns: true if item may exist
    public func bfExists(_ key: String, item: Data) throws -> Bool {
        try withHandle { db in
            item.withUnsafeBytes { ptr in
                key.withCString { keyPtr in
                    let redliteBytes = RedliteBytes(data: ptr.baseAddress?.assumingMemoryBound(to: UInt8.self), len: item.count)
                    return redlite_bf_exists(db, keyPtr, redliteBytes) == 1
                }
            }
        }
    }

    /// BF.MADD - Add multiple items to Bloom filter
    ///
    /// - Parameters:
    ///   - key: Key for the filter
    ///   - items: Items to add
    /// - Returns: Array of booleans indicating which items were newly added
    public func bfMadd(_ key: String, items: [Data]) throws -> [Bool] {
        try withHandle { db in
            var redliteBytes = items.map { data in
                data.withUnsafeBytes { ptr in
                    RedliteBytes(data: ptr.baseAddress?.assumingMemoryBound(to: UInt8.self), len: data.count)
                }
            }

            return redliteBytes.withUnsafeMutableBufferPointer { buffer in
                key.withCString { keyPtr in
                    var arr = redlite_bf_madd(db, keyPtr, buffer.baseAddress, items.count)
                    defer { redlite_free_bytes_array(arr) }

                    var results: [Bool] = []
                    guard let items = arr.items, arr.len > 0 else { return results }

                    for i in 0..<Int(arr.len) {
                        let item = items[i]
                        if let ptr = item.data, item.len > 0 {
                            results.append(ptr.pointee == 1)
                        } else {
                            results.append(false)
                        }
                    }
                    return results
                }
            }
        }
    }

    /// BF.MEXISTS - Check if multiple items exist in Bloom filter
    ///
    /// - Parameters:
    ///   - key: Key for the filter
    ///   - items: Items to check
    /// - Returns: Array of booleans indicating which items may exist
    public func bfMexists(_ key: String, items: [Data]) throws -> [Bool] {
        try withHandle { db in
            var redliteBytes = items.map { data in
                data.withUnsafeBytes { ptr in
                    RedliteBytes(data: ptr.baseAddress?.assumingMemoryBound(to: UInt8.self), len: data.count)
                }
            }

            return redliteBytes.withUnsafeMutableBufferPointer { buffer in
                key.withCString { keyPtr in
                    var arr = redlite_bf_mexists(db, keyPtr, buffer.baseAddress, items.count)
                    defer { redlite_free_bytes_array(arr) }

                    var results: [Bool] = []
                    guard let items = arr.items, arr.len > 0 else { return results }

                    for i in 0..<Int(arr.len) {
                        let item = items[i]
                        if let ptr = item.data, item.len > 0 {
                            results.append(ptr.pointee == 1)
                        } else {
                            results.append(false)
                        }
                    }
                    return results
                }
            }
        }
    }

    /// BF.CARD - Get Bloom filter cardinality
    ///
    /// - Parameter key: Key for the filter
    /// - Returns: Cardinality
    public func bfCard(_ key: String) throws -> Int64 {
        try withHandle { db in
            key.withCString { keyPtr in
                redlite_bf_card(db, keyPtr)
            }
        }
    }

    /// BF.INFO - Get Bloom filter metadata
    ///
    /// - Parameter key: Key for the filter
    /// - Returns: Bloom filter info
    public func bfInfo(_ key: String) throws -> BloomFilterInfo {
        try withHandle { db in
            var info = RedliteBloomFilterInfo()
            let result = key.withCString { keyPtr in
                redlite_bf_info(db, keyPtr, &info)
            }
            if result != 0 {
                throw getLastError()
            }
            return BloomFilterInfo(
                capacity: info.capacity,
                size: info.size,
                numHashes: info.num_hashes,
                errorRate: info.error_rate
            )
        }
    }
}

// MARK: - Time Series Commands
extension Database {

    /// TS.ADD - Add data point to time series
    ///
    /// - Parameters:
    ///   - key: Key for the time series
    ///   - timestamp: Unix timestamp in milliseconds (0 for auto)
    ///   - value: Data point value
    /// - Returns: Timestamp that was used
    public func tsAdd(_ key: String, timestamp: Int64, value: Double) throws -> Int64 {
        try withHandle { db in
            key.withCString { keyPtr in
                redlite_ts_add(db, keyPtr, timestamp, value)
            }
        }
    }

    /// TS.GET - Get latest data point from time series
    ///
    /// - Parameter key: Key for the time series
    /// - Returns: Latest data point or nil if not found
    public func tsGet(_ key: String) throws -> TSDataPoint? {
        try withHandle { db in
            var point = RedliteTSDataPoint()
            let result = key.withCString { keyPtr in
                redlite_ts_get(db, keyPtr, &point)
            }
            if result != 0 {
                return nil
            }
            return TSDataPoint(timestamp: point.timestamp, value: point.value)
        }
    }

    /// TS.RANGE - Get time series data points in range
    ///
    /// - Parameters:
    ///   - key: Key for the time series
    ///   - fromTimestamp: Start timestamp (-1 for all)
    ///   - toTimestamp: End timestamp (-1 for all)
    /// - Returns: Array of data points
    public func tsRange(_ key: String, fromTimestamp: Int64, toTimestamp: Int64) throws -> [TSDataPoint] {
        try withHandle { db in
            var arr = key.withCString { keyPtr in
                redlite_ts_range(db, keyPtr, fromTimestamp, toTimestamp)
            }
            defer { redlite_free_bytes_array(arr) }

            var results: [TSDataPoint] = []
            guard let items = arr.items, arr.len > 0 else { return results }

            for i in 0..<Int(arr.len) {
                let item = items[i]
                if let ptr = item.data, item.len == 16 {
                    let timestamp = ptr.withMemoryRebound(to: Int64.self, capacity: 1) { $0.pointee }
                    let value = ptr.advanced(by: 8).withMemoryRebound(to: Double.self, capacity: 1) { $0.pointee }
                    results.append(TSDataPoint(timestamp: timestamp, value: value))
                }
            }
            return results
        }
    }

    /// TS.RANGE.AGG - Get aggregated time series data points
    ///
    /// - Parameters:
    ///   - key: Key for the time series
    ///   - fromTimestamp: Start timestamp
    ///   - toTimestamp: End timestamp
    ///   - aggregation: Aggregation type ("avg", "sum", "min", "max", "count")
    ///   - bucketDuration: Bucket duration in milliseconds
    /// - Returns: Array of aggregated data points
    public func tsRangeAgg(_ key: String, fromTimestamp: Int64, toTimestamp: Int64, aggregation: String, bucketDuration: Int64) throws -> [TSDataPoint] {
        try withHandle { db in
            var arr = key.withCString { keyPtr in
                aggregation.withCString { aggPtr in
                    redlite_ts_range_agg(db, keyPtr, fromTimestamp, toTimestamp, aggPtr, bucketDuration)
                }
            }
            defer { redlite_free_bytes_array(arr) }

            var results: [TSDataPoint] = []
            guard let items = arr.items, arr.len > 0 else { return results }

            for i in 0..<Int(arr.len) {
                let item = items[i]
                if let ptr = item.data, item.len == 16 {
                    let timestamp = ptr.withMemoryRebound(to: Int64.self, capacity: 1) { $0.pointee }
                    let value = ptr.advanced(by: 8).withMemoryRebound(to: Double.self, capacity: 1) { $0.pointee }
                    results.append(TSDataPoint(timestamp: timestamp, value: value))
                }
            }
            return results
        }
    }

    /// TS.INFO - Get time series metadata
    ///
    /// - Parameter key: Key for the time series
    /// - Returns: Time series info
    public func tsInfo(_ key: String) throws -> TSInfo {
        try withHandle { db in
            var info = RedliteTSInfo()
            let result = key.withCString { keyPtr in
                redlite_ts_info(db, keyPtr, &info)
            }
            if result != 0 {
                throw getLastError()
            }
            return TSInfo(
                totalSamples: info.total_samples,
                firstTimestamp: info.first_timestamp,
                lastTimestamp: info.last_timestamp
            )
        }
    }
}
