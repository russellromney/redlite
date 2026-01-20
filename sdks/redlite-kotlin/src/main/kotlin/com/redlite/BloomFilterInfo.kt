package com.redlite

/**
 * Information about a Bloom filter.
 */
data class BloomFilterInfo(
    val capacity: Long,
    val size: Long,
    val numHashes: Long,
    val numBits: Long,
    val errorRate: Double,
    val cardinality: Long
)
