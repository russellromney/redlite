package com.redlite

/**
 * Metadata about a time series.
 */
data class TSInfo(
    val totalSamples: Long,
    val firstTimestamp: Long,
    val lastTimestamp: Long
)
