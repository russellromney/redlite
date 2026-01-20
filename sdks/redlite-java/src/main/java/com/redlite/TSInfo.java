package com.redlite;

/**
 * Time Series metadata information.
 */
public record TSInfo(
        long totalSamples,
        long firstTimestamp,
        long lastTimestamp
) {
}
