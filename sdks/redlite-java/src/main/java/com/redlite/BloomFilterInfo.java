package com.redlite;

/**
 * Bloom Filter metadata information.
 */
public record BloomFilterInfo(
        long capacity,
        long size,
        long numHashes,
        double errorRate
) {
}
