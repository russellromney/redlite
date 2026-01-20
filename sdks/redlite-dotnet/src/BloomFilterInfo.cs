namespace Redlite;

/// <summary>
/// Bloom filter metadata
/// </summary>
public readonly struct BloomFilterInfo
{
    /// <summary>
    /// Capacity of the Bloom filter
    /// </summary>
    public long Capacity { get; init; }

    /// <summary>
    /// Current size of the Bloom filter
    /// </summary>
    public long Size { get; init; }

    /// <summary>
    /// Number of hash functions used
    /// </summary>
    public long NumHashes { get; init; }

    /// <summary>
    /// Error rate of the Bloom filter
    /// </summary>
    public double ErrorRate { get; init; }

    public BloomFilterInfo(long capacity, long size, long numHashes, double errorRate)
    {
        Capacity = capacity;
        Size = size;
        NumHashes = numHashes;
        ErrorRate = errorRate;
    }
}
