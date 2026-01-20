namespace Redlite;

/// <summary>
/// Time series metadata
/// </summary>
public readonly struct TSInfo
{
    /// <summary>
    /// Total number of samples in the time series
    /// </summary>
    public long TotalSamples { get; init; }

    /// <summary>
    /// Timestamp of the first sample
    /// </summary>
    public long FirstTimestamp { get; init; }

    /// <summary>
    /// Timestamp of the last sample
    /// </summary>
    public long LastTimestamp { get; init; }

    public TSInfo(long totalSamples, long firstTimestamp, long lastTimestamp)
    {
        TotalSamples = totalSamples;
        FirstTimestamp = firstTimestamp;
        LastTimestamp = lastTimestamp;
    }
}
