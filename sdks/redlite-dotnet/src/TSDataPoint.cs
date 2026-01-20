namespace Redlite;

/// <summary>
/// Time series data point with timestamp and value
/// </summary>
public readonly struct TSDataPoint
{
    /// <summary>
    /// Unix timestamp in milliseconds
    /// </summary>
    public long Timestamp { get; init; }

    /// <summary>
    /// Data point value
    /// </summary>
    public double Value { get; init; }

    public TSDataPoint(long timestamp, double value)
    {
        Timestamp = timestamp;
        Value = value;
    }
}
