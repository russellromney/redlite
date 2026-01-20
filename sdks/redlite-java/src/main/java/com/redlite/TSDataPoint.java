package com.redlite;

/**
 * Time Series data point containing a timestamp and value.
 */
public record TSDataPoint(long timestamp, double value) {
}
