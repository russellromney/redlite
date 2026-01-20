<?php

declare(strict_types=1);

namespace Redlite;

/**
 * Time Series data point.
 */
class TSDataPoint
{
    public int $timestamp;
    public float $value;

    public function __construct(int $timestamp, float $value)
    {
        $this->timestamp = $timestamp;
        $this->value = $value;
    }

    /**
     * @return array{timestamp: int, value: float}
     */
    public function toArray(): array
    {
        return [
            'timestamp' => $this->timestamp,
            'value' => $this->value,
        ];
    }
}
