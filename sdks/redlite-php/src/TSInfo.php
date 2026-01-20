<?php

declare(strict_types=1);

namespace Redlite;

/**
 * Time Series metadata.
 */
class TSInfo
{
    public int $totalSamples;
    public int $firstTimestamp;
    public int $lastTimestamp;

    public function __construct(int $totalSamples, int $firstTimestamp, int $lastTimestamp)
    {
        $this->totalSamples = $totalSamples;
        $this->firstTimestamp = $firstTimestamp;
        $this->lastTimestamp = $lastTimestamp;
    }

    /**
     * @return array{totalSamples: int, firstTimestamp: int, lastTimestamp: int}
     */
    public function toArray(): array
    {
        return [
            'totalSamples' => $this->totalSamples,
            'firstTimestamp' => $this->firstTimestamp,
            'lastTimestamp' => $this->lastTimestamp,
        ];
    }
}
