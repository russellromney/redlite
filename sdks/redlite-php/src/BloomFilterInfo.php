<?php

declare(strict_types=1);

namespace Redlite;

/**
 * Bloom Filter metadata.
 */
class BloomFilterInfo
{
    public int $capacity;
    public int $size;
    public int $numHashes;
    public float $errorRate;

    public function __construct(int $capacity, int $size, int $numHashes, float $errorRate)
    {
        $this->capacity = $capacity;
        $this->size = $size;
        $this->numHashes = $numHashes;
        $this->errorRate = $errorRate;
    }

    /**
     * @return array{capacity: int, size: int, numHashes: int, errorRate: float}
     */
    public function toArray(): array
    {
        return [
            'capacity' => $this->capacity,
            'size' => $this->size,
            'numHashes' => $this->numHashes,
            'errorRate' => $this->errorRate,
        ];
    }
}
