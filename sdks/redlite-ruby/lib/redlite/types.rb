# frozen_string_literal: true

module Redlite
  # Time Series data point containing a timestamp and value
  class TSDataPoint
    attr_reader :timestamp, :value

    def initialize(timestamp, value)
      @timestamp = timestamp
      @value = value
    end

    def ==(other)
      other.is_a?(TSDataPoint) && timestamp == other.timestamp && value == other.value
    end

    def to_h
      { timestamp: @timestamp, value: @value }
    end

    def to_a
      [@timestamp, @value]
    end
  end

  # Time Series metadata information
  class TSInfo
    attr_reader :total_samples, :first_timestamp, :last_timestamp

    def initialize(total_samples, first_timestamp, last_timestamp)
      @total_samples = total_samples
      @first_timestamp = first_timestamp
      @last_timestamp = last_timestamp
    end

    def ==(other)
      other.is_a?(TSInfo) &&
        total_samples == other.total_samples &&
        first_timestamp == other.first_timestamp &&
        last_timestamp == other.last_timestamp
    end

    def to_h
      {
        total_samples: @total_samples,
        first_timestamp: @first_timestamp,
        last_timestamp: @last_timestamp
      }
    end
  end

  # Bloom Filter metadata information
  class BloomFilterInfo
    attr_reader :capacity, :size, :num_hashes, :error_rate

    def initialize(capacity, size, num_hashes, error_rate)
      @capacity = capacity
      @size = size
      @num_hashes = num_hashes
      @error_rate = error_rate
    end

    def ==(other)
      other.is_a?(BloomFilterInfo) &&
        capacity == other.capacity &&
        size == other.size &&
        num_hashes == other.num_hashes &&
        (error_rate - other.error_rate).abs < 0.0001
    end

    def to_h
      {
        capacity: @capacity,
        size: @size,
        num_hashes: @num_hashes,
        error_rate: @error_rate
      }
    end
  end
end
