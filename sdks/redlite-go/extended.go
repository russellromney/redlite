package redlite

/*
#include <stdlib.h>
#include "redlite.h"
*/
import "C"
import (
	"encoding/binary"
	"math"
	"unsafe"
)

// =============================================================================
// HyperLogLog Commands
// =============================================================================

// Pfadd adds elements to a HyperLogLog.
// Returns true if the HyperLogLog was modified.
func (db *EmbeddedDb) Pfadd(key string, elements ...[]byte) (bool, error) {
	if err := db.checkOpen(); err != nil {
		return false, err
	}
	if len(elements) == 0 {
		return false, nil
	}

	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	cElements := make([]C.RedliteBytes, len(elements))
	for i, elem := range elements {
		cElements[i].data = (*C.uint8_t)(C.CBytes(elem))
		cElements[i].len = C.size_t(len(elem))
		defer C.free(unsafe.Pointer(cElements[i].data))
	}

	result := C.redlite_pfadd(db.handle, cKey, &cElements[0], C.size_t(len(elements)))
	if result < 0 {
		return false, getLastError()
	}
	return result == 1, nil
}

// Pfcount returns the approximated cardinality of the set(s) observed by the HyperLogLog at key(s).
func (db *EmbeddedDb) Pfcount(keys ...string) (int64, error) {
	if err := db.checkOpen(); err != nil {
		return 0, err
	}
	if len(keys) == 0 {
		return 0, nil
	}

	cKeys := make([]*C.char, len(keys))
	for i, k := range keys {
		cKeys[i] = C.CString(k)
		defer C.free(unsafe.Pointer(cKeys[i]))
	}

	result := C.redlite_pfcount(db.handle, &cKeys[0], C.size_t(len(keys)))
	if result < 0 {
		return 0, getLastError()
	}
	return int64(result), nil
}

// Pfmerge merges multiple HyperLogLog values into a new one.
func (db *EmbeddedDb) Pfmerge(destkey string, sourcekeys ...string) error {
	if err := db.checkOpen(); err != nil {
		return err
	}

	cDest := C.CString(destkey)
	defer C.free(unsafe.Pointer(cDest))

	if len(sourcekeys) == 0 {
		return nil
	}

	cSources := make([]*C.char, len(sourcekeys))
	for i, k := range sourcekeys {
		cSources[i] = C.CString(k)
		defer C.free(unsafe.Pointer(cSources[i]))
	}

	result := C.redlite_pfmerge(db.handle, cDest, &cSources[0], C.size_t(len(sourcekeys)))
	if result != 0 {
		return getLastError()
	}
	return nil
}

// =============================================================================
// Bloom Filter Commands
// =============================================================================

// BloomFilterInfo contains metadata about a Bloom filter.
type BloomFilterInfo struct {
	Capacity  int64
	Size      int64
	NumHashes int64
	ErrorRate float64
}

// BfReserve creates an empty Bloom filter with a single sub-filter.
func (db *EmbeddedDb) BfReserve(key string, errorRate float64, capacity int64) error {
	if err := db.checkOpen(); err != nil {
		return err
	}

	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	result := C.redlite_bf_reserve(db.handle, cKey, C.double(errorRate), C.int64_t(capacity))
	if result != 0 {
		return getLastError()
	}
	return nil
}

// BfAdd adds an item to a Bloom filter.
// Returns true if the item was newly added, false if it may have already existed.
func (db *EmbeddedDb) BfAdd(key string, item []byte) (bool, error) {
	if err := db.checkOpen(); err != nil {
		return false, err
	}

	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	cItem := C.RedliteBytes{
		data: (*C.uint8_t)(C.CBytes(item)),
		len:  C.size_t(len(item)),
	}
	defer C.free(unsafe.Pointer(cItem.data))

	result := C.redlite_bf_add(db.handle, cKey, cItem)
	if result < 0 {
		return false, getLastError()
	}
	return result == 1, nil
}

// BfExists checks if an item may exist in the Bloom filter.
func (db *EmbeddedDb) BfExists(key string, item []byte) (bool, error) {
	if err := db.checkOpen(); err != nil {
		return false, err
	}

	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	cItem := C.RedliteBytes{
		data: (*C.uint8_t)(C.CBytes(item)),
		len:  C.size_t(len(item)),
	}
	defer C.free(unsafe.Pointer(cItem.data))

	result := C.redlite_bf_exists(db.handle, cKey, cItem)
	if result < 0 {
		return false, getLastError()
	}
	return result == 1, nil
}

// BfMadd adds multiple items to a Bloom filter.
// Returns a slice of booleans indicating which items were newly added.
func (db *EmbeddedDb) BfMadd(key string, items ...[]byte) ([]bool, error) {
	if err := db.checkOpen(); err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, nil
	}

	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	cItems := make([]C.RedliteBytes, len(items))
	for i, item := range items {
		cItems[i].data = (*C.uint8_t)(C.CBytes(item))
		cItems[i].len = C.size_t(len(item))
		defer C.free(unsafe.Pointer(cItems[i].data))
	}

	result := C.redlite_bf_madd(db.handle, cKey, &cItems[0], C.size_t(len(items)))
	if result.len == 0 {
		return nil, getLastError()
	}
	defer C.redlite_free_bytes_array(result)

	results := make([]bool, result.len)
	// Each result item is 1 byte: 0 or 1
	cResults := (*[1 << 30]C.RedliteBytes)(unsafe.Pointer(result.items))[:result.len:result.len]
	for i, item := range cResults {
		if item.len > 0 && item.data != nil {
			results[i] = *item.data == 1
		}
	}
	return results, nil
}

// BfMexists checks if multiple items may exist in the Bloom filter.
func (db *EmbeddedDb) BfMexists(key string, items ...[]byte) ([]bool, error) {
	if err := db.checkOpen(); err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, nil
	}

	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	cItems := make([]C.RedliteBytes, len(items))
	for i, item := range items {
		cItems[i].data = (*C.uint8_t)(C.CBytes(item))
		cItems[i].len = C.size_t(len(item))
		defer C.free(unsafe.Pointer(cItems[i].data))
	}

	result := C.redlite_bf_mexists(db.handle, cKey, &cItems[0], C.size_t(len(items)))
	if result.len == 0 {
		return nil, getLastError()
	}
	defer C.redlite_free_bytes_array(result)

	results := make([]bool, result.len)
	// Each result item is 1 byte: 0 or 1
	cResults := (*[1 << 30]C.RedliteBytes)(unsafe.Pointer(result.items))[:result.len:result.len]
	for i, item := range cResults {
		if item.len > 0 && item.data != nil {
			results[i] = *item.data == 1
		}
	}
	return results, nil
}

// BfCard returns the cardinality of a Bloom filter.
func (db *EmbeddedDb) BfCard(key string) (int64, error) {
	if err := db.checkOpen(); err != nil {
		return 0, err
	}

	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	result := C.redlite_bf_card(db.handle, cKey)
	if result < 0 {
		return 0, getLastError()
	}
	return int64(result), nil
}

// BfInfo returns information about a Bloom filter.
func (db *EmbeddedDb) BfInfo(key string) (*BloomFilterInfo, error) {
	if err := db.checkOpen(); err != nil {
		return nil, err
	}

	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	var info C.RedliteBloomFilterInfo
	result := C.redlite_bf_info(db.handle, cKey, &info)
	if result != 0 {
		return nil, getLastError()
	}

	return &BloomFilterInfo{
		Capacity:  int64(info.capacity),
		Size:      int64(info.size),
		NumHashes: int64(info.num_hashes),
		ErrorRate: float64(info.error_rate),
	}, nil
}

// =============================================================================
// Time Series Commands
// =============================================================================

// TSDataPoint represents a time series data point.
type TSDataPoint struct {
	Timestamp int64
	Value     float64
}

// TSInfo contains metadata about a time series.
type TSInfo struct {
	TotalSamples   int64
	FirstTimestamp int64
	LastTimestamp  int64
}

// TsAdd adds a data point to a time series.
// If timestamp is 0, the current time will be used.
// Returns the timestamp that was used.
func (db *EmbeddedDb) TsAdd(key string, timestamp int64, value float64) (int64, error) {
	if err := db.checkOpen(); err != nil {
		return 0, err
	}

	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	result := C.redlite_ts_add(db.handle, cKey, C.int64_t(timestamp), C.double(value))
	if result < 0 {
		return 0, getLastError()
	}
	return int64(result), nil
}

// TsGet returns the latest data point from a time series.
func (db *EmbeddedDb) TsGet(key string) (*TSDataPoint, error) {
	if err := db.checkOpen(); err != nil {
		return nil, err
	}

	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	var point C.RedliteTSDataPoint
	result := C.redlite_ts_get(db.handle, cKey, &point)
	if result != 0 {
		// Check if it's a "not found" vs error
		// In the C API, this returns non-zero on error, but we need to check if the key doesn't exist
		return nil, nil
	}

	return &TSDataPoint{
		Timestamp: int64(point.timestamp),
		Value:     float64(point.value),
	}, nil
}

// TsRange retrieves data points in a time range.
// Use -1 for fromTimestamp or toTimestamp to get all data.
func (db *EmbeddedDb) TsRange(key string, fromTimestamp, toTimestamp int64) ([]TSDataPoint, error) {
	if err := db.checkOpen(); err != nil {
		return nil, err
	}

	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	result := C.redlite_ts_range(db.handle, cKey, C.int64_t(fromTimestamp), C.int64_t(toTimestamp))
	if result.len == 0 && result.items == nil {
		// Could be empty or error - check for error
		// For now, return empty slice
		return []TSDataPoint{}, nil
	}
	defer C.redlite_free_bytes_array(result)

	points := make([]TSDataPoint, result.len)
	cPoints := (*[1 << 30]C.RedliteBytes)(unsafe.Pointer(result.items))[:result.len:result.len]

	for i, item := range cPoints {
		if item.len == 16 && item.data != nil {
			// Each item is 16 bytes: 8 bytes timestamp (int64) + 8 bytes value (float64)
			buf := C.GoBytes(unsafe.Pointer(item.data), 16)
			timestamp := int64(binary.LittleEndian.Uint64(buf[0:8]))
			value := math.Float64frombits(binary.LittleEndian.Uint64(buf[8:16]))
			points[i] = TSDataPoint{
				Timestamp: timestamp,
				Value:     value,
			}
		}
	}
	return points, nil
}

// TsRangeAgg retrieves aggregated data points in a time range.
// aggregation can be "avg", "sum", "min", "max", or "count".
func (db *EmbeddedDb) TsRangeAgg(key string, fromTimestamp, toTimestamp int64, aggregation string, bucketDuration int64) ([]TSDataPoint, error) {
	if err := db.checkOpen(); err != nil {
		return nil, err
	}

	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	cAgg := C.CString(aggregation)
	defer C.free(unsafe.Pointer(cAgg))

	result := C.redlite_ts_range_agg(db.handle, cKey, C.int64_t(fromTimestamp), C.int64_t(toTimestamp), cAgg, C.int64_t(bucketDuration))
	if result.len == 0 && result.items == nil {
		return []TSDataPoint{}, nil
	}
	defer C.redlite_free_bytes_array(result)

	points := make([]TSDataPoint, result.len)
	cPoints := (*[1 << 30]C.RedliteBytes)(unsafe.Pointer(result.items))[:result.len:result.len]

	for i, item := range cPoints {
		if item.len == 16 && item.data != nil {
			buf := C.GoBytes(unsafe.Pointer(item.data), 16)
			timestamp := int64(binary.LittleEndian.Uint64(buf[0:8]))
			value := math.Float64frombits(binary.LittleEndian.Uint64(buf[8:16]))
			points[i] = TSDataPoint{
				Timestamp: timestamp,
				Value:     value,
			}
		}
	}
	return points, nil
}

// TsInfo returns metadata about a time series.
func (db *EmbeddedDb) TsInfo(key string) (*TSInfo, error) {
	if err := db.checkOpen(); err != nil {
		return nil, err
	}

	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	var info C.RedliteTSInfo
	result := C.redlite_ts_info(db.handle, cKey, &info)
	if result != 0 {
		return nil, getLastError()
	}

	return &TSInfo{
		TotalSamples:   int64(info.total_samples),
		FirstTimestamp: int64(info.first_timestamp),
		LastTimestamp:  int64(info.last_timestamp),
	}, nil
}
