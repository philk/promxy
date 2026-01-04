package promhttputil

import (
	"fmt"

	"github.com/prometheus/common/model"
)

// LimitError represents an error when a query limit is exceeded
type LimitError struct {
	Type    ErrorType
	Message string
}

func (e *LimitError) Error() string {
	return e.Message
}

// NewMaxSeriesError creates an error for when max series limit is exceeded
func NewMaxSeriesError(count, limit int) error {
	return &LimitError{
		Type:    ErrorLimitHit,
		Message: fmt.Sprintf("query returned %d series, exceeding the limit of %d", count, limit),
	}
}

// NewMaxSamplesPerSeriesError creates an error for when max samples per series is exceeded
func NewMaxSamplesPerSeriesError(count, limit int) error {
	return &LimitError{
		Type:    ErrorLimitHit,
		Message: fmt.Sprintf("series has %d samples, exceeding the limit of %d samples per series", count, limit),
	}
}

// NewMaxLabelValuesError creates an error for when max label values limit is exceeded
func NewMaxLabelValuesError(count, limit int) error {
	return &LimitError{
		Type:    ErrorLimitHit,
		Message: fmt.Sprintf("label values query returned %d values, exceeding the limit of %d", count, limit),
	}
}

// NewMaxLabelNamesError creates an error for when max label names limit is exceeded
func NewMaxLabelNamesError(count, limit int) error {
	return &LimitError{
		Type:    ErrorLimitHit,
		Message: fmt.Sprintf("label names query returned %d names, exceeding the limit of %d", count, limit),
	}
}

// NewMaxResponseSizeError creates an error for when response size limit is exceeded
func NewMaxResponseSizeError(size, limit int64) error {
	return &LimitError{
		Type:    ErrorLimitHit,
		Message: fmt.Sprintf("response size of %d bytes exceeds the limit of %d bytes", size, limit),
	}
}

// EstimateValueSize estimates the memory size of a model.Value in bytes
// This is a rough estimate used for response size limiting
func EstimateValueSize(v model.Value) int64 {
	if v == nil {
		return 0
	}

	switch typed := v.(type) {
	case *model.Scalar:
		return 16 // timestamp + value
	case *model.String:
		return int64(16 + len(typed.Value))
	case model.Vector:
		return EstimateVectorSize(typed)
	case model.Matrix:
		return EstimateMatrixSize(typed)
	default:
		return 0
	}
}

// EstimateVectorSize estimates the memory size of a Vector in bytes
func EstimateVectorSize(v model.Vector) int64 {
	if v == nil {
		return 0
	}
	// Each sample: ~40 bytes for Sample struct + metric labels
	// Estimate ~200 bytes per metric for labels
	return int64(len(v)) * 240
}

// EstimateMatrixSize estimates the memory size of a Matrix in bytes
func EstimateMatrixSize(m model.Matrix) int64 {
	if m == nil {
		return 0
	}

	var size int64
	for _, stream := range m {
		// Metric labels: ~200 bytes average
		size += 200
		// Each sample pair: 16 bytes (timestamp + value)
		size += int64(len(stream.Values)) * 16
	}
	return size
}

// CountSeries returns the number of series in a model.Value
func CountSeries(v model.Value) int {
	if v == nil {
		return 0
	}

	switch typed := v.(type) {
	case *model.Scalar:
		return 1
	case *model.String:
		return 1
	case model.Vector:
		return len(typed)
	case model.Matrix:
		return len(typed)
	default:
		return 0
	}
}

// MaxSamplesInValue returns the maximum sample count for any series in the value
func MaxSamplesInValue(v model.Value) int {
	if v == nil {
		return 0
	}

	switch typed := v.(type) {
	case *model.Scalar:
		return 1
	case *model.String:
		return 1
	case model.Vector:
		return 1
	case model.Matrix:
		maxSamples := 0
		for _, stream := range typed {
			if len(stream.Values) > maxSamples {
				maxSamples = len(stream.Values)
			}
		}
		return maxSamples
	default:
		return 0
	}
}
