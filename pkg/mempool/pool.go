package mempool

import (
	"sync"

	"github.com/prometheus/common/model"
)

// Pool provides memory pooling for common data structures used in query processing
// to reduce garbage collection pressure and memory allocations
var Pool = &MemPool{}

// MemPool contains sync.Pool instances for various data structures
type MemPool struct {
	// Pool for fingerprint maps used in merge operations
	fingerprintMapPool sync.Pool
	// Pool for sample pair slices
	samplePairSlicePool sync.Pool
	// Pool for vector slices
	vectorSlicePool sync.Pool
	// Pool for matrix slices
	matrixSlicePool sync.Pool
}

// GetFingerprintMap retrieves a fingerprint map from the pool
func (p *MemPool) GetFingerprintMap() map[model.Fingerprint]int {
	if v := p.fingerprintMapPool.Get(); v != nil {
		m := v.(map[model.Fingerprint]int)
		// Clear the map before returning
		for k := range m {
			delete(m, k)
		}
		return m
	}
	return make(map[model.Fingerprint]int)
}

// PutFingerprintMap returns a fingerprint map to the pool
func (p *MemPool) PutFingerprintMap(m map[model.Fingerprint]int) {
	if m == nil {
		return
	}
	// Only pool maps that aren't too large to avoid holding too much memory
	if len(m) <= 100000 {
		p.fingerprintMapPool.Put(m)
	}
}

// GetSamplePairSlice retrieves a sample pair slice from the pool with the given capacity
func (p *MemPool) GetSamplePairSlice(capacity int) []model.SamplePair {
	if v := p.samplePairSlicePool.Get(); v != nil {
		s := v.([]model.SamplePair)
		if cap(s) >= capacity {
			return s[:0]
		}
		// If the pooled slice is too small, let it be garbage collected
	}
	return make([]model.SamplePair, 0, capacity)
}

// PutSamplePairSlice returns a sample pair slice to the pool
func (p *MemPool) PutSamplePairSlice(s []model.SamplePair) {
	if s == nil {
		return
	}
	// Only pool slices that aren't too large
	if cap(s) <= 100000 {
		p.samplePairSlicePool.Put(s[:0])
	}
}

// GetVector retrieves a vector slice from the pool with the given capacity
func (p *MemPool) GetVector(capacity int) model.Vector {
	if v := p.vectorSlicePool.Get(); v != nil {
		vec := v.(model.Vector)
		if cap(vec) >= capacity {
			return vec[:0]
		}
	}
	return make(model.Vector, 0, capacity)
}

// PutVector returns a vector to the pool
func (p *MemPool) PutVector(v model.Vector) {
	if v == nil {
		return
	}
	if cap(v) <= 100000 {
		p.vectorSlicePool.Put(v[:0])
	}
}

// GetMatrix retrieves a matrix slice from the pool with the given capacity
func (p *MemPool) GetMatrix(capacity int) model.Matrix {
	if v := p.matrixSlicePool.Get(); v != nil {
		m := v.(model.Matrix)
		if cap(m) >= capacity {
			return m[:0]
		}
	}
	return make(model.Matrix, 0, capacity)
}

// PutMatrix returns a matrix to the pool
func (p *MemPool) PutMatrix(m model.Matrix) {
	if m == nil {
		return
	}
	if cap(m) <= 100000 {
		p.matrixSlicePool.Put(m[:0])
	}
}
