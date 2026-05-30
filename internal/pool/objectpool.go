package pool

import (
	"sync"

	"edge-gateway/internal/types"
)

var ReadingPool = sync.Pool{
	New: func() interface{} {
		return &types.SensorReading{}
	},
}

var ResultSlicePool = sync.Pool{
	New: func() interface{} {
		s := make([]types.AggregatedResult, 0, 32)
		return &s
	},
}

func GetReading() *types.SensorReading {
	return ReadingPool.Get().(*types.SensorReading)
}

func PutReading(r *types.SensorReading) {
	r.SensorID = ""
	r.DeviceID = ""
	r.MetricType = ""
	r.Value = 0
	ReadingPool.Put(r)
}

func GetResultSlice() *[]types.AggregatedResult {
	s := ResultSlicePool.Get().(*[]types.AggregatedResult)
	*s = (*s)[:0]
	return s
}

func PutResultSlice(s *[]types.AggregatedResult) {
	if s != nil {
		*s = (*s)[:0]
		ResultSlicePool.Put(s)
	}
}

type Batch struct {
	Items []interface{}
	Size  int
}

var BatchPool = sync.Pool{
	New: func() interface{} {
		return &Batch{
			Items: make([]interface{}, 0, 128),
		}
	},
}

func GetBatch(size int) *Batch {
	b := BatchPool.Get().(*Batch)
	if cap(b.Items) < size {
		b.Items = make([]interface{}, 0, size)
	}
	b.Items = b.Items[:0]
	b.Size = size
	return b
}

func PutBatch(b *Batch) {
	if b != nil {
		for i := range b.Items {
			b.Items[i] = nil
		}
		b.Items = b.Items[:0]
		BatchPool.Put(b)
	}
}

func (b *Batch) Add(item interface{}) bool {
	if len(b.Items) >= b.Size {
		return false
	}
	b.Items = append(b.Items, item)
	return true
}

func (b *Batch) Full() bool {
	return len(b.Items) >= b.Size
}

func (b *Batch) Count() int {
	return len(b.Items)
}

func (b *Batch) Reset() {
	for i := range b.Items {
		b.Items[i] = nil
	}
	b.Items = b.Items[:0]
}
