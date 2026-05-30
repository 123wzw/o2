package ringbuffer

import (
	"sync"
	"time"
)

type DataPoint struct {
	Value     float64
	Timestamp int64
}

type RingBuffer struct {
	mu       sync.RWMutex
	buf      []DataPoint
	capacity int
	head     int
	tail     int
	count    int
}

func New(capacity int) *RingBuffer {
	if capacity <= 0 {
		capacity = 1024
	}
	return &RingBuffer{
		buf:      make([]DataPoint, capacity),
		capacity: capacity,
	}
}

func (rb *RingBuffer) Add(value float64, timestamp int64) {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	rb.buf[rb.head] = DataPoint{
		Value:     value,
		Timestamp: timestamp,
	}

	rb.head = (rb.head + 1) % rb.capacity

	if rb.count < rb.capacity {
		rb.count++
	} else {
		rb.tail = (rb.tail + 1) % rb.capacity
	}
}

func (rb *RingBuffer) EvictOlderThan(cutoffTime int64) int {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if rb.count == 0 {
		return 0
	}

	removed := 0
	for rb.count > 0 && rb.buf[rb.tail].Timestamp < cutoffTime {
		rb.buf[rb.tail] = DataPoint{}
		rb.tail = (rb.tail + 1) % rb.capacity
		rb.count--
		removed++
	}

	return removed
}

func (rb *RingBuffer) GetStats() (sum, max, min float64, count int) {
	rb.mu.RLock()
	defer rb.mu.RUnlock()

	if rb.count == 0 {
		return 0, 0, 0, 0
	}

	sum = 0.0
	max = -float64(1 << 62)
	min = float64(1 << 62)
	count = rb.count

	idx := rb.tail
	for i := 0; i < rb.count; i++ {
		v := rb.buf[idx].Value
		sum += v
		if v > max {
			max = v
		}
		if v < min {
			min = v
		}
		idx = (idx + 1) % rb.capacity
	}

	return sum, max, min, count
}

func (rb *RingBuffer) Count() int {
	rb.mu.RLock()
	defer rb.mu.RUnlock()
	return rb.count
}

func (rb *RingBuffer) Capacity() int {
	return rb.capacity
}

func (rb *RingBuffer) Reset() {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	for i := range rb.buf {
		rb.buf[i] = DataPoint{}
	}
	rb.head = 0
	rb.tail = 0
	rb.count = 0
}

func (rb *RingBuffer) GrowIfNeeded(expectedCount int) {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if expectedCount <= rb.capacity {
		return
	}

	newCapacity := rb.capacity * 2
	for newCapacity < expectedCount {
		newCapacity *= 2
	}

	newBuf := make([]DataPoint, newCapacity)

	idx := rb.tail
	for i := 0; i < rb.count; i++ {
		newBuf[i] = rb.buf[idx]
		idx = (idx + 1) % rb.capacity
	}

	rb.buf = newBuf
	rb.capacity = newCapacity
	rb.head = rb.count
	rb.tail = 0
}

type TimedWindow struct {
	rb       *RingBuffer
	duration int64
}

func NewTimedWindow(duration time.Duration, initialCapacity int) *TimedWindow {
	return &TimedWindow{
		rb:       New(initialCapacity),
		duration: int64(duration / time.Millisecond),
	}
}

func (tw *TimedWindow) Add(value float64, timestamp time.Time) {
	ts := timestamp.UnixNano() / int64(time.Millisecond)
	tw.rb.Add(value, ts)
}

func (tw *TimedWindow) Aggregate(now time.Time) (avg, max, min, sum float64, count int64) {
	nowMs := now.UnixNano() / int64(time.Millisecond)
	cutoff := nowMs - tw.duration

	tw.rb.EvictOlderThan(cutoff)

	s, mx, mn, cnt := tw.rb.GetStats()
	if cnt == 0 {
		return 0, 0, 0, 0, 0
	}

	return s / float64(cnt), mx, mn, s, int64(cnt)
}

func (tw *TimedWindow) Count() int {
	return tw.rb.Count()
}

func (tw *TimedWindow) Reset() {
	tw.rb.Reset()
}

func (tw *TimedWindow) GrowIfNeeded(expectedCount int) {
	tw.rb.GrowIfNeeded(expectedCount)
}
