package aggregator

import (
	"log"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"edge-gateway/internal/metrics"
	"edge-gateway/internal/pool"
	"edge-gateway/internal/ringbuffer"
	"edge-gateway/internal/types"
)

const initialBufferCapacity = 512

type windowEntry struct {
	tw       *ringbuffer.TimedWindow
	deviceID string
}

type Aggregator struct {
	mu             sync.RWMutex
	windows        map[string]windowEntry
	windowDuration time.Duration
	slideInterval  time.Duration
	onAggregate    func([]types.AggregatedResult)
	stopCh         chan struct{}
	activeSensors  atomic.Int64
	batchSize      int
}

func New(cfg types.WindowConfig, onAggregate func([]types.AggregatedResult)) *Aggregator {
	batchSize := runtime.NumCPU() * 4
	if batchSize < 8 {
		batchSize = 8
	}

	return &Aggregator{
		windows:        make(map[string]windowEntry, 1024),
		windowDuration: cfg.Duration,
		slideInterval:  cfg.SlideInterval,
		onAggregate:    onAggregate,
		stopCh:         make(chan struct{}),
		batchSize:      batchSize,
	}
}

func (a *Aggregator) Add(reading types.SensorReading) {
	key := a.getKey(reading.SensorID, reading.MetricType)

	a.mu.RLock()
	entry, exists := a.windows[key]
	a.mu.RUnlock()

	if !exists {
		a.mu.Lock()
		entry, exists = a.windows[key]
		if !exists {
			entry = windowEntry{
				tw:       ringbuffer.NewTimedWindow(a.windowDuration, initialBufferCapacity),
				deviceID: a.getDeviceID(reading.SensorID),
			}
			a.windows[key] = entry
			a.activeSensors.Add(1)
			metrics.Get().SetActiveSensors(a.activeSensors.Load())
		}
		a.mu.Unlock()
	}

	entry.tw.Add(reading.Value, reading.Timestamp)
}

func (a *Aggregator) AddBatch(readings []types.SensorReading) {
	if len(readings) == 0 {
		return
	}

	for i := range readings {
		a.Add(readings[i])
	}
}

func (a *Aggregator) Start() {
	ticker := time.NewTicker(a.slideInterval)
	go func() {
		for {
			select {
			case <-ticker.C:
				a.aggregate()
			case <-a.stopCh:
				ticker.Stop()
				return
			}
		}
	}()

	log.Printf("Optimized Aggregator started: window=%s, slide=%s, batch=%d",
		a.windowDuration, a.slideInterval, a.batchSize)
}

func (a *Aggregator) Stop() {
	close(a.stopCh)

	a.mu.Lock()
	defer a.mu.Unlock()
	for _, entry := range a.windows {
		entry.tw.Reset()
	}
}

func (a *Aggregator) aggregate() {
	now := time.Now()
	results := pool.GetResultSlice()

	a.mu.RLock()
	keys := make([]string, 0, len(a.windows))
	for k := range a.windows {
		keys = append(keys, k)
	}
	entries := make(map[string]windowEntry, len(a.windows))
	for k, v := range a.windows {
		entries[k] = v
	}
	a.mu.RUnlock()

	for _, key := range keys {
		entry, ok := entries[key]
		if !ok {
			continue
		}

		avg, max, min, sum, count := entry.tw.Aggregate(now)
		if count == 0 {
			continue
		}

		sensorID, metricType := a.parseKey(key)

		*results = append(*results, types.AggregatedResult{
			SensorID:    sensorID,
			DeviceID:    entry.deviceID,
			MetricType:  metricType,
			Average:     avg,
			Max:         max,
			Min:         min,
			Sum:         sum,
			Count:       count,
			WindowStart: now.Add(-a.windowDuration),
			WindowEnd:   now,
		})
	}

	if len(*results) > 0 {
		metrics.Get().RecordAggregated(int64(len(*results)))

		if a.onAggregate != nil {
			a.onAggregate(*results)
		}
	}

	pool.PutResultSlice(results)
}

func (a *Aggregator) UpdateConfig(cfg types.WindowConfig) {
	a.mu.Lock()
	defer a.mu.Unlock()

	oldDuration := a.windowDuration
	a.windowDuration = cfg.Duration
	a.slideInterval = cfg.SlideInterval

	if oldDuration != cfg.Duration {
		for _, entry := range a.windows {
			entry.tw.GrowIfNeeded(int(float64(cfg.Duration) / float64(oldDuration) * float64(initialBufferCapacity)))
		}
	}

	log.Printf("Aggregator config updated: window=%s, slide=%s", cfg.Duration, cfg.SlideInterval)
}

func (a *Aggregator) getKey(sensorID, metricType string) string {
	buf := make([]byte, 0, len(sensorID)+1+len(metricType))
	buf = append(buf, sensorID...)
	buf = append(buf, ':')
	buf = append(buf, metricType...)
	return string(buf)
}

func (a *Aggregator) parseKey(key string) (string, string) {
	for i := len(key) - 1; i >= 0; i-- {
		if key[i] == ':' {
			return key[:i], key[i+1:]
		}
	}
	return key, ""
}

func (a *Aggregator) getDeviceID(sensorID string) string {
	buf := make([]byte, 0, 7+len(sensorID))
	buf = append(buf, "device-"...)
	buf = append(buf, sensorID...)
	return string(buf)
}

func (a *Aggregator) GetWindowStats() map[string]int {
	a.mu.RLock()
	defer a.mu.RUnlock()

	stats := make(map[string]int, len(a.windows))
	for k, entry := range a.windows {
		stats[k] = entry.tw.Count()
	}
	return stats
}

func (a *Aggregator) GetTotalPoints() int64 {
	a.mu.RLock()
	defer a.mu.RUnlock()

	var total int64
	for _, entry := range a.windows {
		total += int64(entry.tw.Count())
	}
	return total
}

func (a *Aggregator) ActiveWindows() int {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return len(a.windows)
}

func (a *Aggregator) EstimateMemory() int64 {
	a.mu.RLock()
	defer a.mu.RUnlock()

	var total int64
	for _, entry := range a.windows {
		total += int64(entry.tw.Count()) * 16
	}
	return total
}
