package metrics

import (
	"encoding/json"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

type Metrics struct {
	mu          sync.RWMutex
	startTime   time.Time

	MQTTReceived    atomic.Int64
	MQTTDropped     atomic.Int64
	Aggregated      atomic.Int64
	GRPCSent        atomic.Int64
	GRPCFailed      atomic.Int64
	PoolDropped     atomic.Int64
	PoolProcessed   atomic.Int64

	WindowPeakMemory atomic.Int64
	GCCollectionCount atomic.Int64
	LastGCPause      atomic.Int64

	CurrentQueueLen atomic.Int64
	PoolUtilization atomic.Int64
	ActiveSensors   atomic.Int64

	rateData []rateSample
}

type rateSample struct {
	timestamp int64
	value     int64
}

type Snapshot struct {
	Uptime          string  `json:"uptime"`
	MQTTReceived    int64   `json:"mqtt_received"`
	MQTTDropped     int64   `json:"mqtt_dropped"`
	Aggregated      int64   `json:"aggregated"`
	GRPCSent        int64   `json:"grpc_sent"`
	GRPCFailed      int64   `json:"grpc_failed"`
	PoolDropped     int64   `json:"pool_dropped"`
	PoolProcessed   int64   `json:"pool_processed"`
	CurrentQueueLen int64   `json:"current_queue_len"`
	PoolUtilization float64 `json:"pool_utilization"`
	ActiveSensors   int64   `json:"active_sensors"`
	MQTTRate        float64 `json:"mqtt_rate_per_sec"`
	AggregateRate   float64 `json:"aggregate_rate_per_sec"`
	DropRate        float64 `json:"drop_rate_percent"`
	LoadFactor      float64 `json:"load_factor"`
	IsOverloaded    bool    `json:"is_overloaded"`
	Status          string  `json:"status"`
}

var globalMetrics = &Metrics{
	startTime: time.Now(),
	rateData:  make([]rateSample, 0, 1024),
}

func Get() *Metrics {
	return globalMetrics
}

func (m *Metrics) RecordMQTTReceived(n int64) {
	m.MQTTReceived.Add(n)
	m.recordRate(n)
}

func (m *Metrics) RecordMQTTDropped(n int64) {
	m.MQTTDropped.Add(n)
}

func (m *Metrics) RecordAggregated(n int64) {
	m.Aggregated.Add(n)
}

func (m *Metrics) RecordGRPCSent(n int64) {
	m.GRPCSent.Add(n)
}

func (m *Metrics) RecordGRPCFailed(n int64) {
	m.GRPCFailed.Add(n)
}

func (m *Metrics) RecordPoolDropped(n int64) {
	m.PoolDropped.Add(n)
}

func (m *Metrics) RecordPoolProcessed(n int64) {
	m.PoolProcessed.Add(n)
}

func (m *Metrics) SetQueueLen(n int64) {
	m.CurrentQueueLen.Store(n)
}

func (m *Metrics) SetPoolUtilization(u float64) {
	m.PoolUtilization.Store(int64(u * 1000))
}

func (m *Metrics) SetActiveSensors(n int64) {
	m.ActiveSensors.Store(n)
}

func (m *Metrics) recordRate(value int64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UnixNano()
	m.rateData = append(m.rateData, rateSample{timestamp: now, value: value})

	cutoff := now - int64(time.Minute)
	idx := 0
	for i, s := range m.rateData {
		if s.timestamp > cutoff {
			idx = i
			break
		}
	}
	if idx > 0 {
		m.rateData = m.rateData[idx:]
	}
}

func (m *Metrics) calculateRate(window time.Duration) float64 {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if len(m.rateData) == 0 {
		return 0
	}

	cutoff := time.Now().UnixNano() - int64(window)
	sum := int64(0)
	count := 0

	for i := len(m.rateData) - 1; i >= 0; i-- {
		if m.rateData[i].timestamp < cutoff {
			break
		}
		sum += m.rateData[i].value
		count++
	}

	if count == 0 {
		return 0
	}

	return float64(sum) / window.Seconds()
}

func (m *Metrics) Snapshot() Snapshot {
	received := m.MQTTReceived.Load()
	dropped := m.MQTTDropped.Load() + m.PoolDropped.Load()
	total := received + dropped

	dropRate := 0.0
	if total > 0 {
		dropRate = float64(dropped) / float64(total) * 100
	}

	loadFactor := m.LoadFactor()

	status := "HEALTHY"
	if loadFactor > 0.9 {
		status = "CRITICAL"
	} else if loadFactor > 0.7 {
		status = "WARNING"
	} else if loadFactor > 0.5 {
		status = "MODERATE"
	}

	return Snapshot{
		Uptime:          time.Since(m.startTime).Round(time.Second).String(),
		MQTTReceived:    received,
		MQTTDropped:     m.MQTTDropped.Load(),
		Aggregated:      m.Aggregated.Load(),
		GRPCSent:        m.GRPCSent.Load(),
		GRPCFailed:      m.GRPCFailed.Load(),
		PoolDropped:     m.PoolDropped.Load(),
		PoolProcessed:   m.PoolProcessed.Load(),
		CurrentQueueLen: m.CurrentQueueLen.Load(),
		PoolUtilization: float64(m.PoolUtilization.Load()) / 1000.0,
		ActiveSensors:   m.ActiveSensors.Load(),
		MQTTRate:        m.calculateRate(5 * time.Second),
		AggregateRate:   float64(m.Aggregated.Load()) / time.Since(m.startTime).Seconds(),
		DropRate:        dropRate,
		LoadFactor:      loadFactor,
		IsOverloaded:    loadFactor > 0.8,
		Status:          status,
	}
}

func (m *Metrics) LoadFactor() float64 {
	queueLen := float64(m.CurrentQueueLen.Load())
	maxQueue := 50000.0
	utilization := float64(m.PoolUtilization.Load()) / 1000.0
	dropRate := m.calculateDropRate()

	queueFactor := queueLen / maxQueue
	if queueFactor > 1 {
		queueFactor = 1
	}

	return 0.4*queueFactor + 0.4*utilization + 0.2*dropRate
}

func (m *Metrics) calculateDropRate() float64 {
	received := m.MQTTReceived.Load()
	dropped := m.MQTTDropped.Load() + m.PoolDropped.Load()
	total := received + dropped

	if total == 0 {
		return 0
	}

	rate := float64(dropped) / float64(total)
	if rate > 1 {
		rate = 1
	}
	return rate
}

func (m *Metrics) IsOverloaded() bool {
	return m.LoadFactor() > 0.8
}

func (m *Metrics) LogSnapshot(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for range ticker.C {
		s := m.Snapshot()
		data, _ := json.MarshalIndent(s, "", "  ")
		log.Printf("Metrics:\n%s", string(data))
	}
}
