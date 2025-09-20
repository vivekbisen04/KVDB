package storage

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type Metrics struct {
	operations map[string]*OperationMetrics
	mu         sync.RWMutex
	startTime  time.Time
}

type OperationMetrics struct {
	Count       uint64
	TotalTime   time.Duration
	MinLatency  time.Duration
	MaxLatency  time.Duration
	latencies   []time.Duration
	mu          sync.Mutex
}

func NewMetrics() *Metrics {
	return &Metrics{
		operations: make(map[string]*OperationMetrics),
		startTime:  time.Now(),
	}
}

func (m *Metrics) RecordOperation(opType string, duration time.Duration) {
	m.mu.RLock()
	opMetrics, exists := m.operations[opType]
	m.mu.RUnlock()

	if !exists {
		m.mu.Lock()
		opMetrics, exists = m.operations[opType]
		if !exists {
			opMetrics = &OperationMetrics{
				MinLatency: duration,
				MaxLatency: duration,
			}
			m.operations[opType] = opMetrics
		}
		m.mu.Unlock()
	}

	opMetrics.mu.Lock()
	defer opMetrics.mu.Unlock()

	atomic.AddUint64(&opMetrics.Count, 1)
	opMetrics.TotalTime += duration

	if duration < opMetrics.MinLatency || opMetrics.MinLatency == 0 {
		opMetrics.MinLatency = duration
	}
	if duration > opMetrics.MaxLatency {
		opMetrics.MaxLatency = duration
	}

	opMetrics.latencies = append(opMetrics.latencies, duration)
	if len(opMetrics.latencies) > 10000 {
		opMetrics.latencies = opMetrics.latencies[5000:]
	}
}

func (m *Metrics) GetStats() map[string]interface{} {
	m.mu.RLock()
	defer m.mu.RUnlock()

	stats := make(map[string]interface{})
	uptime := time.Since(m.startTime)
	stats["uptime_seconds"] = uptime.Seconds()

	opsStats := make(map[string]interface{})
	for opType, metrics := range m.operations {
		metrics.mu.Lock()

		count := atomic.LoadUint64(&metrics.Count)
		avgLatency := time.Duration(0)
		if count > 0 {
			avgLatency = metrics.TotalTime / time.Duration(count)
		}

		p50, p95, p99 := calculatePercentiles(metrics.latencies)

		opsStats[opType] = map[string]interface{}{
			"count":       count,
			"ops_per_sec": float64(count) / uptime.Seconds(),
			"avg_latency": avgLatency.Microseconds(),
			"min_latency": metrics.MinLatency.Microseconds(),
			"max_latency": metrics.MaxLatency.Microseconds(),
			"p50_latency": p50.Microseconds(),
			"p95_latency": p95.Microseconds(),
			"p99_latency": p99.Microseconds(),
		}

		metrics.mu.Unlock()
	}

	stats["operations"] = opsStats
	return stats
}

func calculatePercentiles(latencies []time.Duration) (p50, p95, p99 time.Duration) {
	if len(latencies) == 0 {
		return 0, 0, 0
	}

	sorted := make([]time.Duration, len(latencies))
	copy(sorted, latencies)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i] < sorted[j]
	})

	p50Index := len(sorted) * 50 / 100
	p95Index := len(sorted) * 95 / 100
	p99Index := len(sorted) * 99 / 100

	if p50Index < len(sorted) {
		p50 = sorted[p50Index]
	}
	if p95Index < len(sorted) {
		p95 = sorted[p95Index]
	}
	if p99Index < len(sorted) {
		p99 = sorted[p99Index]
	}

	return p50, p95, p99
}

func (m *Metrics) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.operations = make(map[string]*OperationMetrics)
	m.startTime = time.Now()
}