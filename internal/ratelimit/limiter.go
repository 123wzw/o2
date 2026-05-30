package ratelimit

import (
	"sync"
	"time"
)

type TokenBucket struct {
	mu         sync.Mutex
	capacity   int64
	tokens     int64
	rate       int64
	lastUpdate time.Time
}

func NewTokenBucket(ratePerSecond int64, capacity int64) *TokenBucket {
	if capacity <= 0 {
		capacity = ratePerSecond
	}
	return &TokenBucket{
		capacity:   capacity,
		tokens:     capacity,
		rate:       ratePerSecond,
		lastUpdate: time.Now(),
	}
}

func (tb *TokenBucket) refill() {
	now := time.Now()
	elapsed := now.Sub(tb.lastUpdate)
	tb.lastUpdate = now

	if elapsed <= 0 {
		return
	}

	newTokens := int64(elapsed.Seconds() * float64(tb.rate))
	if newTokens > 0 {
		tb.tokens += newTokens
		if tb.tokens > tb.capacity {
			tb.tokens = tb.capacity
		}
	}
}

func (tb *TokenBucket) Allow() bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	tb.refill()

	if tb.tokens > 0 {
		tb.tokens--
		return true
	}
	return false
}

func (tb *TokenBucket) AllowN(n int64) bool {
	if n <= 0 {
		return true
	}

	tb.mu.Lock()
	defer tb.mu.Unlock()

	tb.refill()

	if tb.tokens >= n {
		tb.tokens -= n
		return true
	}
	return false
}

func (tb *TokenBucket) Wait() {
	for !tb.Allow() {
		time.Sleep(time.Millisecond)
	}
}

func (tb *TokenBucket) WaitN(n int64) {
	for !tb.AllowN(n) {
		time.Sleep(time.Millisecond)
	}
}

func (tb *TokenBucket) Tokens() int64 {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	tb.refill()
	return tb.tokens
}

func (tb *TokenBucket) SetRate(ratePerSecond int64) {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	tb.rate = ratePerSecond
}

type MultiLimiter struct {
	limiters map[string]*TokenBucket
	mu       sync.RWMutex
	defaultRate int64
	defaultCap int64
}

func NewMultiLimiter(defaultRate int64, defaultCap int64) *MultiLimiter {
	return &MultiLimiter{
		limiters:    make(map[string]*TokenBucket),
		defaultRate: defaultRate,
		defaultCap:  defaultCap,
	}
}

func (ml *MultiLimiter) getLimiter(key string) *TokenBucket {
	ml.mu.RLock()
	l, ok := ml.limiters[key]
	ml.mu.RUnlock()

	if ok {
		return l
	}

	ml.mu.Lock()
	defer ml.mu.Unlock()

	l, ok = ml.limiters[key]
	if ok {
		return l
	}

	l = NewTokenBucket(ml.defaultRate, ml.defaultCap)
	ml.limiters[key] = l
	return l
}

func (ml *MultiLimiter) Allow(key string) bool {
	return ml.getLimiter(key).Allow()
}

func (ml *MultiLimiter) SetRate(key string, rate int64) {
	ml.getLimiter(key).SetRate(rate)
}

func (ml *MultiLimiter) Cleanup(olderThan time.Duration) {
	ml.mu.Lock()
	defer ml.mu.Unlock()

	for k, v := range ml.limiters {
		v.mu.Lock()
		idle := time.Since(v.lastUpdate)
		v.mu.Unlock()

		if idle > olderThan {
			delete(ml.limiters, k)
		}
	}
}

type AdaptiveLimiter struct {
	baseRate   int64
	currentRate int64
	tb         *TokenBucket
	loadFactor float64
	mu         sync.RWMutex
}

func NewAdaptiveLimiter(baseRate int64) *AdaptiveLimiter {
	return &AdaptiveLimiter{
		baseRate:    baseRate,
		currentRate: baseRate,
		tb:          NewTokenBucket(baseRate, baseRate*2),
	}
}

func (al *AdaptiveLimiter) Allow() bool {
	return al.tb.Allow()
}

func (al *AdaptiveLimiter) UpdateLoad(loadFactor float64) {
	al.mu.Lock()
	defer al.mu.Unlock()

	al.loadFactor = loadFactor

	var newRate int64
	switch {
	case loadFactor > 0.9:
		newRate = int64(float64(al.baseRate) * 0.3)
	case loadFactor > 0.8:
		newRate = int64(float64(al.baseRate) * 0.5)
	case loadFactor > 0.6:
		newRate = int64(float64(al.baseRate) * 0.8)
	case loadFactor < 0.3:
		newRate = al.baseRate
	default:
		return
	}

	if newRate != al.currentRate {
		al.currentRate = newRate
		al.tb.SetRate(newRate)
	}
}

func (al *AdaptiveLimiter) CurrentRate() int64 {
	al.mu.RLock()
	defer al.mu.RUnlock()
	return al.currentRate
}

func (al *AdaptiveLimiter) LoadFactor() float64 {
	al.mu.RLock()
	defer al.mu.RUnlock()
	return al.loadFactor
}
