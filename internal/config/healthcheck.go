package config

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"edge-gateway/internal/types"
)

type HealthChecker struct {
	mu              sync.RWMutex
	status          types.HealthStatus
	errorThreshold  int
	checkInterval   time.Duration
	verifyTimeout   time.Duration
	handlers        []HealthCheckHandler
	onRecover       func()
	onFailure       func(error)
}

type HealthCheckHandler func(context.Context) error

func NewHealthChecker(errorThreshold int, checkInterval time.Duration) *HealthChecker {
	if errorThreshold <= 0 {
		errorThreshold = 3
	}
	if checkInterval <= 0 {
		checkInterval = 5 * time.Second
	}
	return &HealthChecker{
		status: types.HealthStatus{
			Healthy: true,
		},
		errorThreshold: errorThreshold,
		checkInterval:  checkInterval,
		verifyTimeout:  30 * time.Second,
	}
}

func (hc *HealthChecker) AddCheckHandler(handler HealthCheckHandler) {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	hc.handlers = append(hc.handlers, handler)
}

func (hc *HealthChecker) SetOnRecover(fn func()) {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	hc.onRecover = fn
}

func (hc *HealthChecker) SetOnFailure(fn func(error)) {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	hc.onFailure = fn
}

func (hc *HealthChecker) Start(ctx context.Context) {
	ticker := time.NewTicker(hc.checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			hc.checkOnce(ctx)
		}
	}
}

func (hc *HealthChecker) checkOnce(ctx context.Context) {
	hc.mu.Lock()
	handlers := make([]HealthCheckHandler, len(hc.handlers))
	copy(handlers, hc.handlers)
	hc.mu.Unlock()

	var firstErr error
	for _, handler := range handlers {
		if err := handler(ctx); err != nil {
			firstErr = err
			break
		}
	}

	hc.mu.Lock()
	defer hc.mu.Unlock()

	hc.status.LastCheck = time.Now().Unix()

	if firstErr != nil {
		hc.status.ErrorCount++
		hc.status.LastError = firstErr.Error()
		log.Printf("Health check failed (%d/%d): %v", hc.status.ErrorCount, hc.errorThreshold, firstErr)

		if hc.status.ErrorCount >= hc.errorThreshold && hc.status.Healthy {
			hc.status.Healthy = false
			log.Printf("Health check threshold exceeded, marking unhealthy")
			if hc.onFailure != nil {
				go hc.onFailure(firstErr)
			}
		}
	} else {
		if hc.status.ErrorCount > 0 {
			hc.status.ErrorCount = max(0, hc.status.ErrorCount-1)
		}
		hc.status.LastError = ""

		if !hc.status.Healthy && hc.status.ErrorCount == 0 {
			hc.status.Healthy = true
			hc.status.RecoveryMode = false
			log.Printf("Health check passed, marking healthy")
			if hc.onRecover != nil {
				go hc.onRecover()
			}
		}
	}
}

func (hc *HealthChecker) ReportError(err error) {
	hc.mu.Lock()
	defer hc.mu.Unlock()

	hc.status.ErrorCount++
	hc.status.LastError = err.Error()
	hc.status.LastCheck = time.Now().Unix()
	log.Printf("Error reported (%d/%d): %v", hc.status.ErrorCount, hc.errorThreshold, err)

	if hc.status.ErrorCount >= hc.errorThreshold && hc.status.Healthy {
		hc.status.Healthy = false
		log.Printf("Error threshold exceeded, marking unhealthy")
		if hc.onFailure != nil {
			go hc.onFailure(err)
		}
	}
}

func (hc *HealthChecker) ReportSuccess() {
	hc.mu.Lock()
	defer hc.mu.Unlock()

	if hc.status.ErrorCount > 0 {
		hc.status.ErrorCount = max(0, hc.status.ErrorCount-1)
	}
}

func (hc *HealthChecker) GetStatus() types.HealthStatus {
	hc.mu.RLock()
	defer hc.mu.RUnlock()
	return hc.status
}

func (hc *HealthChecker) IsHealthy() bool {
	hc.mu.RLock()
	defer hc.mu.RUnlock()
	return hc.status.Healthy
}

func (hc *HealthChecker) EnterRecoveryMode() {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	hc.status.RecoveryMode = true
	hc.status.ErrorCount = 0
	log.Printf("Entering recovery mode")
}

func (hc *HealthChecker) VerifyConfig(ctx context.Context, config *types.GatewayConfig) error {
	verifyCtx, cancel := context.WithTimeout(ctx, hc.verifyTimeout)
	defer cancel()

	if config.MQTT.Broker == "" {
		return fmt.Errorf("mqtt broker address is required")
	}

	if config.GRPC.ServerAddress == "" {
		return fmt.Errorf("grpc server address is required")
	}

	if config.Window.Duration <= 0 {
		return fmt.Errorf("window duration must be positive")
	}

	if config.Window.SlideInterval <= 0 {
		return fmt.Errorf("window slide interval must be positive")
	}

	if config.Window.SlideInterval > config.Window.Duration {
		return fmt.Errorf("window slide interval cannot exceed window duration")
	}

	hc.mu.RLock()
	handlers := make([]HealthCheckHandler, len(hc.handlers))
	copy(handlers, hc.handlers)
	hc.mu.RUnlock()

	for _, handler := range handlers {
		if err := handler(verifyCtx); err != nil {
			return fmt.Errorf("health check failed: %w", err)
		}
	}

	return nil
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
