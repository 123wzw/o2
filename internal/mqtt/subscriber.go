package mqtt

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"runtime"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"

	"edge-gateway/internal/metrics"
	"edge-gateway/internal/pool"
	"edge-gateway/internal/ratelimit"
	"edge-gateway/internal/types"
)

const (
	defaultQueueSize   = 50000
	defaultBatchSize   = 256
	defaultMaxRate     = 100000
)

type Subscriber struct {
	client          mqtt.Client
	cfg             types.MQTTConfig
	onMessage       func(types.SensorReading)
	onBatch         func([]types.SensorReading)
	messageCh       chan *types.SensorReading
	workerPool      *pool.Pool
	limiter         *ratelimit.AdaptiveLimiter
	batchSize       int
	stopCh          chan struct{}
	statsTicker     *time.Ticker
	processed       atomic.Int64
	dropped         atomic.Int64
	batchDropped    atomic.Int64
}

type SubscriberOption func(*Subscriber)

func WithBatchSize(size int) SubscriberOption {
	return func(s *Subscriber) {
		if size > 0 {
			s.batchSize = size
		}
	}
}

func WithQueueSize(size int) SubscriberOption {
	return func(s *Subscriber) {
		if size > 0 {
			s.messageCh = make(chan *types.SensorReading, size)
		}
	}
}

func WithMaxRate(rate int64) SubscriberOption {
	return func(s *Subscriber) {
		if rate > 0 {
			s.limiter = ratelimit.NewAdaptiveLimiter(rate)
		}
	}
}

func NewSubscriber(cfg types.MQTTConfig, onMessage func(types.SensorReading), opts ...SubscriberOption) *Subscriber {
	s := &Subscriber{
		cfg:       cfg,
		onMessage: onMessage,
		messageCh: make(chan *types.SensorReading, defaultQueueSize),
		batchSize: defaultBatchSize,
		stopCh:    make(chan struct{}),
		limiter:   ratelimit.NewAdaptiveLimiter(defaultMaxRate),
	}

	for _, opt := range opts {
		opt(s)
	}

	s.workerPool = pool.New(pool.PoolConfig{
		WorkerCount:    runtime.NumCPU(),
		MaxQueueLength: defaultQueueSize / 2,
		TaskFunc:       s.handleTask,
		HighWaterMark:  0.8,
	})

	return s
}

func (s *Subscriber) handleTask(task interface{}) error {
	reading, ok := task.(*types.SensorReading)
	if !ok {
		return fmt.Errorf("invalid task type")
	}

	if s.onMessage != nil {
		s.onMessage(*reading)
	}

	pool.PutReading(reading)
	s.processed.Add(1)
	return nil
}

func (s *Subscriber) Connect() error {
	opts := mqtt.NewClientOptions()
	opts.AddBroker(s.cfg.Broker)
	opts.SetClientID(s.cfg.ClientID)
	opts.SetAutoReconnect(true)
	opts.SetCleanSession(false)
	opts.SetKeepAlive(30 * time.Second)
	opts.SetPingTimeout(10 * time.Second)
	opts.SetOrderMatters(false)

	if s.cfg.Username != "" {
		opts.SetUsername(s.cfg.Username)
	}
	if s.cfg.Password != "" {
		opts.SetPassword(s.cfg.Password)
	}

	opts.OnConnect = func(client mqtt.Client) {
		log.Printf("MQTT Subscriber connected to %s", s.cfg.Broker)
		if err := s.subscribe(); err != nil {
			log.Printf("Subscribe error: %v", err)
		}
	}

	opts.OnConnectionLost = func(client mqtt.Client, err error) {
		log.Printf("MQTT Subscriber connection lost: %v", err)
	}

	s.client = mqtt.NewClient(opts)

	token := s.client.Connect()
	token.Wait()
	if token.Error() != nil {
		return fmt.Errorf("connect mqtt: %w", token.Error())
	}

	s.workerPool.Start()

	go s.processLoop()
	go s.statsLoop()

	log.Printf("Optimized MQTT Subscriber started: queue=%d, batch=%d",
		cap(s.messageCh), s.batchSize)

	return nil
}

func (s *Subscriber) subscribe() error {
	token := s.client.Subscribe(s.cfg.Topic, s.cfg.QoS, s.handleMessage)
	token.Wait()
	if token.Error() != nil {
		return fmt.Errorf("subscribe topic %s: %w", s.cfg.Topic, token.Error())
	}
	log.Printf("Subscribed to topic: %s (qos=%d)", s.cfg.Topic, s.cfg.QoS)
	return nil
}

func (s *Subscriber) handleMessage(client mqtt.Client, msg mqtt.Message) {
	metrics.Get().RecordMQTTReceived(1)

	if !s.limiter.Allow() {
		s.dropped.Add(1)
		metrics.Get().RecordMQTTDropped(1)
		return
	}

	reading := pool.GetReading()
	if err := json.Unmarshal(msg.Payload(), reading); err != nil {
		log.Printf("Unmarshal message error: %v", err)
		pool.PutReading(reading)
		return
	}

	loadFactor := metrics.Get().LoadFactor()
	s.limiter.UpdateLoad(loadFactor)

	select {
	case s.messageCh <- reading:
	default:
		pool.PutReading(reading)
		s.dropped.Add(1)
		metrics.Get().RecordMQTTDropped(1)
	}
}

func (s *Subscriber) processLoop() {
	batch := make([]types.SensorReading, 0, s.batchSize)
	batchTimer := time.NewTimer(10 * time.Millisecond)
	defer batchTimer.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case reading, ok := <-s.messageCh:
			if !ok {
				return
			}

			stats := s.workerPool.Stats()
			metrics.Get().SetQueueLen(int64(s.workerPool.QueueLength()))
			metrics.Get().SetPoolUtilization(stats.Utilization)

			if s.workerPool.IsOverloaded() {
				pool.PutReading(reading)
				s.batchDropped.Add(1)
				metrics.Get().RecordPoolDropped(1)
				continue
			}

			err := s.workerPool.Submit(context.Background(), reading)
			if err != nil {
				if perr, ok := err.(*pool.PoolError); ok && perr.IsQueueFull() {
					pool.PutReading(reading)
					s.batchDropped.Add(1)
					metrics.Get().RecordPoolDropped(1)
				}
			}

			batch = append(batch, *reading)
			if len(batch) >= s.batchSize {
				if s.onBatch != nil {
					s.onBatch(batch)
				}
				batch = batch[:0]
				batchTimer.Reset(10 * time.Millisecond)
			}

		case <-batchTimer.C:
			if len(batch) > 0 && s.onBatch != nil {
				s.onBatch(batch)
				batch = batch[:0]
			}
			batchTimer.Reset(10 * time.Millisecond)
		}
	}
}

func (s *Subscriber) statsLoop() {
	s.statsTicker = time.NewTicker(5 * time.Second)
	defer s.statsTicker.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-s.statsTicker.C:
			processed := s.processed.Swap(0)
			dropped := s.dropped.Swap(0)
			batchDropped := s.batchDropped.Swap(0)
			total := processed + dropped + batchDropped

			dropRate := 0.0
			if total > 0 {
				dropRate = float64(dropped+batchDropped) / float64(total) * 100
			}

			loadFactor := metrics.Get().LoadFactor()
			queueLen := s.workerPool.QueueLength()

			log.Printf("MQTT Stats: processed=%d, dropped=%d, pool_dropped=%d, "+
				"drop_rate=%.2f%%, queue=%d, load=%.2f, status=%s",
				processed, dropped, batchDropped, dropRate, queueLen, loadFactor,
				metrics.Get().Snapshot().Status)
		}
	}
}

func (s *Subscriber) Disconnect() {
	close(s.stopCh)

	if s.statsTicker != nil {
		s.statsTicker.Stop()
	}

	s.workerPool.Stop()

	if s.client != nil {
		s.client.Disconnect(250)
	}

	close(s.messageCh)

	totalDropped := s.dropped.Load() + s.batchDropped.Load()
	log.Printf("MQTT Subscriber stopped: total_processed=%d, total_dropped=%d",
		s.processed.Load(), totalDropped)
}

func (s *Subscriber) SetBatchHandler(handler func([]types.SensorReading)) {
	s.onBatch = handler
}

func (s *Subscriber) UpdateConfig(cfg types.MQTTConfig) {
	needsReconnect := s.cfg.Broker != cfg.Broker ||
		s.cfg.Topic != cfg.Topic ||
		s.cfg.Username != cfg.Username ||
		s.cfg.Password != cfg.Password

	s.cfg = cfg

	if needsReconnect {
		log.Println("MQTT config changed, reconnecting...")
		s.Disconnect()
		if err := s.Connect(); err != nil {
			log.Printf("Reconnect error: %v", err)
		}
	}
}

func (s *Subscriber) QueueLength() int {
	return len(s.messageCh)
}

func (s *Subscriber) IsOverloaded() bool {
	return len(s.messageCh) >= int(float64(cap(s.messageCh))*0.8)
}

func (s *Subscriber) DropRate() float64 {
	processed := s.processed.Load()
	dropped := s.dropped.Load() + s.batchDropped.Load()
	total := processed + dropped

	if total == 0 {
		return 0
	}
	return float64(dropped) / float64(total)
}

func (s *Subscriber) Ping() error {
	if s.client == nil || !s.client.IsConnected() {
		return fmt.Errorf("mqtt client not connected")
	}
	return nil
}
