package pool

import (
	"context"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

type TaskFunc func(interface{}) error

type Pool struct {
	workerCount int
	maxQueueLen int
	taskQueue   chan interface{}
	semaphore   chan struct{}
	wg          sync.WaitGroup
	stopCh      chan struct{}
	taskFunc    TaskFunc
	isRunning   atomic.Bool
	dropped     atomic.Int64
	processed   atomic.Int64
	highWater   atomic.Int64
}

type PoolConfig struct {
	WorkerCount     int
	MaxQueueLength  int
	TaskFunc        TaskFunc
	HighWaterMark   float64
}

func New(cfg PoolConfig) *Pool {
	if cfg.WorkerCount <= 0 {
		cfg.WorkerCount = 4
	}
	if cfg.MaxQueueLength <= 0 {
		cfg.MaxQueueLength = 10000
	}
	if cfg.HighWaterMark <= 0 || cfg.HighWaterMark > 1 {
		cfg.HighWaterMark = 0.8
	}

	return &Pool{
		workerCount: cfg.WorkerCount,
		maxQueueLen: cfg.MaxQueueLength,
		taskQueue:   make(chan interface{}, cfg.MaxQueueLength),
		semaphore:   make(chan struct{}, cfg.WorkerCount),
		stopCh:      make(chan struct{}),
		taskFunc:    cfg.TaskFunc,
	}
}

func (p *Pool) Start() {
	if !p.isRunning.CompareAndSwap(false, true) {
		return
	}

	for i := 0; i < p.workerCount; i++ {
		p.wg.Add(1)
		go p.worker(i)
	}

	log.Printf("Worker pool started: workers=%d, queue_size=%d", p.workerCount, p.maxQueueLen)
}

func (p *Pool) worker(id int) {
	defer p.wg.Done()

	for {
		select {
		case <-p.stopCh:
			return
		case task, ok := <-p.taskQueue:
			if !ok {
				return
			}
			p.semaphore <- struct{}{}
			if err := p.taskFunc(task); err != nil {
				log.Printf("Worker %d: task error: %v", id, err)
			}
			<-p.semaphore
			p.processed.Add(1)
		}
	}
}

func (p *Pool) Submit(ctx context.Context, task interface{}) error {
	queueLen := int64(len(p.taskQueue))
	if queueLen > p.highWater.Load() {
		p.highWater.Store(queueLen)
	}

	threshold := int64(float64(p.maxQueueLen) * 0.9)
	if queueLen >= threshold {
		p.dropped.Add(1)
		return ErrQueueFull
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case p.taskQueue <- task:
		return nil
	default:
		p.dropped.Add(1)
		return ErrQueueFull
	}
}

func (p *Pool) SubmitWithBackpressure(task interface{}) error {
	queueLen := int64(len(p.taskQueue))
	threshold := int64(float64(p.maxQueueLen) * 0.9)

	if queueLen >= threshold {
		delay := time.Duration(queueLen-threshold) * time.Microsecond
		if delay > 100*time.Millisecond {
			delay = 100 * time.Millisecond
		}
		time.Sleep(delay)

		select {
		case p.taskQueue <- task:
			return nil
		default:
			p.dropped.Add(1)
			return ErrQueueFull
		}
	}

	select {
	case p.taskQueue <- task:
		return nil
	default:
		p.dropped.Add(1)
		return ErrQueueFull
	}
}

func (p *Pool) Stop() {
	if !p.isRunning.CompareAndSwap(true, false) {
		return
	}

	close(p.stopCh)
	close(p.taskQueue)
	p.wg.Wait()
	log.Printf("Worker pool stopped: processed=%d, dropped=%d, peak_queue=%d",
		p.processed.Load(), p.dropped.Load(), p.highWater.Load())
}

func (p *Pool) QueueLength() int {
	return len(p.taskQueue)
}

func (p *Pool) IsOverloaded() bool {
	return len(p.taskQueue) >= int(float64(p.maxQueueLen)*0.8)
}

func (p *Pool) Stats() PoolStats {
	return PoolStats{
		Processed:  p.processed.Load(),
		Dropped:    p.dropped.Load(),
		QueueLen:   int64(len(p.taskQueue)),
		HighWater:  p.highWater.Load(),
		MaxQueue:   int64(p.maxQueueLen),
		Workers:    int32(p.workerCount),
		Utilization: float64(len(p.semaphore)) / float64(p.workerCount),
	}
}

type PoolStats struct {
	Processed   int64   `json:"processed"`
	Dropped     int64   `json:"dropped"`
	QueueLen    int64   `json:"queue_len"`
	HighWater   int64   `json:"high_water"`
	MaxQueue    int64   `json:"max_queue"`
	Workers     int32   `json:"workers"`
	Utilization float64 `json:"utilization"`
}

var ErrQueueFull = &PoolError{msg: "task queue is full, backpressure activated"}

type PoolError struct {
	msg string
}

func (e *PoolError) Error() string {
	return e.msg
}

func (e *PoolError) IsQueueFull() bool {
	return true
}
