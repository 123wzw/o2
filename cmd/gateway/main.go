package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"edge-gateway/internal/aggregator"
	"edge-gateway/internal/config"
	grpcclient "edge-gateway/internal/grpc"
	"edge-gateway/internal/metrics"
	"edge-gateway/internal/mqtt"
	"edge-gateway/internal/ratelimit"
	"edge-gateway/internal/types"
)

var (
	configPath     = flag.String("config", "configs/config.yaml", "Path to config file")
	useStream      = flag.Bool("stream", false, "Use gRPC streaming instead of unary")
	printStats     = flag.Bool("stats", true, "Print periodic statistics")
	maxRate        = flag.Int64("max-rate", 100000, "Maximum messages per second")
	queueSize      = flag.Int("queue-size", 50000, "Message queue size")
	batchSize      = flag.Int("batch-size", 256, "Processing batch size")
	gcPercent      = flag.Int("gc-percent", 20, "GOGC percentage for memory tuning")
	snapshotDir    = flag.String("snapshot-dir", "data/snapshots", "Config snapshot directory")
	enableRaft     = flag.Bool("raft", false, "Enable Raft consensus")
	raftNodeID     = flag.String("raft-id", "node-1", "Raft node ID")
	raftAddress    = flag.String("raft-addr", "localhost:9000", "Raft node address")
	raftPeers      = flag.String("raft-peers", "", "Comma-separated Raft peer addresses")
	enableConfigSrv = flag.Bool("config-srv", true, "Enable gRPC config service")
	configSrvPort  = flag.String("config-port", ":50052", "Config service port")
	autoRollback   = flag.Bool("auto-rollback", true, "Enable automatic config rollback on failure")
)

type Gateway struct {
	ctx         context.Context
	cancel      context.CancelFunc
	cfgManager  *config.Manager
	subscriber  *mqtt.Subscriber
	aggregator  *aggregator.Aggregator
	grpcClient  *grpcclient.Client
	configSrv   *grpcclient.ConfigServer
	cfg         *types.GatewayConfig
	statsTicker *time.Ticker
	limiter     *ratelimit.AdaptiveLimiter
	enableBatch bool
}

func NewGateway() *Gateway {
	ctx, cancel := context.WithCancel(context.Background())
	return &Gateway{
		ctx:         ctx,
		cancel:      cancel,
		enableBatch: true,
	}
}

func (g *Gateway) Init() error {
	flag.Parse()

	debug.SetGCPercent(*gcPercent)
	log.Printf("GOGC set to %d%%", *gcPercent)

	log.Printf("Starting Edge Gateway on %s/%s", runtime.GOOS, runtime.GOARCH)
	log.Printf("Performance: max-rate=%d, queue-size=%d, batch-size=%d", *maxRate, *queueSize, *batchSize)
	log.Printf("Config Management: snapshot-dir=%s, auto-rollback=%v", *snapshotDir, *autoRollback)
	if *enableRaft {
		log.Printf("Raft: enabled, id=%s, addr=%s, peers=%s", *raftNodeID, *raftAddress, *raftPeers)
	}

	opts := []config.ManagerOption{
		config.WithSnapshotDir(*snapshotDir),
		config.WithAutoRollback(*autoRollback),
	}

	if *enableRaft {
		peers := parsePeers(*raftPeers)
		opts = append(opts, config.WithRaft(*raftNodeID, *raftAddress, peers))
	}

	g.cfgManager = config.NewManager(*configPath, opts...)

	if err := g.cfgManager.Init(g.ctx); err != nil {
		return err
	}
	g.cfg = g.cfgManager.Get()

	log.Printf("Gateway ID: %s, Config Version: %d", g.cfg.GatewayID, g.cfgManager.GetVersion())
	log.Printf("Window: duration=%s, slide=%s", g.cfg.Window.Duration, g.cfg.Window.SlideInterval)

	g.limiter = ratelimit.NewAdaptiveLimiter(*maxRate)

	g.grpcClient = grpcclient.NewClient(g.cfg.GRPC, g.cfg.GatewayID)
	if err := g.grpcClient.Connect(); err != nil {
		return err
	}

	if *useStream {
		if err := g.grpcClient.StartStream(); err != nil {
			log.Printf("Warning: Failed to start stream: %v", err)
			*useStream = false
		}
	}

	g.aggregator = aggregator.New(g.cfg.Window, g.onAggregatedData)

	g.subscriber = mqtt.NewSubscriber(
		g.cfg.MQTT,
		g.onSensorData,
		mqtt.WithQueueSize(*queueSize),
		mqtt.WithBatchSize(*batchSize),
		mqtt.WithMaxRate(*maxRate),
	)

	if g.enableBatch {
		g.subscriber.SetBatchHandler(g.onSensorBatch)
	}

	if err := g.subscriber.Connect(); err != nil {
		return err
	}

	g.cfgManager.Watch(g.onConfigChange)

	g.cfgManager.AddHealthCheckHandler(g.healthCheckHandler)

	if *enableConfigSrv {
		go g.startConfigService()
	}

	return nil
}

func (g *Gateway) healthCheckHandler(ctx context.Context) error {
	if err := g.subscriber.Ping(); err != nil {
		return err
	}
	if err := g.grpcClient.Ping(); err != nil {
		return err
	}
	return nil
}

func parsePeers(peersStr string) []string {
	if peersStr == "" {
		return nil
	}
	peers := strings.Split(peersStr, ",")
	result := make([]string, 0, len(peers))
	for _, p := range peers {
		p = strings.TrimSpace(p)
		if p != "" {
			result = append(result, p)
		}
	}
	return result
}

func (g *Gateway) startConfigService() {
	configSrv := grpcclient.NewConfigServer(g.cfgManager)
	if err := grpcclient.StartConfigServer(*configSrvPort, configSrv); err != nil {
		log.Printf("Failed to start config service: %v", err)
	}
}

func (g *Gateway) Start() {
	g.aggregator.Start()

	if *printStats {
		g.statsTicker = time.NewTicker(5 * time.Second)
		go g.printStats()
	}

	go metrics.Get().LogSnapshot(30 * time.Second)

	go g.overloadMonitor()
}

func (g *Gateway) onSensorData(reading types.SensorReading) {
	g.aggregator.Add(reading)
}

func (g *Gateway) onSensorBatch(readings []types.SensorReading) {
	g.aggregator.AddBatch(readings)
}

func (g *Gateway) onAggregatedData(results []types.AggregatedResult) {
	if *useStream {
		if err := g.grpcClient.SendViaStream(results); err != nil {
			log.Printf("Stream send error: %v, falling back to unary", err)
			g.sendUnary(results)
		} else {
			metrics.Get().RecordGRPCSent(int64(len(results)))
		}
	} else {
		g.sendUnary(results)
	}
}

func (g *Gateway) sendUnary(results []types.AggregatedResult) {
	if err := g.grpcClient.SendAggregatedData(results); err != nil {
		log.Printf("Send error: %v", err)
		metrics.Get().RecordGRPCFailed(int64(len(results)))
	} else {
		metrics.Get().RecordGRPCSent(int64(len(results)))
	}
}

func (g *Gateway) onConfigChange(newCfg *types.GatewayConfig) {
	log.Println("Configuration updated, applying changes...")

	g.aggregator.UpdateConfig(newCfg.Window)
	g.subscriber.UpdateConfig(newCfg.MQTT)
	g.grpcClient.UpdateConfig(newCfg.GRPC)

	g.cfg = newCfg
}

func (g *Gateway) overloadMonitor() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		load := metrics.Get().LoadFactor()
		g.limiter.UpdateLoad(load)

		if load > 0.9 {
			log.Printf("⚠️  CRITICAL: Load factor %.2f, activating overload protection", load)
			g.triggerLoadShedding()
		} else if load > 0.8 {
			log.Printf("⚠️  WARNING: Load factor %.2f, system under high pressure", load)
		}
	}
}

func (g *Gateway) triggerLoadShedding() {
	dropCount := g.subscriber.QueueLength() / 4
	if dropCount > 0 {
		log.Printf("Load shedding: dropping ~%d messages to relieve pressure", dropCount)
		for i := 0; i < dropCount; i++ {
			select {
			default:
				return
			}
		}
	}
}

func (g *Gateway) printStats() {
	for range g.statsTicker.C {
		totalPoints := g.aggregator.GetTotalPoints()
		activeWindows := g.aggregator.ActiveWindows()
		memEstimate := g.aggregator.EstimateMemory()
		dropRate := g.subscriber.DropRate()
		health := g.cfgManager.GetHealthStatus()

		var m runtime.MemStats
		runtime.ReadMemStats(&m)

		avgPoints := 0.0
		if activeWindows > 0 {
			avgPoints = float64(totalPoints) / float64(activeWindows)
		}

		log.Printf("=== Gateway Stats ===")
		log.Printf("Config Version: %d, Status: %s, Healthy: %v",
			g.cfgManager.GetVersion(), g.cfgManager.GetRaftState(), health.Healthy)
		log.Printf("Active Windows: %d, Total Points: %d, Avg/Window: %.1f",
			activeWindows, totalPoints, avgPoints)
		log.Printf("Memory Estimate: %.2f MB, Heap Alloc: %.2f MB",
			float64(memEstimate)/1024/1024, float64(m.HeapAlloc)/1024/1024)
		log.Printf("Queue: %d/%d (%.1f%%), Drop Rate: %.2f%%",
			g.subscriber.QueueLength(), *queueSize,
			float64(g.subscriber.QueueLength())/float64(*queueSize)*100,
			dropRate*100)
		log.Printf("GC Count: %d, GC Pause Total: %v",
			m.NumGC, time.Duration(m.PauseTotalNs))
		log.Printf("Health: Errors=%d, Recovery=%v",
			health.ErrorCount, health.RecoveryMode)
		log.Printf("====================")
	}
}

func (g *Gateway) Stop() {
	if g.statsTicker != nil {
		g.statsTicker.Stop()
	}
	g.aggregator.Stop()
	g.subscriber.Disconnect()
	g.grpcClient.Close()
	g.cfgManager.Close()

	finalStats := metrics.Get().Snapshot()
	log.Printf("=== Final Statistics ===")
	log.Printf("Uptime: %s", finalStats.Uptime)
	log.Printf("MQTT Received: %d, Dropped: %d", finalStats.MQTTReceived, finalStats.MQTTDropped)
	log.Printf("Aggregated: %d, gRPC Sent: %d, Failed: %d",
		finalStats.Aggregated, finalStats.GRPCSent, finalStats.GRPCFailed)
	log.Printf("Pool Processed: %d, Dropped: %d",
		finalStats.PoolProcessed, finalStats.PoolDropped)
	log.Printf("Final Drop Rate: %.2f%%, Status: %s",
		finalStats.DropRate, finalStats.Status)
	log.Printf("========================")

	log.Println("Edge Gateway stopped")
}

func main() {
	gw := NewGateway()
	if err := gw.Init(); err != nil {
		log.Fatalf("Failed to initialize gateway: %v", err)
	}

	gw.Start()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	log.Println("Optimized Edge Gateway running. Press Ctrl+C to stop.")
	<-sigCh

	gw.Stop()
}
