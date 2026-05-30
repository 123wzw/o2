package grpc

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "edge-gateway/internal/grpc/proto"
	"edge-gateway/internal/types"
)

type Client struct {
	mu           sync.RWMutex
	conn         *grpc.ClientConn
	client       pb.TelemetryServiceClient
	cfg          types.GRPCConfig
	gatewayID    string
	stream       pb.TelemetryService_StreamAggregatedDataClient
	streamCtx    context.Context
	streamCancel context.CancelFunc
}

func NewClient(cfg types.GRPCConfig, gatewayID string) *Client {
	return &Client{
		cfg:       cfg,
		gatewayID: gatewayID,
	}
}

func (c *Client) Connect() error {
	opts := []grpc.DialOption{
		grpc.WithBlock(),
		grpc.WithTimeout(5 * time.Second),
	}

	if c.cfg.UseTLS {
		return fmt.Errorf("TLS not implemented yet")
	} else {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	conn, err := grpc.Dial(c.cfg.ServerAddress, opts...)
	if err != nil {
		return fmt.Errorf("dial grpc server: %w", err)
	}

	c.mu.Lock()
	c.conn = conn
	c.client = pb.NewTelemetryServiceClient(conn)
	c.mu.Unlock()

	log.Printf("gRPC client connected to %s", c.cfg.ServerAddress)
	return nil
}

func (c *Client) SendAggregatedData(results []types.AggregatedResult) error {
	c.mu.RLock()
	client := c.client
	c.mu.RUnlock()

	if client == nil {
		return fmt.Errorf("grpc client not connected")
	}

	metrics := make(map[string][]*pb.AggregatedMetric)
	deviceMap := make(map[string]string)

	for _, r := range results {
		key := r.SensorID
		deviceMap[key] = r.DeviceID

		metrics[key] = append(metrics[key], &pb.AggregatedMetric{
			MetricType:  r.MetricType,
			Average:     r.Average,
			Max:         r.Max,
			Min:         r.Min,
			Sum:         r.Sum,
			Count:       r.Count,
			WindowStart: r.WindowStart.UnixNano() / int64(time.Millisecond),
			WindowEnd:   r.WindowEnd.UnixNano() / int64(time.Millisecond),
		})
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	for sensorID, metricList := range metrics {
		req := &pb.AggregatedDataRequest{
			GatewayId: c.gatewayID,
			SensorId:  sensorID,
			DeviceId:  deviceMap[sensorID],
			Metrics:   metricList,
			Timestamp: time.Now().UnixNano() / int64(time.Millisecond),
		}

		resp, err := client.SendAggregatedData(ctx, req)
		if err != nil {
			log.Printf("Send data failed for sensor %s: %v", sensorID, err)
			continue
		}

		if !resp.Success {
			log.Printf("Server rejected data for sensor %s: %s", sensorID, resp.Message)
		}
	}

	return nil
}

func (c *Client) StartStream() error {
	c.mu.RLock()
	client := c.client
	c.mu.RUnlock()

	if client == nil {
		return fmt.Errorf("grpc client not connected")
	}

	ctx, cancel := context.WithCancel(context.Background())
	stream, err := client.StreamAggregatedData(ctx)
	if err != nil {
		cancel()
		return fmt.Errorf("create stream: %w", err)
	}

	c.mu.Lock()
	c.stream = stream
	c.streamCtx = ctx
	c.streamCancel = cancel
	c.mu.Unlock()

	go func() {
		resp, err := stream.CloseAndRecv()
		if err != nil {
			log.Printf("Stream close error: %v", err)
			return
		}
		log.Printf("Stream completed: processed=%d, status=%s", resp.ProcessedCount, resp.Status)
	}()

	log.Println("gRPC stream started")
	return nil
}

func (c *Client) SendViaStream(results []types.AggregatedResult) error {
	c.mu.RLock()
	stream := c.stream
	c.mu.RUnlock()

	if stream == nil {
		return fmt.Errorf("stream not started")
	}

	metrics := make(map[string][]*pb.AggregatedMetric)
	deviceMap := make(map[string]string)

	for _, r := range results {
		key := r.SensorID
		deviceMap[key] = r.DeviceID

		metrics[key] = append(metrics[key], &pb.AggregatedMetric{
			MetricType:  r.MetricType,
			Average:     r.Average,
			Max:         r.Max,
			Min:         r.Min,
			Sum:         r.Sum,
			Count:       r.Count,
			WindowStart: r.WindowStart.UnixNano() / int64(time.Millisecond),
			WindowEnd:   r.WindowEnd.UnixNano() / int64(time.Millisecond),
		})
	}

	for sensorID, metricList := range metrics {
		req := &pb.AggregatedDataRequest{
			GatewayId: c.gatewayID,
			SensorId:  sensorID,
			DeviceId:  deviceMap[sensorID],
			Metrics:   metricList,
			Timestamp: time.Now().UnixNano() / int64(time.Millisecond),
		}

		if err := stream.Send(req); err != nil {
			return fmt.Errorf("send via stream: %w", err)
		}
	}

	return nil
}

func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.streamCancel != nil {
		c.streamCancel()
	}

	if c.conn != nil {
		c.conn.Close()
	}

	log.Println("gRPC client closed")
}

func (c *Client) UpdateConfig(cfg types.GRPCConfig) {
	needsReconnect := c.cfg.ServerAddress != cfg.ServerAddress ||
		c.cfg.UseTLS != cfg.UseTLS ||
		c.cfg.CertFile != cfg.CertFile

	c.cfg = cfg

	if needsReconnect {
		log.Println("gRPC config changed, reconnecting...")
		c.Close()
		if err := c.Connect(); err != nil {
			log.Printf("Reconnect error: %v", err)
		}
	}
}

func (c *Client) Ping() error {
	c.mu.RLock()
	conn := c.conn
	c.mu.RUnlock()

	if conn == nil {
		return fmt.Errorf("grpc client not connected")
	}

	if conn.GetState().String() == "READY" || conn.GetState().String() == "IDLE" {
		return nil
	}
	return fmt.Errorf("grpc connection state: %s", conn.GetState())
}
