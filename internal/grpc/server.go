package grpc

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "edge-gateway/internal/grpc/proto"
)

type Server struct {
	pb.UnimplementedTelemetryServiceServer
	addr           string
	server         *grpc.Server
	receivedCount  int64
	mu             sync.RWMutex
	recentData     []*pb.AggregatedDataRequest
	maxRecentData  int
}

func NewServer(addr string) *Server {
	return &Server{
		addr:          addr,
		maxRecentData: 100,
	}
}

func (s *Server) Start() error {
	lis, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}

	opts := []grpc.ServerOption{}
	opts = append(opts, grpc.Creds(insecure.NewCredentials()))

	s.server = grpc.NewServer(opts...)
	pb.RegisterTelemetryServiceServer(s.server, s)

	go func() {
		log.Printf("gRPC Server started on %s", s.addr)
		if err := s.server.Serve(lis); err != nil {
			log.Printf("gRPC Server error: %v", err)
		}
	}()

	return nil
}

func (s *Server) Stop() {
	if s.server != nil {
		s.server.GracefulStop()
	}
	log.Println("gRPC Server stopped")
}

func (s *Server) SendAggregatedData(ctx context.Context, req *pb.AggregatedDataRequest) (*pb.AggregatedDataResponse, error) {
	atomic.AddInt64(&s.receivedCount, 1)

	s.mu.Lock()
	s.recentData = append(s.recentData, req)
	if len(s.recentData) > s.maxRecentData {
		s.recentData = s.recentData[len(s.recentData)-s.maxRecentData:]
	}
	s.mu.Unlock()

	for _, metric := range req.Metrics {
		log.Printf("[Cloud] Received: gateway=%s, sensor=%s, metric=%s, avg=%.2f, max=%.2f, min=%.2f, count=%d",
			req.GatewayId, req.SensorId, metric.MetricType,
			metric.Average, metric.Max, metric.Min, metric.Count)
	}

	return &pb.AggregatedDataResponse{
		Success:           true,
		Message:           "Data received successfully",
		ReceivedTimestamp: time.Now().UnixNano() / int64(time.Millisecond),
	}, nil
}

func (s *Server) StreamAggregatedData(stream pb.TelemetryService_StreamAggregatedDataServer) error {
	var processed int64

	for {
		req, err := stream.Recv()
		if err == io.EOF {
			return stream.SendAndClose(&pb.StreamResponse{
				ProcessedCount: processed,
				Status:         "completed",
			})
		}
		if err != nil {
			return err
		}

		atomic.AddInt64(&s.receivedCount, 1)
		processed++

		s.mu.Lock()
		s.recentData = append(s.recentData, req)
		if len(s.recentData) > s.maxRecentData {
			s.recentData = s.recentData[len(s.recentData)-s.maxRecentData:]
		}
		s.mu.Unlock()

		for _, metric := range req.Metrics {
			log.Printf("[Cloud][Stream] Received: gateway=%s, sensor=%s, metric=%s, avg=%.2f, count=%d",
				req.GatewayId, req.SensorId, metric.MetricType,
				metric.Average, metric.Count)
		}
	}
}

func (s *Server) GetReceivedCount() int64 {
	return atomic.LoadInt64(&s.receivedCount)
}

func (s *Server) GetRecentData() []*pb.AggregatedDataRequest {
	s.mu.RLock()
	defer s.mu.RUnlock()

	data := make([]*pb.AggregatedDataRequest, len(s.recentData))
	copy(data, s.recentData)
	return data
}
