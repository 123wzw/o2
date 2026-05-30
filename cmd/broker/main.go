package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	grpcserver "edge-gateway/internal/grpc"
	"edge-gateway/internal/mqtt"
)

var (
	mqttAddr = flag.String("mqtt-addr", ":1883", "MQTT broker address")
	grpcAddr = flag.String("grpc-addr", ":50051", "gRPC server address")
)

type CloudServer struct {
	mqttBroker *mqtt.Broker
	grpcServer *grpcserver.Server
	statsTicker *time.Ticker
}

func NewCloudServer() *CloudServer {
	return &CloudServer{}
}

func (s *CloudServer) Start() error {
	flag.Parse()

	log.Println("Starting Cloud Server (MQTT Broker + gRPC Server)")

	s.mqttBroker = mqtt.NewBroker(*mqttAddr)
	if err := s.mqttBroker.Start(); err != nil {
		return err
	}

	s.grpcServer = grpcserver.NewServer(*grpcAddr)
	if err := s.grpcServer.Start(); err != nil {
		s.mqttBroker.Stop()
		return err
	}

	s.statsTicker = time.NewTicker(10 * time.Second)
	go s.printStats()

	return nil
}

func (s *CloudServer) printStats() {
	for range s.statsTicker.C {
		subCount := s.mqttBroker.GetSubscriberCount()
		topics := s.mqttBroker.GetTopics()
		grpcCount := s.grpcServer.GetReceivedCount()

		log.Printf("=== Cloud Stats ===")
		log.Printf("MQTT Subscribers: %d", subCount)
		log.Printf("MQTT Topics: %v", topics)
		log.Printf("gRPC Received: %d", grpcCount)
		log.Printf("===================")
	}
}

func (s *CloudServer) Stop() {
	if s.statsTicker != nil {
		s.statsTicker.Stop()
	}
	s.grpcServer.Stop()
	s.mqttBroker.Stop()
	log.Println("Cloud Server stopped")
}

func main() {
	server := NewCloudServer()
	if err := server.Start(); err != nil {
		log.Fatalf("Failed to start cloud server: %v", err)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	log.Println("Cloud Server running. Press Ctrl+C to stop.")
	<-sigCh

	server.Stop()
}
