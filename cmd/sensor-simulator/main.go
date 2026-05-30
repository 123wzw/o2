package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"edge-gateway/internal/mqtt"
)

var (
	broker     = flag.String("broker", "tcp://localhost:1883", "MQTT broker address")
	topic      = flag.String("topic", "sensors/telemetry", "MQTT topic")
	numSensors = flag.Int("sensors", 100, "Number of sensors to simulate")
	qos        = flag.Int("qos", 1, "MQTT QoS level")
	interval   = flag.Duration("interval", 0, "Report interval (default: no report)")
)

func main() {
	flag.Parse()

	log.Printf("Starting Sensor Simulator: %d sensors, broker=%s, topic=%s",
		*numSensors, *broker, *topic)

	if *qos < 0 || *qos > 2 {
		log.Fatalf("Invalid QoS: %d (must be 0, 1, or 2)", *qos)
	}

	sim := mqtt.NewSensorSimulator(*broker, *topic, *numSensors, byte(*qos))

	if err := sim.Connect(); err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}

	sim.Start()

	if *interval > 0 {
		go reportStats(*interval)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	log.Println("Sensor Simulator running. Press Ctrl+C to stop.")
	<-sigCh

	sim.Stop()
}

func reportStats(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	start := time.Now()
	for range ticker.C {
		elapsed := time.Since(start)
		msgsPerSec := float64(*numSensors*3) / 0.1
		log.Printf("Running for %s, estimated: %.0f msgs/sec, total ~%.0f msgs",
			elapsed.Round(time.Second), msgsPerSec, msgsPerSec*elapsed.Seconds())
	}
}
