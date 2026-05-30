package mqtt

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"edge-gateway/internal/types"
)

type SensorSimulator struct {
	client     mqtt.Client
	broker     string
	topic      string
	numSensors int
	qos        byte
	stopCh     chan struct{}
	wg         sync.WaitGroup
}

func NewSensorSimulator(broker string, topic string, numSensors int, qos byte) *SensorSimulator {
	return &SensorSimulator{
		broker:     broker,
		topic:      topic,
		numSensors: numSensors,
		qos:        qos,
		stopCh:     make(chan struct{}),
	}
}

func (s *SensorSimulator) Connect() error {
	opts := mqtt.NewClientOptions()
	opts.AddBroker(s.broker)
	opts.SetClientID(fmt.Sprintf("sensor-simulator-%d", rand.Intn(10000)))
	opts.SetAutoReconnect(true)
	opts.SetCleanSession(true)

	s.client = mqtt.NewClient(opts)

	token := s.client.Connect()
	token.Wait()
	if token.Error() != nil {
		return fmt.Errorf("connect mqtt: %w", token.Error())
	}

	log.Printf("Sensor simulator connected to %s", s.broker)
	return nil
}

func (s *SensorSimulator) Start() {
	for i := 0; i < s.numSensors; i++ {
		s.wg.Add(1)
		go s.simulateSensor(i)
	}
	log.Printf("Started %d sensor simulators", s.numSensors)
}

func (s *SensorSimulator) simulateSensor(sensorIndex int) {
	defer s.wg.Done()

	sensorID := fmt.Sprintf("sensor-%04d", sensorIndex)
	deviceID := fmt.Sprintf("device-%03d", sensorIndex/10)

	baseTemp := 20.0 + rand.Float64()*15.0
	baseVibration := 10.0 + rand.Float64()*20.0
	basePressure := 100.0 + rand.Float64()*50.0

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	metricTypes := []string{"temperature", "vibration", "pressure"}

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			for _, metricType := range metricTypes {
				var value float64
				switch metricType {
				case "temperature":
					value = baseTemp + rand.Float64()*5.0 - 2.5
				case "vibration":
					value = baseVibration + rand.Float64()*10.0 - 5.0
					if rand.Float64() < 0.01 {
						value += 30.0
					}
				case "pressure":
					value = basePressure + rand.Float64()*10.0 - 5.0
				}

				reading := types.SensorReading{
					SensorID:   sensorID,
					DeviceID:   deviceID,
					MetricType: metricType,
					Value:      value,
					Timestamp:  time.Now(),
				}

				payload, err := json.Marshal(reading)
				if err != nil {
					log.Printf("Marshal error: %v", err)
					continue
				}

				token := s.client.Publish(s.topic, s.qos, false, payload)
				token.Wait()
				if token.Error() != nil {
					log.Printf("Publish error: %v", token.Error())
				}
			}
		}
	}
}

func (s *SensorSimulator) Stop() {
	close(s.stopCh)
	s.wg.Wait()
	if s.client != nil {
		s.client.Disconnect(250)
	}
	log.Println("Sensor simulator stopped")
}
