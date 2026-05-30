package config

import "github.com/spf13/viper"

func newViper() *viper.Viper {
	v := viper.New()
	v.SetDefault("gateway_id", "edge-gateway-001")
	v.SetDefault("mqtt.broker", "tcp://localhost:1883")
	v.SetDefault("mqtt.client_id", "edge-gateway")
	v.SetDefault("mqtt.topic", "sensors/telemetry")
	v.SetDefault("mqtt.qos", 1)
	v.SetDefault("grpc.server_address", "localhost:50051")
	v.SetDefault("grpc.use_tls", false)
	v.SetDefault("window.duration", "1m")
	v.SetDefault("window.slide_interval", "10s")
	return v
}
