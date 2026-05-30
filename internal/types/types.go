package types

import (
	"crypto/sha256"
	"encoding/hex"
	"time"
)

type SensorReading struct {
	SensorID    string    `json:"sensor_id"`
	DeviceID    string    `json:"device_id"`
	MetricType  string    `json:"metric_type"`
	Value       float64   `json:"value"`
	Timestamp   time.Time `json:"timestamp"`
}

type AggregatedResult struct {
	SensorID    string
	DeviceID    string
	MetricType  string
	Average     float64
	Max         float64
	Min         float64
	Sum         float64
	Count       int64
	WindowStart time.Time
	WindowEnd   time.Time
}

type WindowConfig struct {
	Duration      time.Duration
	SlideInterval time.Duration
}

type GatewayConfig struct {
	GatewayID string
	MQTT      MQTTConfig
	GRPC      GRPCConfig
	Window    WindowConfig
	Sensors   []SensorConfig
}

type MQTTConfig struct {
	Broker   string
	ClientID string
	Topic    string
	QoS      byte
	Username string
	Password string
}

type GRPCConfig struct {
	ServerAddress string
	UseTLS        bool
	CertFile      string
}

type SensorConfig struct {
	SensorID string
	DeviceID string
	Location string
}

type ConfigStatus string

const (
	ConfigStatusPending   ConfigStatus = "PENDING"
	ConfigStatusApplied   ConfigStatus = "APPLIED"
	ConfigStatusVerifying ConfigStatus = "VERIFYING"
	ConfigStatusFailed    ConfigStatus = "FAILED"
	ConfigStatusRolledBack ConfigStatus = "ROLLED_BACK"
)

type VersionedConfig struct {
	Version     uint64         `json:"version"`
	Config      GatewayConfig  `json:"config"`
	Timestamp   int64          `json:"timestamp"`
	Status      ConfigStatus   `json:"status"`
	Checksum    string         `json:"checksum"`
	AppliedBy   string         `json:"applied_by"`
	Description string         `json:"description"`
}

func (vc *VersionedConfig) ComputeChecksum() string {
	h := sha256.New()
	h.Write([]byte(vc.Config.GatewayID))
	h.Write([]byte(vc.Config.MQTT.Broker))
	h.Write([]byte(vc.Config.GRPC.ServerAddress))
	h.Write([]byte(vc.Config.Window.Duration.String()))
	for _, s := range vc.Config.Sensors {
		h.Write([]byte(s.SensorID))
	}
	return hex.EncodeToString(h.Sum(nil))
}

type RaftNodeState string

const (
	RaftFollower  RaftNodeState = "FOLLOWER"
	RaftCandidate RaftNodeState = "CANDIDATE"
	RaftLeader    RaftNodeState = "LEADER"
)

type RaftLogEntry struct {
	Term    uint64         `json:"term"`
	Index   uint64         `json:"index"`
	Type    LogEntryType   `json:"type"`
	Command []byte         `json:"command"`
}

type LogEntryType string

const (
	LogEntryConfig  LogEntryType = "CONFIG"
	LogEntryNoop    LogEntryType = "NOOP"
)

type RaftPersistentState struct {
	CurrentTerm uint64
	VotedFor    string
	Log         []RaftLogEntry
}

type RaftVolatileState struct {
	CommitIndex uint64
	LastApplied uint64
}

type PeerInfo struct {
	ID        string
	Address   string
	LastIndex uint64
	NextIndex uint64
}

type HealthStatus struct {
	Healthy      bool
	ErrorCount   int
	LastCheck    int64
	LastError    string
	RecoveryMode bool
}
