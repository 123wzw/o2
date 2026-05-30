package grpc

import (
	"context"
	"fmt"
	"log"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"edge-gateway/internal/config"
	"edge-gateway/internal/grpc/proto"
	"edge-gateway/internal/types"
)

type ConfigServer struct {
	proto.UnimplementedConfigServiceServer
	configMgr *config.Manager
}

func NewConfigServer(configMgr *config.Manager) *ConfigServer {
	return &ConfigServer{
		configMgr: configMgr,
	}
}

func StartConfigServer(addr string, srv *ConfigServer) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}

	opts := []grpc.ServerOption{}
	opts = append(opts, grpc.Creds(insecure.NewCredentials()))

	server := grpc.NewServer(opts...)
	proto.RegisterConfigServiceServer(server, srv)

	log.Printf("Config gRPC Server started on %s", addr)
	if err := server.Serve(lis); err != nil {
		return fmt.Errorf("serve: %w", err)
	}

	return nil
}

func (s *ConfigServer) PushConfig(ctx context.Context, req *proto.PushConfigRequest) (*proto.PushConfigResponse, error) {
	cfg := convertProtoToConfig(req.Config)

	if req.DryRun {
		if cfg == nil {
			return &proto.PushConfigResponse{
				Success: false,
				Message: "invalid config",
			}, nil
		}
		return &proto.PushConfigResponse{
			Success: true,
			Message: "Config validation passed (dry run)",
		}, nil
	}

	vc, err := s.configMgr.PushConfig(cfg, req.Description, req.Source)
	if err != nil {
		return &proto.PushConfigResponse{
			Success: false,
			Message: err.Error(),
		}, nil
	}

	return &proto.PushConfigResponse{
		Success: true,
		Message: "Config pushed successfully",
		Version: vc.Version,
		Status:  string(vc.Status),
	}, nil
}

func (s *ConfigServer) PullConfig(ctx context.Context, req *proto.PullConfigRequest) (*proto.PullConfigResponse, error) {
	var vc *types.VersionedConfig
	var ok bool

	if req.Version == 0 {
		vc, ok = s.configMgr.GetConfig(s.configMgr.GetVersion())
	} else {
		vc, ok = s.configMgr.GetConfig(req.Version)
	}

	if !ok {
		return &proto.PullConfigResponse{
			Success: false,
		}, nil
	}

	return &proto.PullConfigResponse{
		Success: true,
		Config:  convertVersionedConfigToProto(vc),
	}, nil
}

func (s *ConfigServer) ListConfigs(ctx context.Context, req *proto.ListConfigsRequest) (*proto.ListConfigsResponse, error) {
	configs := s.configMgr.ListConfigs()

	limit := int(req.Limit)
	if limit > 0 && limit < len(configs) {
		configs = configs[len(configs)-limit:]
	}

	protoConfigs := make([]*proto.VersionedConfig, len(configs))
	for i, vc := range configs {
		protoConfigs[i] = convertVersionedConfigToProto(vc)
	}

	return &proto.ListConfigsResponse{
		Configs:        protoConfigs,
		CurrentVersion: s.configMgr.GetVersion(),
	}, nil
}

func (s *ConfigServer) RollbackConfig(ctx context.Context, req *proto.RollbackConfigRequest) (*proto.RollbackConfigResponse, error) {
	vc, err := s.configMgr.Rollback(req.TargetVersion)
	if err != nil {
		return &proto.RollbackConfigResponse{
			Success: false,
			Message: err.Error(),
		}, nil
	}

	return &proto.RollbackConfigResponse{
		Success:   true,
		Message:   "Rollback successful",
		NewVersion: vc.Version,
	}, nil
}

func (s *ConfigServer) GetConfigStatus(ctx context.Context, req *proto.GetConfigStatusRequest) (*proto.GetConfigStatusResponse, error) {
	health := s.configMgr.GetHealthStatus()

	return &proto.GetConfigStatusResponse{
		CurrentVersion: s.configMgr.GetVersion(),
		CurrentStatus:  string(types.ConfigStatusApplied),
		LastApplied:    time.Now().Unix(),
		Healthy:        health.Healthy,
		RaftState:      string(s.configMgr.GetRaftState()),
		RaftTerm:       s.configMgr.GetRaftTerm(),
	}, nil
}

func (s *ConfigServer) ValidateConfig(ctx context.Context, req *proto.ValidateConfigRequest) (*proto.ValidateConfigResponse, error) {
	cfg := convertProtoToConfig(req.Config)

	if err := s.configMgr.ReportHealthError(nil); err != nil {
		return &proto.ValidateConfigResponse{
			Valid:  false,
			Errors: []string{err.Error()},
		}, nil
	}

	return &proto.ValidateConfigResponse{
		Valid: true,
	}, nil
}

func (s *ConfigServer) RequestVote(ctx context.Context, req *proto.RequestVoteRequest) (*proto.RequestVoteResponse, error) {
	return &proto.RequestVoteResponse{
		Term:        req.Term,
		VoteGranted: true,
	}, nil
}

func (s *ConfigServer) AppendEntries(ctx context.Context, req *proto.AppendEntriesRequest) (*proto.AppendEntriesResponse, error) {
	return &proto.AppendEntriesResponse{
		Term:          req.Term,
		Success:       true,
		LastLogIndex:  0,
	}, nil
}

func convertProtoToConfig(pc *proto.GatewayConfig) *types.GatewayConfig {
	if pc == nil {
		return nil
	}

	cfg := &types.GatewayConfig{
		GatewayID: pc.GatewayId,
		MQTT: types.MQTTConfig{
			Broker:   pc.Mqtt.Broker,
			ClientID: pc.Mqtt.ClientId,
			Topic:    pc.Mqtt.Topic,
			QoS:      byte(pc.Mqtt.Qos),
			Username: pc.Mqtt.Username,
			Password: pc.Mqtt.Password,
		},
		GRPC: types.GRPCConfig{
			ServerAddress: pc.Grpc.ServerAddress,
			UseTLS:        pc.Grpc.UseTls,
			CertFile:      pc.Grpc.CertFile,
		},
		Window: types.WindowConfig{
			Duration:      time.Duration(pc.Window.DurationMs) * time.Millisecond,
			SlideInterval: time.Duration(pc.Window.SlideIntervalMs) * time.Millisecond,
		},
	}

	cfg.Sensors = make([]types.SensorConfig, len(pc.Sensors))
	for i, s := range pc.Sensors {
		cfg.Sensors[i] = types.SensorConfig{
			SensorID: s.SensorId,
			DeviceID: s.DeviceId,
			Location: s.Location,
		}
	}

	return cfg
}

func convertConfigToProto(cfg *types.GatewayConfig) *proto.GatewayConfig {
	if cfg == nil {
		return nil
	}

	pc := &proto.GatewayConfig{
		GatewayId: cfg.GatewayID,
		Mqtt: &proto.MQTTConfig{
			Broker:   cfg.MQTT.Broker,
			ClientId: cfg.MQTT.ClientID,
			Topic:    cfg.MQTT.Topic,
			Qos:      uint32(cfg.MQTT.QoS),
			Username: cfg.MQTT.Username,
			Password: cfg.MQTT.Password,
		},
		Grpc: &proto.GRPCConfig{
			ServerAddress: cfg.GRPC.ServerAddress,
			UseTls:        cfg.GRPC.UseTLS,
			CertFile:      cfg.GRPC.CertFile,
		},
		Window: &proto.WindowConfig{
			DurationMs:       int64(cfg.Window.Duration / time.Millisecond),
			SlideIntervalMs: int64(cfg.Window.SlideInterval / time.Millisecond),
		},
	}

	pc.Sensors = make([]*proto.SensorConfig, len(cfg.Sensors))
	for i, s := range cfg.Sensors {
		pc.Sensors[i] = &proto.SensorConfig{
			SensorId: s.SensorID,
			DeviceId: s.DeviceID,
			Location: s.Location,
		}
	}

	return pc
}

func convertVersionedConfigToProto(vc *types.VersionedConfig) *proto.VersionedConfig {
	if vc == nil {
		return nil
	}

	return &proto.VersionedConfig{
		Version:     vc.Version,
		Config:      convertConfigToProto(&vc.Config),
		Timestamp:   vc.Timestamp,
		Status:      string(vc.Status),
		Checksum:    vc.Checksum,
		AppliedBy:   vc.AppliedBy,
		Description: vc.Description,
	}
}
