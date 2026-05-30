package config

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"edge-gateway/internal/raft"
	"edge-gateway/internal/types"
)

type Manager struct {
	mu             sync.RWMutex
	config         *types.GatewayConfig
	configPath     string
	snapshotDir    string
	onChange       func(*types.GatewayConfig)

	snapshotMgr    *SnapshotManager
	healthChecker  *HealthChecker
	raftNode       *raft.Node

	currentVersion uint64
	verifyTimeout  time.Duration
	autoRollback   bool
}

type ManagerOption func(*Manager)

func WithSnapshotDir(dir string) ManagerOption {
	return func(m *Manager) {
		m.snapshotDir = dir
	}
}

func WithAutoRollback(enabled bool) ManagerOption {
	return func(m *Manager) {
		m.autoRollback = enabled
	}
}

func WithVerifyTimeout(timeout time.Duration) ManagerOption {
	return func(m *Manager) {
		m.verifyTimeout = timeout
	}
}

func WithRaft(nodeID, address string, peers []string) ManagerOption {
	return func(m *Manager) {
		m.raftNode = raft.NewNode(nodeID, address, m.snapshotDir, peers)
	}
}

func NewManager(configPath string, opts ...ManagerOption) *Manager {
	m := &Manager{
		configPath:    configPath,
		snapshotDir:   "data/snapshots",
		verifyTimeout: 30 * time.Second,
		autoRollback:  true,
	}

	for _, opt := range opts {
		opt(m)
	}

	m.snapshotMgr = NewSnapshotManager(m.snapshotDir, 20)
	m.healthChecker = NewHealthChecker(3, 5*time.Second)

	return m
}

func (m *Manager) Init(ctx context.Context) error {
	if err := m.snapshotMgr.Init(); err != nil {
		return fmt.Errorf("init snapshot manager: %w", err)
	}

	cfg, err := m.loadFromFile()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	m.config = cfg

	if applied, ok := m.snapshotMgr.GetAppliedSnapshot(); ok {
		m.config = &applied.Config
		m.currentVersion = applied.Version
		log.Printf("Using last applied config version %d", m.currentVersion)
	} else {
		vc, err := m.snapshotMgr.CreateSnapshot(cfg, "Initial config", "system")
		if err != nil {
			log.Printf("Warning: failed to create initial snapshot: %v", err)
		} else {
			m.snapshotMgr.UpdateStatus(vc.Version, types.ConfigStatusApplied)
			m.currentVersion = vc.Version
		}
	}

	if m.raftNode != nil {
		m.raftNode.SetOnApply(m.onRaftApply)
		if err := m.raftNode.Start(ctx); err != nil {
			return fmt.Errorf("start raft node: %w", err)
		}
	}

	m.healthChecker.SetOnFailure(m.onHealthFailure)
	m.healthChecker.SetOnRecover(m.onHealthRecover)
	go m.healthChecker.Start(ctx)

	log.Printf("Config manager initialized, version: %d", m.currentVersion)
	return nil
}

func (m *Manager) loadFromFile() (*types.GatewayConfig, error) {
	v := newViper()
	v.SetConfigFile(m.configPath)
	v.SetConfigType("yaml")

	if err := v.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}

	var cfg types.GatewayConfig
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("unmarshal config: %w", err)
	}

	duration, err := time.ParseDuration(v.GetString("window.duration"))
	if err != nil {
		return nil, fmt.Errorf("parse window duration: %w", err)
	}
	cfg.Window.Duration = duration

	slideInterval, err := time.ParseDuration(v.GetString("window.slide_interval"))
	if err != nil {
		return nil, fmt.Errorf("parse slide interval: %w", err)
	}
	cfg.Window.SlideInterval = slideInterval

	return &cfg, nil
}

func (m *Manager) Get() *types.GatewayConfig {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.config
}

func (m *Manager) GetVersion() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.currentVersion
}

func (m *Manager) Watch(onChange func(*types.GatewayConfig)) {
	m.mu.Lock()
	m.onChange = onChange
	m.mu.Unlock()
}

func (m *Manager) PushConfig(config *types.GatewayConfig, description string, source string) (*types.VersionedConfig, error) {
	if err := m.healthChecker.VerifyConfig(context.Background(), config); err != nil {
		return nil, fmt.Errorf("config verification failed: %w", err)
	}

	if m.raftNode != nil && m.raftNode.IsLeader() {
		if err := m.raftNode.ProposeConfig(config); err != nil {
			return nil, fmt.Errorf("raft propose failed: %w", err)
		}
	}

	vc, err := m.snapshotMgr.CreateSnapshot(config, description, source)
	if err != nil {
		return nil, fmt.Errorf("create snapshot: %w", err)
	}

	if err := m.applyConfig(vc); err != nil {
		m.snapshotMgr.UpdateStatus(vc.Version, types.ConfigStatusFailed)
		return nil, fmt.Errorf("apply config: %w", err)
	}

	return vc, nil
}

func (m *Manager) applyConfig(vc *types.VersionedConfig) error {
	m.snapshotMgr.UpdateStatus(vc.Version, types.ConfigStatusVerifying)

	m.healthChecker.EnterRecoveryMode()

	if err := m.healthChecker.VerifyConfig(context.Background(), &vc.Config); err != nil {
		log.Printf("Config verification failed: %v", err)
		m.snapshotMgr.UpdateStatus(vc.Version, types.ConfigStatusFailed)

		if m.autoRollback {
			log.Printf("Initiating auto-rollback due to verification failure")
			if rbVC, err := m.RollbackToLastApplied(); err != nil {
				log.Printf("Auto-rollback failed: %v", err)
			} else {
				log.Printf("Auto-rollback successful to version %d", rbVC.Version)
			}
		}
		return err
	}

	m.mu.Lock()
	m.config = &vc.Config
	m.currentVersion = vc.Version
	onChange := m.onChange
	m.mu.Unlock()

	m.snapshotMgr.UpdateStatus(vc.Version, types.ConfigStatusApplied)

	if onChange != nil {
		go onChange(m.config)
	}

	log.Printf("Config version %d applied successfully", vc.Version)
	return nil
}

func (m *Manager) onRaftApply(config *types.GatewayConfig) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	vc, err := m.snapshotMgr.CreateSnapshot(config, "Raft sync", "raft")
	if err != nil {
		return err
	}

	m.config = config
	m.currentVersion = vc.Version
	m.snapshotMgr.UpdateStatus(vc.Version, types.ConfigStatusApplied)

	log.Printf("Config applied via Raft: version %d", vc.Version)
	return nil
}

func (m *Manager) onHealthFailure(err error) {
	log.Printf("Health check failed: %v", err)

	if m.autoRollback {
		log.Printf("Initiating auto-rollback due to health check failure")
		if vc, err := m.RollbackToLastApplied(); err != nil {
			log.Printf("Auto-rollback failed: %v", err)
		} else {
			log.Printf("Auto-rollback successful to version %d", vc.Version)
		}
	}
}

func (m *Manager) onHealthRecover() {
	log.Printf("Health check recovered")
}

func (m *Manager) Rollback(version uint64) (*types.VersionedConfig, error) {
	vc, err := m.snapshotMgr.Rollback(version)
	if err != nil {
		return nil, fmt.Errorf("rollback snapshot: %w", err)
	}

	if err := m.applyConfig(vc); err != nil {
		return nil, fmt.Errorf("apply rolled back config: %w", err)
	}

	vc.Status = types.ConfigStatusRolledBack
	m.snapshotMgr.UpdateStatus(version, types.ConfigStatusRolledBack)

	log.Printf("Rolled back to version %d", version)
	return vc, nil
}

func (m *Manager) RollbackToLastApplied() (*types.VersionedConfig, error) {
	vc, err := m.snapshotMgr.RollbackToLastApplied()
	if err != nil {
		return nil, fmt.Errorf("rollback to last applied: %w", err)
	}

	if err := m.applyConfig(vc); err != nil {
		return nil, fmt.Errorf("apply rolled back config: %w", err)
	}

	log.Printf("Rolled back to last applied version %d", vc.Version)
	return vc, nil
}

func (m *Manager) ListConfigs() []*types.VersionedConfig {
	return m.snapshotMgr.ListSnapshots()
}

func (m *Manager) GetConfig(version uint64) (*types.VersionedConfig, bool) {
	return m.snapshotMgr.GetSnapshot(version)
}

func (m *Manager) IsHealthy() bool {
	return m.healthChecker.IsHealthy()
}

func (m *Manager) GetHealthStatus() types.HealthStatus {
	return m.healthChecker.GetStatus()
}

func (m *Manager) ReportHealthError(err error) {
	m.healthChecker.ReportError(err)
}

func (m *Manager) ReportHealthSuccess() {
	m.healthChecker.ReportSuccess()
}

func (m *Manager) AddHealthCheckHandler(handler HealthCheckHandler) {
	m.healthChecker.AddCheckHandler(handler)
}

func (m *Manager) GetRaftState() types.RaftNodeState {
	if m.raftNode == nil {
		return ""
	}
	return m.raftNode.GetState()
}

func (m *Manager) GetRaftTerm() uint64 {
	if m.raftNode == nil {
		return 0
	}
	return m.raftNode.GetTerm()
}

func (m *Manager) Close() error {
	if m.raftNode != nil {
		m.raftNode.Stop()
	}
	return nil
}
