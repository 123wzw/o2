package config

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"edge-gateway/internal/types"
)

type SnapshotManager struct {
	mu            sync.RWMutex
	snapshotDir   string
	maxSnapshots  int
	snapshots     []*types.VersionedConfig
	currentVersion uint64
}

func NewSnapshotManager(snapshotDir string, maxSnapshots int) *SnapshotManager {
	if maxSnapshots <= 0 {
		maxSnapshots = 10
	}
	return &SnapshotManager{
		snapshotDir:  snapshotDir,
		maxSnapshots: maxSnapshots,
		snapshots:    make([]*types.VersionedConfig, 0),
	}
}

func (sm *SnapshotManager) Init() error {
	if err := os.MkdirAll(sm.snapshotDir, 0755); err != nil {
		return fmt.Errorf("create snapshot dir: %w", err)
	}

	if err := sm.loadSnapshots(); err != nil {
		return fmt.Errorf("load snapshots: %w", err)
	}

	if len(sm.snapshots) > 0 {
		sm.currentVersion = sm.snapshots[len(sm.snapshots)-1].Version
	}

	return nil
}

func (sm *SnapshotManager) loadSnapshots() error {
	files, err := filepath.Glob(filepath.Join(sm.snapshotDir, "config-*.json"))
	if err != nil {
		return err
	}

	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			continue
		}

		var vc types.VersionedConfig
		if err := json.Unmarshal(data, &vc); err != nil {
			continue
		}

		sm.snapshots = append(sm.snapshots, &vc)
	}

	sort.Slice(sm.snapshots, func(i, j int) bool {
		return sm.snapshots[i].Version < sm.snapshots[j].Version
	})

	return nil
}

func (sm *SnapshotManager) CreateSnapshot(config *types.GatewayConfig, description string, appliedBy string) (*types.VersionedConfig, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	sm.currentVersion++

	vc := &types.VersionedConfig{
		Version:     sm.currentVersion,
		Config:      *config,
		Timestamp:   time.Now().Unix(),
		Status:      types.ConfigStatusPending,
		AppliedBy:   appliedBy,
		Description: description,
	}
	vc.Checksum = vc.ComputeChecksum()

	filename := filepath.Join(sm.snapshotDir, fmt.Sprintf("config-%d.json", vc.Version))
	data, err := json.MarshalIndent(vc, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal snapshot: %w", err)
	}

	if err := os.WriteFile(filename, data, 0644); err != nil {
		return nil, fmt.Errorf("write snapshot: %w", err)
	}

	sm.snapshots = append(sm.snapshots, vc)
	sm.pruneSnapshots()

	return vc, nil
}

func (sm *SnapshotManager) pruneSnapshots() {
	if len(sm.snapshots) <= sm.maxSnapshots {
		return
	}

	removeCount := len(sm.snapshots) - sm.maxSnapshots
	for i := 0; i < removeCount; i++ {
		filename := filepath.Join(sm.snapshotDir, fmt.Sprintf("config-%d.json", sm.snapshots[i].Version))
		os.Remove(filename)
	}
	sm.snapshots = sm.snapshots[removeCount:]
}

func (sm *SnapshotManager) GetSnapshot(version uint64) (*types.VersionedConfig, bool) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	for _, s := range sm.snapshots {
		if s.Version == version {
			return s, true
		}
	}
	return nil, false
}

func (sm *SnapshotManager) GetLatestSnapshot() (*types.VersionedConfig, bool) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	if len(sm.snapshots) == 0 {
		return nil, false
	}
	return sm.snapshots[len(sm.snapshots)-1], true
}

func (sm *SnapshotManager) GetAppliedSnapshot() (*types.VersionedConfig, bool) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	for i := len(sm.snapshots) - 1; i >= 0; i-- {
		if sm.snapshots[i].Status == types.ConfigStatusApplied {
			return sm.snapshots[i], true
		}
	}
	return nil, false
}

func (sm *SnapshotManager) UpdateStatus(version uint64, status types.ConfigStatus) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	for _, s := range sm.snapshots {
		if s.Version == version {
			s.Status = status
			filename := filepath.Join(sm.snapshotDir, fmt.Sprintf("config-%d.json", version))
			data, _ := json.MarshalIndent(s, "", "  ")
			os.WriteFile(filename, data, 0644)
			return nil
		}
	}
	return fmt.Errorf("snapshot %d not found", version)
}

func (sm *SnapshotManager) Rollback(toVersion uint64) (*types.VersionedConfig, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	var target *types.VersionedConfig
	for _, s := range sm.snapshots {
		if s.Version == toVersion {
			target = s
			break
		}
	}

	if target == nil {
		return nil, fmt.Errorf("version %d not found", toVersion)
	}

	sm.currentVersion++
	rollbackVC := &types.VersionedConfig{
		Version:     sm.currentVersion,
		Config:      target.Config,
		Timestamp:   time.Now().Unix(),
		Status:      types.ConfigStatusPending,
		AppliedBy:   "rollback",
		Description: fmt.Sprintf("Rollback from version %d to %d", target.Version, toVersion),
	}
	rollbackVC.Checksum = rollbackVC.ComputeChecksum()

	filename := filepath.Join(sm.snapshotDir, fmt.Sprintf("config-%d.json", rollbackVC.Version))
	data, _ := json.MarshalIndent(rollbackVC, "", "  ")
	if err := os.WriteFile(filename, data, 0644); err != nil {
		return nil, err
	}

	sm.snapshots = append(sm.snapshots, rollbackVC)
	sm.pruneSnapshots()

	return rollbackVC, nil
}

func (sm *SnapshotManager) RollbackToLastApplied() (*types.VersionedConfig, error) {
	sm.mu.RLock()
	var lastApplied *types.VersionedConfig
	for i := len(sm.snapshots) - 1; i >= 0; i-- {
		if sm.snapshots[i].Status == types.ConfigStatusApplied {
			lastApplied = sm.snapshots[i]
			break
		}
	}
	sm.mu.RUnlock()

	if lastApplied == nil {
		return nil, fmt.Errorf("no applied snapshot found")
	}

	return sm.Rollback(lastApplied.Version)
}

func (sm *SnapshotManager) ListSnapshots() []*types.VersionedConfig {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	result := make([]*types.VersionedConfig, len(sm.snapshots))
	copy(result, sm.snapshots)
	return result
}

func (sm *SnapshotManager) GetCurrentVersion() uint64 {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return sm.currentVersion
}
