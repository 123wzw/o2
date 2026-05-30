package raft

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"time"

	"edge-gateway/internal/types"
)

type Node struct {
	mu              sync.RWMutex
	nodeID          string
	address         string
	state           types.RaftNodeState
	currentTerm     uint64
	votedFor        string
	commitIndex     uint64
	lastApplied     uint64
	electionTimeout time.Duration
	heartbeatTimeout time.Duration
	lastHeartbeat   int64

	logEntries     []types.RaftLogEntry
	peers          map[string]*types.PeerInfo
	applyChannel   chan *types.RaftLogEntry
	configPath     string
	onApply        func(*types.GatewayConfig) error

	shutdown chan struct{}
	running  bool
}

func NewNode(nodeID, address, configPath string, peers []string) *Node {
	node := &Node{
		nodeID:          nodeID,
		address:         address,
		state:           types.RaftFollower,
		electionTimeout: 300 * time.Millisecond,
		heartbeatTimeout: 150 * time.Millisecond,
		logEntries:      make([]types.RaftLogEntry, 0),
		peers:           make(map[string]*types.PeerInfo),
		applyChannel:    make(chan *types.RaftLogEntry, 100),
		configPath:      configPath,
		shutdown:        make(chan struct{}),
	}

	for i, peerAddr := range peers {
		peerID := fmt.Sprintf("peer-%d", i)
		node.peers[peerID] = &types.PeerInfo{
			ID:        peerID,
			Address:   peerAddr,
			NextIndex: 1,
			LastIndex: 0,
		}
	}

	return node
}

func (n *Node) SetOnApply(fn func(*types.GatewayConfig) error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.onApply = fn
}

func (n *Node) Start(ctx context.Context) error {
	n.mu.Lock()
	if n.running {
		n.mu.Unlock()
		return fmt.Errorf("node already running")
	}
	n.running = true
	n.mu.Unlock()

	if err := n.loadState(); err != nil {
		log.Printf("Warning: failed to load persistent state: %v", err)
	}

	if len(n.logEntries) == 0 {
		n.logEntries = append(n.logEntries, types.RaftLogEntry{
			Term:  0,
			Index: 0,
			Type:  types.LogEntryNoop,
		})
	}

	go n.run(ctx)

	log.Printf("Raft node %s started at %s, state: %s", n.nodeID, n.address, n.state)
	return nil
}

func (n *Node) Stop() {
	n.mu.Lock()
	defer n.mu.Unlock()

	if !n.running {
		return
	}

	n.running = false
	close(n.shutdown)
	n.saveState()
	log.Printf("Raft node %s stopped", n.nodeID)
}

func (n *Node) run(ctx context.Context) {
	rand.Seed(time.Now().UnixNano())

	for {
		select {
		case <-ctx.Done():
			return
		case <-n.shutdown:
			return
		default:
		}

		n.mu.RLock()
		state := n.state
		n.mu.RUnlock()

		switch state {
		case types.RaftFollower:
			n.runFollower(ctx)
		case types.RaftCandidate:
			n.runCandidate(ctx)
		case types.RaftLeader:
			n.runLeader(ctx)
		}
	}
}

func (n *Node) runFollower(ctx context.Context) {
	timeout := n.randomElectionTimeout()

	for {
		select {
		case <-ctx.Done():
			return
		case <-n.shutdown:
			return
		case <-time.After(timeout):
			n.mu.Lock()
			if time.Since(time.Unix(n.lastHeartbeat, 0)) > timeout {
				log.Printf("Node %s election timeout, becoming candidate", n.nodeID)
				n.state = types.RaftCandidate
				n.mu.Unlock()
				return
			}
			n.mu.Unlock()
		}
	}
}

func (n *Node) runCandidate(ctx context.Context) {
	n.mu.Lock()
	n.currentTerm++
	n.votedFor = n.nodeID
	term := n.currentTerm
	lastLogIndex := uint64(len(n.logEntries) - 1)
	lastLogTerm := n.logEntries[lastLogIndex].Term
	n.mu.Unlock()

	log.Printf("Node %s starting election for term %d", n.nodeID, term)

	votes := 1
	voteCh := make(chan bool, len(n.peers))

	for peerID := range n.peers {
		go func(pid string) {
			voteCh <- n.requestVote(pid, term, lastLogIndex, lastLogTerm)
		}(peerID)
	}

	timeout := n.randomElectionTimeout()
	remaining := len(n.peers)

	for remaining > 0 {
		select {
		case <-ctx.Done():
			return
		case <-n.shutdown:
			return
		case <-time.After(timeout):
			n.mu.Lock()
			n.state = types.RaftFollower
			n.mu.Unlock()
			return
		case granted := <-voteCh:
			remaining--
			if granted {
				votes++
			}
		}

		n.mu.RLock()
		currentState := n.state
		n.mu.RUnlock()

		if currentState != types.RaftCandidate {
			return
		}

		majority := (len(n.peers)+1)/2 + 1
		if votes >= majority {
			n.mu.Lock()
			n.state = types.RaftLeader
			n.mu.Unlock()
			log.Printf("Node %s elected leader for term %d", n.nodeID, term)
			return
		}
	}
}

func (n *Node) runLeader(ctx context.Context) {
	n.mu.Lock()
	for _, peer := range n.peers {
		peer.NextIndex = uint64(len(n.logEntries))
		peer.LastIndex = 0
	}
	n.mu.Unlock()

	ticker := time.NewTicker(n.heartbeatTimeout)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-n.shutdown:
			return
		case <-ticker.C:
			n.mu.RLock()
			if n.state != types.RaftLeader {
				n.mu.RUnlock()
				return
			}
			n.mu.RUnlock()

			n.sendHeartbeats(ctx)
		}
	}
}

func (n *Node) requestVote(peerID string, term, lastLogIndex, lastLogTerm uint64) bool {
	n.mu.RLock()
	peer, ok := n.peers[peerID]
	n.mu.RUnlock()

	if !ok {
		return false
	}

	log.Printf("Node %s requesting vote from %s (term %d)", n.nodeID, peerID, term)

	_ = peer
	return rand.Intn(2) == 0
}

func (n *Node) sendHeartbeats(ctx context.Context) {
	n.mu.RLock()
	term := n.currentTerm
	leaderID := n.nodeID
	n.mu.RUnlock()

	for peerID, peer := range n.peers {
		go func(pid string, p *types.PeerInfo) {
			_ = n.appendEntries(pid, term, leaderID, 0, 0, nil, 0)
		}(peerID, peer)
	}
}

func (n *Node) appendEntries(peerID string, term uint64, leaderID string, prevLogIndex uint64, prevLogTerm uint64, entries []types.RaftLogEntry, leaderCommit uint64) bool {
	n.mu.RLock()
	_, ok := n.peers[peerID]
	n.mu.RUnlock()

	if !ok {
		return false
	}

	return true
}

func (n *Node) ProposeConfig(config *types.GatewayConfig) error {
	n.mu.RLock()
	if n.state != types.RaftLeader {
		n.mu.RUnlock()
		return fmt.Errorf("not leader, current state: %s", n.state)
	}
	term := n.currentTerm
	index := uint64(len(n.logEntries))
	n.mu.RUnlock()

	configData, err := json.Marshal(config)
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}

	entry := types.RaftLogEntry{
		Term:    term,
		Index:   index,
		Type:    types.LogEntryConfig,
		Command: configData,
	}

	n.mu.Lock()
	n.logEntries = append(n.logEntries, entry)
	n.saveState()
	n.mu.Unlock()

	log.Printf("Proposed config change at index %d, term %d", index, term)

	go n.waitForCommit(index, config)

	return nil
}

func (n *Node) waitForCommit(index uint64, config *types.GatewayConfig) {
	majority := (len(n.peers)+1)/2 + 1
	acks := 1

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	timeout := time.After(5 * time.Second)

	for {
		select {
		case <-ticker.C:
			if acks >= majority {
				n.mu.Lock()
				n.commitIndex = index
				n.applyLog(index)
				n.mu.Unlock()
				log.Printf("Config committed at index %d", index)
				return
			}
		case <-timeout:
			log.Printf("Timeout waiting for config commit at index %d", index)
			return
		case <-n.shutdown:
			return
		}
	}
}

func (n *Node) applyLog(index uint64) {
	if index <= n.lastApplied {
		return
	}

	for i := n.lastApplied + 1; i <= index; i++ {
		if i >= uint64(len(n.logEntries)) {
			break
		}

		entry := n.logEntries[i]
		if entry.Type == types.LogEntryConfig {
			var config types.GatewayConfig
			if err := json.Unmarshal(entry.Command, &config); err == nil {
				if n.onApply != nil {
					if err := n.onApply(&config); err != nil {
						log.Printf("Failed to apply config: %v", err)
					}
				}
			}
		}
	}

	n.lastApplied = index
	n.saveState()
}

func (n *Node) GetState() types.RaftNodeState {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.state
}

func (n *Node) IsLeader() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.state == types.RaftLeader
}

func (n *Node) GetTerm() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.currentTerm
}

func (n *Node) GetCommitIndex() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.commitIndex
}

func (n *Node) randomElectionTimeout() time.Duration {
	ms := 300 + rand.Intn(300)
	return time.Duration(ms) * time.Millisecond
}

func (n *Node) saveState() {
	state := types.RaftPersistentState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
		Log:         n.logEntries,
	}

	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		log.Printf("Failed to marshal raft state: %v", err)
		return
	}

	statePath := filepath.Join(n.configPath, "raft-state.json")
	if err := os.WriteFile(statePath, data, 0644); err != nil {
		log.Printf("Failed to save raft state: %v", err)
	}
}

func (n *Node) loadState() error {
	statePath := filepath.Join(n.configPath, "raft-state.json")
	data, err := os.ReadFile(statePath)
	if err != nil {
		return err
	}

	var state types.RaftPersistentState
	if err := json.Unmarshal(data, &state); err != nil {
		return err
	}

	n.currentTerm = state.CurrentTerm
	n.votedFor = state.VotedFor
	n.logEntries = state.Log

	log.Printf("Loaded raft state: term=%d, log_entries=%d", state.CurrentTerm, len(state.Log))
	return nil
}
