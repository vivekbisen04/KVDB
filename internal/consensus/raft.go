package consensus

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kvdb/kvdb/internal/network"
	"github.com/kvdb/kvdb/pkg/protocol"
)

type NodeState int

const (
	Follower NodeState = iota
	Candidate
	Leader
)

type Node struct {
	id              string
	state           NodeState
	currentTerm     uint64
	votedFor        string
	log             []*protocol.LogEntry
	commitIndex     uint64
	lastApplied     uint64
	nextIndex       map[string]uint64
	matchIndex      map[string]uint64
	peers           []string
	client          *network.Client
	mu              sync.RWMutex
	electionTimeout time.Duration
	heartbeatTick   time.Duration
	lastHeartbeat   time.Time
	votes           int
	ctx             context.Context
	cancel          context.CancelFunc
	wg              sync.WaitGroup
	applyCh         chan *protocol.LogEntry
	leaderID        string
}

type Config struct {
	NodeID            string
	Peers             []string
	ElectionTimeout   time.Duration
	HeartbeatInterval time.Duration
	Client            *network.Client
}

func NewNode(config Config) *Node {
	ctx, cancel := context.WithCancel(context.Background())

	node := &Node{
		id:              config.NodeID,
		state:           Follower,
		peers:           config.Peers,
		client:          config.Client,
		electionTimeout: config.ElectionTimeout,
		heartbeatTick:   config.HeartbeatInterval,
		lastHeartbeat:   time.Now(),
		nextIndex:       make(map[string]uint64),
		matchIndex:      make(map[string]uint64),
		ctx:             ctx,
		cancel:          cancel,
		applyCh:         make(chan *protocol.LogEntry, 1000),
	}

	for _, peer := range config.Peers {
		node.nextIndex[peer] = 1
		node.matchIndex[peer] = 0
	}

	return node
}

func (n *Node) Start() {
	n.wg.Add(1)
	go n.electionLoop()

	n.wg.Add(1)
	go n.applyLoop()
}

func (n *Node) Stop() {
	n.cancel()
	n.wg.Wait()
	close(n.applyCh)
}

func (n *Node) electionLoop() {
	defer n.wg.Done()

	for {
		select {
		case <-n.ctx.Done():
			return
		default:
		}

		n.mu.RLock()
		state := n.state
		n.mu.RUnlock()

		switch state {
		case Follower:
			n.runFollower()
		case Candidate:
			n.runCandidate()
		case Leader:
			n.runLeader()
		}
	}
}

func (n *Node) runFollower() {
	timeout := n.randomElectionTimeout()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-n.ctx.Done():
			return
		case <-timer.C:
			n.mu.Lock()
			if time.Since(n.lastHeartbeat) >= timeout {
				log.Printf("Node %s: Election timeout, becoming candidate", n.id)
				n.state = Candidate
				n.mu.Unlock()
				return
			}
			n.mu.Unlock()
			timer.Reset(n.randomElectionTimeout())
		}
	}
}

func (n *Node) runCandidate() {
	n.mu.Lock()
	n.currentTerm++
	n.votedFor = n.id
	n.votes = 1
	term := n.currentTerm
	n.mu.Unlock()

	log.Printf("Node %s: Starting election for term %d", n.id, term)

	voteReqs := make(chan bool, len(n.peers))

	for _, peer := range n.peers {
		go func(peerID string) {
			req := &protocol.Request{
				Operation: protocol.OpGet,
			}

			resp, err := n.client.SendRequest(req)
			if err != nil {
				voteReqs <- false
				return
			}

			voteReqs <- resp.Status == protocol.StatusOK
		}(peer)
	}

	timeout := time.NewTimer(n.randomElectionTimeout())
	defer timeout.Stop()

	majority := len(n.peers)/2 + 1

	for {
		select {
		case <-n.ctx.Done():
			return
		case voteGranted := <-voteReqs:
			if voteGranted {
				n.mu.Lock()
				n.votes++
				votes := n.votes
				n.mu.Unlock()

				if votes >= majority {
					log.Printf("Node %s: Won election for term %d with %d votes", n.id, term, votes)
					n.becomeLeader()
					return
				}
			}
		case <-timeout.C:
			log.Printf("Node %s: Election timeout, restarting election", n.id)
			return
		}
	}
}

func (n *Node) runLeader() {
	log.Printf("Node %s: Became leader for term %d", n.id, n.currentTerm)

	n.mu.Lock()
	for peer := range n.nextIndex {
		n.nextIndex[peer] = uint64(len(n.log)) + 1
		n.matchIndex[peer] = 0
	}
	n.mu.Unlock()

	ticker := time.NewTicker(n.heartbeatTick)
	defer ticker.Stop()

	for {
		select {
		case <-n.ctx.Done():
			return
		case <-ticker.C:
			n.sendHeartbeats()
		}
	}
}

func (n *Node) sendHeartbeats() {
	for _, peer := range n.peers {
		go func(peerID string) {
			req := &protocol.Request{
				Operation: protocol.OpGet,
			}

			_, err := n.client.SendRequest(req)
			if err != nil {
				log.Printf("Failed to send heartbeat to %s: %v", peerID, err)
			}
		}(peer)
	}
}

func (n *Node) becomeLeader() {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.state = Leader
	n.leaderID = n.id

	for peer := range n.nextIndex {
		n.nextIndex[peer] = uint64(len(n.log)) + 1
		n.matchIndex[peer] = 0
	}
}

func (n *Node) randomElectionTimeout() time.Duration {
	min := n.electionTimeout
	max := n.electionTimeout * 2
	return min + time.Duration(rand.Int63n(int64(max-min)))
}

func (n *Node) HandleVoteRequest(req *protocol.VoteRequest) *protocol.VoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	response := &protocol.VoteResponse{
		Term:        n.currentTerm,
		VoteGranted: false,
		NodeID:      n.id,
	}

	if req.Term < n.currentTerm {
		return response
	}

	if req.Term > n.currentTerm {
		n.currentTerm = req.Term
		n.votedFor = ""
		n.state = Follower
	}

	if (n.votedFor == "" || n.votedFor == req.CandidateID) &&
		n.isLogUpToDate(req.LastLogIndex, req.LastLogTerm) {
		n.votedFor = req.CandidateID
		n.lastHeartbeat = time.Now()
		response.VoteGranted = true
		log.Printf("Node %s: Voted for %s in term %d", n.id, req.CandidateID, req.Term)
	}

	response.Term = n.currentTerm
	return response
}

func (n *Node) HandleAppendEntries(req *protocol.AppendEntries) *protocol.AppendEntriesResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.lastHeartbeat = time.Now()

	response := &protocol.AppendEntriesResponse{
		Term:    n.currentTerm,
		Success: false,
		NodeID:  n.id,
	}

	if req.Term < n.currentTerm {
		return response
	}

	if req.Term > n.currentTerm {
		n.currentTerm = req.Term
		n.votedFor = ""
	}

	n.state = Follower
	n.leaderID = req.LeaderID

	if req.PrevLogIndex > 0 {
		if req.PrevLogIndex > uint64(len(n.log)) ||
			n.log[req.PrevLogIndex-1].Term != req.PrevLogTerm {
			return response
		}
	}

	if len(req.Entries) > 0 {
		n.log = n.log[:req.PrevLogIndex]
		for _, entry := range req.Entries {
			logEntry := &protocol.LogEntry{
				Index:     entry.Index,
				Term:      entry.Term,
				Operation: entry.Operation,
				Key:       entry.Key,
				Value:     entry.Value,
				Timestamp: entry.Timestamp,
			}
			n.log = append(n.log, logEntry)
		}
	}

	if req.LeaderCommit > n.commitIndex {
		n.commitIndex = min(req.LeaderCommit, uint64(len(n.log)))
	}

	response.Success = true
	response.MatchIndex = uint64(len(n.log))
	response.Term = n.currentTerm

	return response
}

func (n *Node) isLogUpToDate(lastLogIndex, lastLogTerm uint64) bool {
	if len(n.log) == 0 {
		return true
	}

	myLastIndex := uint64(len(n.log))
	myLastTerm := n.log[myLastIndex-1].Term

	if lastLogTerm > myLastTerm {
		return true
	}
	if lastLogTerm == myLastTerm && lastLogIndex >= myLastIndex {
		return true
	}

	return false
}

func (n *Node) AppendEntry(operation protocol.OperationType, key string, value []byte) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.state != Leader {
		return fmt.Errorf("not leader")
	}

	entry := &protocol.LogEntry{
		Index:     uint64(len(n.log)) + 1,
		Term:      n.currentTerm,
		Operation: operation,
		Key:       key,
		Value:     value,
		Timestamp: time.Now(),
	}

	n.log = append(n.log, entry)
	return nil
}

func (n *Node) applyLoop() {
	defer n.wg.Done()

	for {
		select {
		case <-n.ctx.Done():
			return
		case entry := <-n.applyCh:
			if entry != nil {
				log.Printf("Applied entry: %s = %s", entry.Key, string(entry.Value))
				atomic.AddUint64(&n.lastApplied, 1)
			}
		}
	}
}

func (n *Node) IsLeader() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.state == Leader
}

func (n *Node) GetLeaderID() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.leaderID
}

func (n *Node) GetStats() map[string]interface{} {
	n.mu.RLock()
	defer n.mu.RUnlock()

	return map[string]interface{}{
		"node_id":       n.id,
		"state":         n.state,
		"current_term":  n.currentTerm,
		"leader_id":     n.leaderID,
		"log_length":    len(n.log),
		"commit_index":  n.commitIndex,
		"last_applied":  atomic.LoadUint64(&n.lastApplied),
	}
}

func min(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}