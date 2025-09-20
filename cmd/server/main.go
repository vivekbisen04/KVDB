package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/kvdb/kvdb/internal/consensus"
	"github.com/kvdb/kvdb/internal/network"
	"github.com/kvdb/kvdb/internal/storage"
	"github.com/kvdb/kvdb/pkg/protocol"
)

type Server struct {
	storage    *storage.Storage
	network    *network.Server
	raftNode   *consensus.Node
	nodeID     string
	isLeader   bool
}

func (s *Server) HandleRequest(req *protocol.Request, connID string) *protocol.Response {
	switch req.Operation {
	case protocol.OpGet:
		return s.handleGet(req)
	case protocol.OpPut:
		return s.handlePut(req)
	case protocol.OpDelete:
		return s.handleDelete(req)
	case protocol.OpBeginTx:
		return s.handleBeginTx(req)
	case protocol.OpCommitTx:
		return s.handleCommitTx(req)
	case protocol.OpRollbackTx:
		return s.handleRollbackTx(req)
	case protocol.OpBatch:
		return s.handleBatch(req)
	case protocol.OpStats:
		return s.handleStats()
	default:
		return &protocol.Response{
			Status:  protocol.StatusError,
			Message: "Unknown operation",
		}
	}
}

func (s *Server) HandleHeartbeat(hb *protocol.Heartbeat, connID string) {
	log.Printf("Received heartbeat from %s", hb.NodeID)
}

func (s *Server) handleGet(req *protocol.Request) *protocol.Response {
	value, err := s.storage.Get(req.Key)
	if err != nil {
		if err == storage.ErrKeyNotFound {
			return &protocol.Response{
				Status:  protocol.StatusKeyNotFound,
				Message: "Key not found",
			}
		}
		return &protocol.Response{
			Status:  protocol.StatusError,
			Message: err.Error(),
		}
	}

	return &protocol.Response{
		Status: protocol.StatusOK,
		Value:  value.Data,
	}
}

func (s *Server) handlePut(req *protocol.Request) *protocol.Response {
	if s.raftNode != nil && !s.raftNode.IsLeader() {
		return &protocol.Response{
			Status:   protocol.StatusNotLeader,
			Message:  "Not leader",
			LeaderID: s.raftNode.GetLeaderID(),
		}
	}

	if s.raftNode != nil {
		if err := s.raftNode.AppendEntry(protocol.OpPut, req.Key, req.Value); err != nil {
			return &protocol.Response{
				Status:  protocol.StatusError,
				Message: err.Error(),
			}
		}
	}

	if err := s.storage.Put(req.Key, req.Value); err != nil {
		return &protocol.Response{
			Status:  protocol.StatusError,
			Message: err.Error(),
		}
	}

	return &protocol.Response{
		Status: protocol.StatusOK,
	}
}

func (s *Server) handleDelete(req *protocol.Request) *protocol.Response {
	if s.raftNode != nil && !s.raftNode.IsLeader() {
		return &protocol.Response{
			Status:   protocol.StatusNotLeader,
			Message:  "Not leader",
			LeaderID: s.raftNode.GetLeaderID(),
		}
	}

	if s.raftNode != nil {
		if err := s.raftNode.AppendEntry(protocol.OpDelete, req.Key, nil); err != nil {
			return &protocol.Response{
				Status:  protocol.StatusError,
				Message: err.Error(),
			}
		}
	}

	if err := s.storage.Delete(req.Key); err != nil {
		if err == storage.ErrKeyNotFound {
			return &protocol.Response{
				Status:  protocol.StatusKeyNotFound,
				Message: "Key not found",
			}
		}
		return &protocol.Response{
			Status:  protocol.StatusError,
			Message: err.Error(),
		}
	}

	return &protocol.Response{
		Status: protocol.StatusOK,
	}
}

func (s *Server) handleBeginTx(req *protocol.Request) *protocol.Response {
	tx := s.storage.BeginTransaction(req.TxID)
	if tx == nil {
		return &protocol.Response{
			Status:  protocol.StatusError,
			Message: "Failed to begin transaction",
		}
	}

	return &protocol.Response{
		Status: protocol.StatusOK,
	}
}

func (s *Server) handleCommitTx(req *protocol.Request) *protocol.Response {
	if err := s.storage.CommitTransaction(req.TxID); err != nil {
		if err == storage.ErrTransactionAbort {
			return &protocol.Response{
				Status:  protocol.StatusTxAborted,
				Message: "Transaction aborted",
			}
		}
		return &protocol.Response{
			Status:  protocol.StatusError,
			Message: err.Error(),
		}
	}

	return &protocol.Response{
		Status: protocol.StatusOK,
	}
}

func (s *Server) handleRollbackTx(req *protocol.Request) *protocol.Response {
	if err := s.storage.RollbackTransaction(req.TxID); err != nil {
		return &protocol.Response{
			Status:  protocol.StatusError,
			Message: err.Error(),
		}
	}

	return &protocol.Response{
		Status: protocol.StatusOK,
	}
}

func (s *Server) handleBatch(req *protocol.Request) *protocol.Response {
	if s.raftNode != nil && !s.raftNode.IsLeader() {
		return &protocol.Response{
			Status:   protocol.StatusNotLeader,
			Message:  "Not leader",
			LeaderID: s.raftNode.GetLeaderID(),
		}
	}

	for _, item := range req.Batch {
		switch item.Operation {
		case protocol.OpPut:
			if err := s.storage.Put(item.Key, item.Value); err != nil {
				return &protocol.Response{
					Status:  protocol.StatusError,
					Message: fmt.Sprintf("Batch operation failed on key %s: %v", item.Key, err),
				}
			}
		case protocol.OpDelete:
			if err := s.storage.Delete(item.Key); err != nil && err != storage.ErrKeyNotFound {
				return &protocol.Response{
					Status:  protocol.StatusError,
					Message: fmt.Sprintf("Batch operation failed on key %s: %v", item.Key, err),
				}
			}
		}
	}

	return &protocol.Response{
		Status: protocol.StatusOK,
	}
}

func (s *Server) handleStats() *protocol.Response {
	stats := make(map[string]interface{})
	stats["storage"] = s.storage.GetStats()
	stats["network"] = s.network.GetStats()

	if s.raftNode != nil {
		stats["raft"] = s.raftNode.GetStats()
	}

	statsBytes, _ := json.Marshal(stats)

	return &protocol.Response{
		Status: protocol.StatusOK,
		Value:  statsBytes,
		Stats:  stats,
	}
}

func main() {
	var (
		nodeID       = flag.String("node-id", "", "Node ID")
		address      = flag.String("address", ":8080", "Server address")
		peers        = flag.String("peers", "", "Comma-separated list of peer addresses")
		dataDir      = flag.String("data-dir", "./data", "Data directory")
		maxMemory    = flag.String("max-memory", "1GB", "Maximum memory usage")
		enableRaft   = flag.Bool("enable-raft", false, "Enable Raft consensus")
		enableMetrics = flag.Bool("enable-metrics", true, "Enable metrics collection")
		syncWrites   = flag.Bool("sync-writes", false, "Enable synchronous writes to WAL")
	)
	flag.Parse()

	if *nodeID == "" {
		log.Fatal("Node ID is required")
	}

	maxMem, err := parseMemorySize(*maxMemory)
	if err != nil {
		log.Fatalf("Invalid memory size: %v", err)
	}

	walPath := filepath.Join(*dataDir, *nodeID, "wal.log")

	storageConfig := storage.Config{
		MaxMemory:     maxMem,
		WALPath:       walPath,
		EnableMetrics: *enableMetrics,
		SyncWrites:    *syncWrites,
	}

	store, err := storage.NewStorage(storageConfig)
	if err != nil {
		log.Fatalf("Failed to create storage: %v", err)
	}
	defer store.Close()

	server := &Server{
		storage: store,
		nodeID:  *nodeID,
	}

	networkConfig := network.Config{
		Address:        *address,
		HeartbeatTick:  5 * time.Second,
		RequestTimeout: 30 * time.Second,
		WriteQueueSize: 1000,
	}

	netServer := network.NewServer(networkConfig, server)
	server.network = netServer

	if *enableRaft && *peers != "" {
		peerList := strings.Split(*peers, ",")
		for i, peer := range peerList {
			peerList[i] = strings.TrimSpace(peer)
		}

		client := network.NewClient(*address, 10, 10*time.Second)

		raftConfig := consensus.Config{
			NodeID:            *nodeID,
			Peers:             peerList,
			ElectionTimeout:   5 * time.Second,
			HeartbeatInterval: 1 * time.Second,
			Client:            client,
		}

		raftNode := consensus.NewNode(raftConfig)
		server.raftNode = raftNode

		raftNode.Start()
		defer raftNode.Stop()
	}

	if err := netServer.Start(); err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}
	defer netServer.Stop()

	log.Printf("KVDB Server started on %s (Node ID: %s)", *address, *nodeID)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	<-sigChan
	log.Println("Shutting down server...")
}

func parseMemorySize(size string) (int64, error) {
	if size == "" {
		return 0, nil
	}

	size = strings.ToUpper(size)
	var multiplier int64 = 1

	if strings.HasSuffix(size, "GB") {
		multiplier = 1024 * 1024 * 1024
		size = strings.TrimSuffix(size, "GB")
	} else if strings.HasSuffix(size, "MB") {
		multiplier = 1024 * 1024
		size = strings.TrimSuffix(size, "MB")
	} else if strings.HasSuffix(size, "KB") {
		multiplier = 1024
		size = strings.TrimSuffix(size, "KB")
	}

	value, err := strconv.ParseInt(size, 10, 64)
	if err != nil {
		return 0, err
	}

	return value * multiplier, nil
}