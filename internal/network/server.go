package network

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kvdb/kvdb/pkg/protocol"
)

type Server struct {
	address        string
	listener       net.Listener
	connections    map[string]*Connection
	connMu         sync.RWMutex
	handler        RequestHandler
	heartbeatTick  time.Duration
	requestTimeout time.Duration
	activeConns    int64
	totalRequests  int64
	ctx            context.Context
	cancel         context.CancelFunc
	wg             sync.WaitGroup
}

type Connection struct {
	conn       net.Conn
	id         string
	lastSeen   time.Time
	mu         sync.Mutex
	writeQueue chan *protocol.Message
	closed     bool
}

type RequestHandler interface {
	HandleRequest(req *protocol.Request, connID string) *protocol.Response
	HandleHeartbeat(hb *protocol.Heartbeat, connID string)
}

type Config struct {
	Address        string
	HeartbeatTick  time.Duration
	RequestTimeout time.Duration
	WriteQueueSize int
}

func NewServer(config Config, handler RequestHandler) *Server {
	ctx, cancel := context.WithCancel(context.Background())

	return &Server{
		address:        config.Address,
		connections:    make(map[string]*Connection),
		handler:        handler,
		heartbeatTick:  config.HeartbeatTick,
		requestTimeout: config.RequestTimeout,
		ctx:            ctx,
		cancel:         cancel,
	}
}

func (s *Server) Start() error {
	listener, err := net.Listen("tcp", s.address)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", s.address, err)
	}

	s.listener = listener
	log.Printf("Server listening on %s", s.address)

	s.wg.Add(1)
	go s.heartbeatLoop()

	s.wg.Add(1)
	go s.acceptLoop()

	return nil
}

func (s *Server) Stop() error {
	s.cancel()

	if s.listener != nil {
		s.listener.Close()
	}

	s.connMu.Lock()
	for _, conn := range s.connections {
		conn.Close()
	}
	s.connMu.Unlock()

	s.wg.Wait()
	return nil
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()

	for {
		select {
		case <-s.ctx.Done():
			return
		default:
		}

		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.ctx.Done():
				return
			default:
				log.Printf("Accept error: %v", err)
				continue
			}
		}

		s.wg.Add(1)
		go s.handleConnection(conn)
	}
}

func (s *Server) handleConnection(conn net.Conn) {
	defer s.wg.Done()
	defer conn.Close()

	connID := fmt.Sprintf("%s-%d", conn.RemoteAddr().String(), time.Now().UnixNano())

	connection := &Connection{
		conn:       conn,
		id:         connID,
		lastSeen:   time.Now(),
		writeQueue: make(chan *protocol.Message, 100),
	}

	s.connMu.Lock()
	s.connections[connID] = connection
	s.connMu.Unlock()

	atomic.AddInt64(&s.activeConns, 1)
	defer func() {
		atomic.AddInt64(&s.activeConns, -1)
		s.connMu.Lock()
		delete(s.connections, connID)
		s.connMu.Unlock()
	}()

	s.wg.Add(1)
	go s.writeLoop(connection)

	for {
		select {
		case <-s.ctx.Done():
			return
		default:
		}

		conn.SetReadDeadline(time.Now().Add(s.requestTimeout))

		msg, err := protocol.DecodeMessage(conn)
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				continue
			}
			log.Printf("Error reading message from %s: %v", connID, err)
			return
		}

		atomic.AddInt64(&s.totalRequests, 1)
		connection.lastSeen = time.Now()

		s.wg.Add(1)
		go s.processMessage(connection, msg)
	}
}

func (s *Server) writeLoop(conn *Connection) {
	defer s.wg.Done()

	for {
		select {
		case <-s.ctx.Done():
			return
		case msg, ok := <-conn.writeQueue:
			if !ok {
				return
			}

			data, err := protocol.EncodeMessage(msg)
			if err != nil {
				log.Printf("Error encoding message: %v", err)
				continue
			}

			conn.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if _, err := conn.conn.Write(data); err != nil {
				log.Printf("Error writing to connection %s: %v", conn.id, err)
				return
			}
		}
	}
}

func (s *Server) processMessage(conn *Connection, msg *protocol.Message) {
	defer s.wg.Done()

	var response *protocol.Message

	switch msg.Type {
	case protocol.TypeRequest:
		req := msg.Body.(*protocol.Request)
		resp := s.handler.HandleRequest(req, conn.id)
		response = &protocol.Message{
			Type:      protocol.TypeResponse,
			RequestID: msg.RequestID,
			Timestamp: time.Now(),
			Body:      resp,
		}

	case protocol.TypeHeartbeat:
		hb := msg.Body.(*protocol.Heartbeat)
		s.handler.HandleHeartbeat(hb, conn.id)
		response = &protocol.Message{
			Type:      protocol.TypeHeartbeat,
			RequestID: msg.RequestID,
			Timestamp: time.Now(),
			Body: &protocol.Heartbeat{
				NodeID: "current-node",
			},
		}

	default:
		response = &protocol.Message{
			Type:      protocol.TypeResponse,
			RequestID: msg.RequestID,
			Timestamp: time.Now(),
			Body: &protocol.Response{
				Status:  protocol.StatusError,
				Message: "Unknown message type",
			},
		}
	}

	select {
	case conn.writeQueue <- response:
	case <-time.After(time.Second):
		log.Printf("Write queue full for connection %s", conn.id)
	case <-s.ctx.Done():
		return
	}
}

func (s *Server) heartbeatLoop() {
	defer s.wg.Done()

	ticker := time.NewTicker(s.heartbeatTick)
	defer ticker.Stop()

	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			s.checkConnections()
		}
	}
}

func (s *Server) checkConnections() {
	now := time.Now()
	timeout := 3 * s.heartbeatTick

	s.connMu.Lock()
	for id, conn := range s.connections {
		if now.Sub(conn.lastSeen) > timeout {
			log.Printf("Connection %s timed out", id)
			conn.Close()
			delete(s.connections, id)
		}
	}
	s.connMu.Unlock()
}

func (c *Connection) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.closed {
		c.closed = true
		close(c.writeQueue)
		c.conn.Close()
	}
}

func (s *Server) GetStats() map[string]interface{} {
	s.connMu.RLock()
	activeConns := len(s.connections)
	s.connMu.RUnlock()

	return map[string]interface{}{
		"active_connections": activeConns,
		"total_requests":     atomic.LoadInt64(&s.totalRequests),
		"address":            s.address,
	}
}

func (s *Server) BroadcastMessage(msg *protocol.Message) {
	s.connMu.RLock()
	defer s.connMu.RUnlock()

	for _, conn := range s.connections {
		select {
		case conn.writeQueue <- msg:
		default:
			log.Printf("Failed to broadcast to connection %s", conn.id)
		}
	}
}