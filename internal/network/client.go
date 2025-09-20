package network

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kvdb/kvdb/pkg/protocol"
)

type Client struct {
	pool           *ConnectionPool
	requestTimeout time.Duration
	requestID      uint64
}

type ConnectionPool struct {
	address     string
	maxConns    int
	connections chan *ClientConnection
	mu          sync.Mutex
	closed      bool
}

type ClientConnection struct {
	conn         net.Conn
	mu           sync.Mutex
	lastUsed     time.Time
	pendingReqs  map[uint64]chan *protocol.Message
	reqMu        sync.RWMutex
	ctx          context.Context
	cancel       context.CancelFunc
	wg           sync.WaitGroup
}

func NewClient(address string, maxConns int, requestTimeout time.Duration) *Client {
	pool := &ConnectionPool{
		address:     address,
		maxConns:    maxConns,
		connections: make(chan *ClientConnection, maxConns),
	}

	return &Client{
		pool:           pool,
		requestTimeout: requestTimeout,
	}
}

func (c *Client) SendRequest(req *protocol.Request) (*protocol.Response, error) {
	conn, err := c.pool.Get()
	if err != nil {
		return nil, err
	}
	defer c.pool.Put(conn)

	requestID := atomic.AddUint64(&c.requestID, 1)

	msg := &protocol.Message{
		Type:      protocol.TypeRequest,
		RequestID: requestID,
		Timestamp: time.Now(),
		Body:      req,
	}

	respChan := make(chan *protocol.Message, 1)

	conn.reqMu.Lock()
	conn.pendingReqs[requestID] = respChan
	conn.reqMu.Unlock()

	defer func() {
		conn.reqMu.Lock()
		delete(conn.pendingReqs, requestID)
		conn.reqMu.Unlock()
	}()

	data, err := protocol.EncodeMessage(msg)
	if err != nil {
		return nil, err
	}

	conn.conn.SetWriteDeadline(time.Now().Add(c.requestTimeout))
	if _, err := conn.conn.Write(data); err != nil {
		return nil, err
	}

	select {
	case respMsg := <-respChan:
		return respMsg.Body.(*protocol.Response), nil
	case <-time.After(c.requestTimeout):
		return nil, fmt.Errorf("request timeout")
	case <-conn.ctx.Done():
		return nil, fmt.Errorf("connection closed")
	}
}

func (c *Client) Close() error {
	return c.pool.Close()
}

func (p *ConnectionPool) Get() (*ClientConnection, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, fmt.Errorf("connection pool closed")
	}
	p.mu.Unlock()

	select {
	case conn := <-p.connections:
		if time.Since(conn.lastUsed) > 30*time.Second {
			conn.Close()
			return p.createConnection()
		}
		return conn, nil
	default:
		return p.createConnection()
	}
}

func (p *ConnectionPool) Put(conn *ClientConnection) {
	if conn == nil {
		return
	}

	conn.lastUsed = time.Now()

	select {
	case p.connections <- conn:
	default:
		conn.Close()
	}
}

func (p *ConnectionPool) createConnection() (*ClientConnection, error) {
	conn, err := net.Dial("tcp", p.address)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())

	clientConn := &ClientConnection{
		conn:        conn,
		lastUsed:    time.Now(),
		pendingReqs: make(map[uint64]chan *protocol.Message),
		ctx:         ctx,
		cancel:      cancel,
	}

	clientConn.wg.Add(1)
	go clientConn.readLoop()

	return clientConn, nil
}

func (p *ConnectionPool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return nil
	}

	p.closed = true
	close(p.connections)

	for conn := range p.connections {
		conn.Close()
	}

	return nil
}

func (c *ClientConnection) readLoop() {
	defer c.wg.Done()
	defer c.conn.Close()

	for {
		select {
		case <-c.ctx.Done():
			return
		default:
		}

		c.conn.SetReadDeadline(time.Now().Add(30 * time.Second))

		msg, err := protocol.DecodeMessage(c.conn)
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				continue
			}
			return
		}

		c.reqMu.RLock()
		respChan, exists := c.pendingReqs[msg.RequestID]
		c.reqMu.RUnlock()

		if exists {
			select {
			case respChan <- msg:
			case <-c.ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}
}

func (c *ClientConnection) Close() {
	c.cancel()
	c.conn.Close()
	c.wg.Wait()

	c.reqMu.Lock()
	for _, ch := range c.pendingReqs {
		close(ch)
	}
	c.reqMu.Unlock()
}