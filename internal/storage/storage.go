package storage

import (
	"container/list"
	"errors"
	"sync"
	"time"
)

var (
	ErrKeyNotFound      = errors.New("key not found")
	ErrTransactionAbort = errors.New("transaction aborted")
	ErrMemoryLimit      = errors.New("memory limit exceeded")
)

type Value struct {
	Data      []byte
	Timestamp time.Time
	Version   uint64
}

type Transaction struct {
	ID        string
	StartTime time.Time
	ReadSet   map[string]uint64
	WriteSet  map[string]*Value
	State     TxState
	mu        sync.Mutex
}

type TxState int

const (
	TxActive TxState = iota
	TxCommitted
	TxAborted
)

type lruNode struct {
	key   string
	value *Value
	size  int64
}

type Storage struct {
	data          map[string]*Value
	mu            sync.RWMutex
	version       uint64
	transactions  map[string]*Transaction
	txMu          sync.RWMutex
	lru           *list.List
	lruMap        map[string]*list.Element
	memoryUsage   int64
	maxMemory     int64
	wal           *WAL
	metrics       *Metrics
}

type Config struct {
	MaxMemory     int64
	WALPath       string
	EnableMetrics bool
	SyncWrites    bool
}

func NewStorage(config Config) (*Storage, error) {
	s := &Storage{
		data:         make(map[string]*Value),
		transactions: make(map[string]*Transaction),
		lru:          list.New(),
		lruMap:       make(map[string]*list.Element),
		maxMemory:    config.MaxMemory,
	}

	if config.WALPath != "" {
		wal, err := NewWAL(config.WALPath, config.SyncWrites)
		if err != nil {
			return nil, err
		}
		s.wal = wal

		if err := s.recoverFromWAL(); err != nil {
			return nil, err
		}
	}

	if config.EnableMetrics {
		s.metrics = NewMetrics()
	}

	return s, nil
}

func (s *Storage) Get(key string) (*Value, error) {
	start := time.Now()
	defer func() {
		if s.metrics != nil {
			s.metrics.RecordOperation("GET", time.Since(start))
		}
	}()

	s.mu.RLock()
	defer s.mu.RUnlock()

	value, exists := s.data[key]
	if !exists {
		return nil, ErrKeyNotFound
	}

	s.updateLRU(key)
	return value, nil
}

func (s *Storage) Put(key string, data []byte) error {
	start := time.Now()
	defer func() {
		if s.metrics != nil {
			s.metrics.RecordOperation("PUT", time.Since(start))
		}
	}()

	s.mu.Lock()
	defer s.mu.Unlock()

	newSize := int64(len(key) + len(data))

	if s.maxMemory > 0 && s.memoryUsage+newSize > s.maxMemory {
		if !s.evictLRU(newSize) {
			return ErrMemoryLimit
		}
	}

	s.version++
	value := &Value{
		Data:      data,
		Timestamp: time.Now(),
		Version:   s.version,
	}

	if s.wal != nil {
		entry := &WALEntry{
			Type:      OpPut,
			Key:       key,
			Value:     data,
			Timestamp: value.Timestamp,
			Version:   s.version,
		}
		if err := s.wal.Write(entry); err != nil {
			return err
		}
	}

	oldValue, exists := s.data[key]
	if exists {
		s.memoryUsage -= int64(len(key) + len(oldValue.Data))
		s.removeLRUNode(key)
	}

	s.data[key] = value
	s.memoryUsage += newSize
	s.addLRUNode(key, value, newSize)

	return nil
}

func (s *Storage) Delete(key string) error {
	start := time.Now()
	defer func() {
		if s.metrics != nil {
			s.metrics.RecordOperation("DELETE", time.Since(start))
		}
	}()

	s.mu.Lock()
	defer s.mu.Unlock()

	value, exists := s.data[key]
	if !exists {
		return ErrKeyNotFound
	}

	if s.wal != nil {
		entry := &WALEntry{
			Type:      OpDelete,
			Key:       key,
			Timestamp: time.Now(),
			Version:   s.version + 1,
		}
		if err := s.wal.Write(entry); err != nil {
			return err
		}
	}

	s.version++
	delete(s.data, key)
	s.memoryUsage -= int64(len(key) + len(value.Data))
	s.removeLRUNode(key)

	return nil
}

func (s *Storage) BeginTransaction(txID string) *Transaction {
	s.txMu.Lock()
	defer s.txMu.Unlock()

	tx := &Transaction{
		ID:        txID,
		StartTime: time.Now(),
		ReadSet:   make(map[string]uint64),
		WriteSet:  make(map[string]*Value),
		State:     TxActive,
	}

	s.transactions[txID] = tx
	return tx
}

func (s *Storage) CommitTransaction(txID string) error {
	s.txMu.Lock()
	tx, exists := s.transactions[txID]
	if !exists {
		s.txMu.Unlock()
		return errors.New("transaction not found")
	}
	s.txMu.Unlock()

	tx.mu.Lock()
	defer tx.mu.Unlock()

	if tx.State != TxActive {
		return errors.New("transaction not active")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for key, expectedVersion := range tx.ReadSet {
		if value, exists := s.data[key]; exists {
			if value.Version != expectedVersion {
				tx.State = TxAborted
				return ErrTransactionAbort
			}
		}
	}

	for key, value := range tx.WriteSet {
		s.version++
		value.Version = s.version

		if s.wal != nil {
			entry := &WALEntry{
				Type:      OpPut,
				Key:       key,
				Value:     value.Data,
				Timestamp: value.Timestamp,
				Version:   s.version,
				TxID:      txID,
			}
			if err := s.wal.Write(entry); err != nil {
				tx.State = TxAborted
				return err
			}
		}

		s.data[key] = value
	}

	tx.State = TxCommitted

	s.txMu.Lock()
	delete(s.transactions, txID)
	s.txMu.Unlock()

	return nil
}

func (s *Storage) RollbackTransaction(txID string) error {
	s.txMu.Lock()
	defer s.txMu.Unlock()

	tx, exists := s.transactions[txID]
	if !exists {
		return errors.New("transaction not found")
	}

	tx.mu.Lock()
	defer tx.mu.Unlock()

	tx.State = TxAborted
	delete(s.transactions, txID)

	return nil
}

func (s *Storage) GetInTransaction(tx *Transaction, key string) (*Value, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if tx.State != TxActive {
		return nil, errors.New("transaction not active")
	}

	if value, exists := tx.WriteSet[key]; exists {
		return value, nil
	}

	s.mu.RLock()
	value, exists := s.data[key]
	s.mu.RUnlock()

	if !exists {
		return nil, ErrKeyNotFound
	}

	tx.ReadSet[key] = value.Version
	return value, nil
}

func (s *Storage) PutInTransaction(tx *Transaction, key string, data []byte) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if tx.State != TxActive {
		return errors.New("transaction not active")
	}

	value := &Value{
		Data:      data,
		Timestamp: time.Now(),
	}

	tx.WriteSet[key] = value
	return nil
}

func (s *Storage) updateLRU(key string) {
	if elem, exists := s.lruMap[key]; exists {
		s.lru.MoveToFront(elem)
	}
}

func (s *Storage) addLRUNode(key string, value *Value, size int64) {
	node := &lruNode{
		key:   key,
		value: value,
		size:  size,
	}
	elem := s.lru.PushFront(node)
	s.lruMap[key] = elem
}

func (s *Storage) removeLRUNode(key string) {
	if elem, exists := s.lruMap[key]; exists {
		s.lru.Remove(elem)
		delete(s.lruMap, key)
	}
}

func (s *Storage) evictLRU(requiredSpace int64) bool {
	freedSpace := int64(0)

	for s.lru.Len() > 0 && freedSpace < requiredSpace {
		elem := s.lru.Back()
		if elem == nil {
			break
		}

		node := elem.Value.(*lruNode)
		s.lru.Remove(elem)
		delete(s.lruMap, node.key)
		delete(s.data, node.key)

		freedSpace += node.size
		s.memoryUsage -= node.size
	}

	return freedSpace >= requiredSpace
}

func (s *Storage) recoverFromWAL() error {
	entries, err := s.wal.ReadAll()
	if err != nil {
		return err
	}

	for _, entry := range entries {
		switch entry.Type {
		case OpPut:
			s.data[entry.Key] = &Value{
				Data:      entry.Value,
				Timestamp: entry.Timestamp,
				Version:   entry.Version,
			}
		case OpDelete:
			delete(s.data, entry.Key)
		}
	}

	return nil
}

func (s *Storage) GetStats() map[string]interface{} {
	s.mu.RLock()
	defer s.mu.RUnlock()

	stats := map[string]interface{}{
		"keys":         len(s.data),
		"memory_usage": s.memoryUsage,
		"max_memory":   s.maxMemory,
		"version":      s.version,
	}

	if s.metrics != nil {
		stats["metrics"] = s.metrics.GetStats()
	}

	return stats
}

func (s *Storage) Close() error {
	if s.wal != nil {
		return s.wal.Close()
	}
	return nil
}