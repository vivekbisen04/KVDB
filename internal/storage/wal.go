package storage

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type OpType uint8

const (
	OpPut OpType = iota + 1
	OpDelete
	OpBeginTx
	OpCommitTx
	OpRollbackTx
)

type WALEntry struct {
	Type      OpType
	Key       string
	Value     []byte
	Timestamp time.Time
	Version   uint64
	TxID      string
}

type WAL struct {
	file       *os.File
	writer     *bufio.Writer
	mu         sync.Mutex
	path       string
	syncWrites bool
	sequence   uint64
}

func NewWAL(path string, syncWrites bool) (*WAL, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create WAL directory: %w", err)
	}

	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open WAL file: %w", err)
	}

	wal := &WAL{
		file:       file,
		writer:     bufio.NewWriter(file),
		path:       path,
		syncWrites: syncWrites,
	}

	if err := wal.loadSequence(); err != nil {
		file.Close()
		return nil, err
	}

	return wal, nil
}

func (w *WAL) Write(entry *WALEntry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.sequence++

	if err := w.writeEntry(entry); err != nil {
		return err
	}

	if err := w.writer.Flush(); err != nil {
		return err
	}

	if w.syncWrites {
		return w.file.Sync()
	}

	return nil
}

func (w *WAL) writeEntry(entry *WALEntry) error {
	var buf []byte

	buf = append(buf, make([]byte, 8)...)
	binary.BigEndian.PutUint64(buf[0:8], w.sequence)

	buf = append(buf, byte(entry.Type))

	timestamp := entry.Timestamp.UnixNano()
	timeBuf := make([]byte, 8)
	binary.BigEndian.PutUint64(timeBuf, uint64(timestamp))
	buf = append(buf, timeBuf...)

	versionBuf := make([]byte, 8)
	binary.BigEndian.PutUint64(versionBuf, entry.Version)
	buf = append(buf, versionBuf...)

	keyLen := uint32(len(entry.Key))
	keyLenBuf := make([]byte, 4)
	binary.BigEndian.PutUint32(keyLenBuf, keyLen)
	buf = append(buf, keyLenBuf...)
	buf = append(buf, []byte(entry.Key)...)

	valueLen := uint32(len(entry.Value))
	valueLenBuf := make([]byte, 4)
	binary.BigEndian.PutUint32(valueLenBuf, valueLen)
	buf = append(buf, valueLenBuf...)
	buf = append(buf, entry.Value...)

	txIDLen := uint32(len(entry.TxID))
	txIDLenBuf := make([]byte, 4)
	binary.BigEndian.PutUint32(txIDLenBuf, txIDLen)
	buf = append(buf, txIDLenBuf...)
	buf = append(buf, []byte(entry.TxID)...)

	entryLen := uint32(len(buf) - 4)
	lenBuf := make([]byte, 4)
	binary.BigEndian.PutUint32(lenBuf, entryLen)

	if _, err := w.writer.Write(lenBuf); err != nil {
		return err
	}

	if _, err := w.writer.Write(buf); err != nil {
		return err
	}

	return nil
}

func (w *WAL) ReadAll() ([]*WALEntry, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	file, err := os.Open(w.path)
	if err != nil {
		if os.IsNotExist(err) {
			return []*WALEntry{}, nil
		}
		return nil, err
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	var entries []*WALEntry

	for {
		entry, err := w.readEntry(reader)
		if err != nil {
			if err == io.EOF {
				break
			}
			return nil, err
		}
		entries = append(entries, entry)
	}

	return entries, nil
}

func (w *WAL) readEntry(reader *bufio.Reader) (*WALEntry, error) {
	lenBuf := make([]byte, 4)
	if _, err := io.ReadFull(reader, lenBuf); err != nil {
		return nil, err
	}
	entryLen := binary.BigEndian.Uint32(lenBuf)

	buf := make([]byte, entryLen+4)
	if _, err := io.ReadFull(reader, buf); err != nil {
		return nil, err
	}

	offset := 0

	sequence := binary.BigEndian.Uint64(buf[offset : offset+8])
	offset += 8
	_ = sequence

	opType := OpType(buf[offset])
	offset++

	timestamp := binary.BigEndian.Uint64(buf[offset : offset+8])
	offset += 8

	version := binary.BigEndian.Uint64(buf[offset : offset+8])
	offset += 8

	keyLen := binary.BigEndian.Uint32(buf[offset : offset+4])
	offset += 4
	key := string(buf[offset : offset+int(keyLen)])
	offset += int(keyLen)

	valueLen := binary.BigEndian.Uint32(buf[offset : offset+4])
	offset += 4
	value := make([]byte, valueLen)
	copy(value, buf[offset:offset+int(valueLen)])
	offset += int(valueLen)

	txIDLen := binary.BigEndian.Uint32(buf[offset : offset+4])
	offset += 4
	txID := string(buf[offset : offset+int(txIDLen)])

	entry := &WALEntry{
		Type:      opType,
		Key:       key,
		Value:     value,
		Timestamp: time.Unix(0, int64(timestamp)),
		Version:   version,
		TxID:      txID,
	}

	return entry, nil
}

func (w *WAL) loadSequence() error {
	entries, err := w.ReadAll()
	if err != nil {
		return err
	}

	if len(entries) > 0 {
		w.sequence = uint64(len(entries))
	}

	return nil
}

func (w *WAL) Truncate() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if err := w.file.Truncate(0); err != nil {
		return err
	}

	if _, err := w.file.Seek(0, 0); err != nil {
		return err
	}

	w.writer.Reset(w.file)
	w.sequence = 0

	return nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if err := w.writer.Flush(); err != nil {
		return err
	}

	if w.syncWrites {
		if err := w.file.Sync(); err != nil {
			return err
		}
	}

	return w.file.Close()
}

func (w *WAL) Rotate(newPath string) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if err := w.writer.Flush(); err != nil {
		return err
	}

	if err := w.file.Close(); err != nil {
		return err
	}

	if err := os.Rename(w.path, newPath); err != nil {
		return err
	}

	file, err := os.OpenFile(w.path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return err
	}

	w.file = file
	w.writer = bufio.NewWriter(file)
	w.sequence = 0

	return nil
}