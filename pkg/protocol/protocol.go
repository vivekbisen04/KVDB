package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"
)

type MessageType uint8

const (
	TypeRequest MessageType = iota
	TypeResponse
	TypeHeartbeat
	TypeVoteRequest
	TypeVoteResponse
	TypeAppendEntries
	TypeAppendEntriesResponse
)

type OperationType uint8

const (
	OpGet OperationType = iota
	OpPut
	OpDelete
	OpBeginTx
	OpCommitTx
	OpRollbackTx
	OpBatch
	OpStats
)

type StatusCode uint8

const (
	StatusOK StatusCode = iota
	StatusError
	StatusKeyNotFound
	StatusTxAborted
	StatusNotLeader
	StatusTimeout
)

type Message struct {
	Type      MessageType
	RequestID uint64
	Timestamp time.Time
	Body      interface{}
}

type Request struct {
	Operation OperationType
	Key       string
	Value     []byte
	TxID      string
	Batch     []BatchItem
}

type BatchItem struct {
	Operation OperationType
	Key       string
	Value     []byte
}

type Response struct {
	Status    StatusCode
	Value     []byte
	Message   string
	LeaderID  string
	Stats     map[string]interface{}
}

type Heartbeat struct {
	NodeID     string
	Term       uint64
	LeaderID   string
	CommitIndex uint64
}

type VoteRequest struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64
	LastLogTerm  uint64
}

type VoteResponse struct {
	Term        uint64
	VoteGranted bool
	NodeID      string
}

type AppendEntries struct {
	Term         uint64
	LeaderID     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []LogEntry
	LeaderCommit uint64
}

type AppendEntriesResponse struct {
	Term    uint64
	Success bool
	NodeID  string
	MatchIndex uint64
}

type LogEntry struct {
	Index     uint64
	Term      uint64
	Operation OperationType
	Key       string
	Value     []byte
	Timestamp time.Time
}

func EncodeMessage(msg *Message) ([]byte, error) {
	buf := new(bytes.Buffer)

	if err := binary.Write(buf, binary.BigEndian, msg.Type); err != nil {
		return nil, err
	}

	if err := binary.Write(buf, binary.BigEndian, msg.RequestID); err != nil {
		return nil, err
	}

	timestamp := msg.Timestamp.UnixNano()
	if err := binary.Write(buf, binary.BigEndian, timestamp); err != nil {
		return nil, err
	}

	bodyBytes, err := encodeBody(msg.Type, msg.Body)
	if err != nil {
		return nil, err
	}

	bodyLen := uint32(len(bodyBytes))
	if err := binary.Write(buf, binary.BigEndian, bodyLen); err != nil {
		return nil, err
	}

	buf.Write(bodyBytes)

	totalLen := uint32(buf.Len())
	result := make([]byte, 4+totalLen)
	binary.BigEndian.PutUint32(result[0:4], totalLen)
	copy(result[4:], buf.Bytes())

	return result, nil
}

func DecodeMessage(reader io.Reader) (*Message, error) {
	var totalLen uint32
	if err := binary.Read(reader, binary.BigEndian, &totalLen); err != nil {
		return nil, err
	}

	if totalLen > 10*1024*1024 {
		return nil, errors.New("message too large")
	}

	data := make([]byte, totalLen)
	if _, err := io.ReadFull(reader, data); err != nil {
		return nil, err
	}

	buf := bytes.NewReader(data)

	var msgType MessageType
	if err := binary.Read(buf, binary.BigEndian, &msgType); err != nil {
		return nil, err
	}

	var requestID uint64
	if err := binary.Read(buf, binary.BigEndian, &requestID); err != nil {
		return nil, err
	}

	var timestamp int64
	if err := binary.Read(buf, binary.BigEndian, &timestamp); err != nil {
		return nil, err
	}

	var bodyLen uint32
	if err := binary.Read(buf, binary.BigEndian, &bodyLen); err != nil {
		return nil, err
	}

	bodyData := make([]byte, bodyLen)
	if _, err := io.ReadFull(buf, bodyData); err != nil {
		return nil, err
	}

	body, err := decodeBody(msgType, bodyData)
	if err != nil {
		return nil, err
	}

	return &Message{
		Type:      msgType,
		RequestID: requestID,
		Timestamp: time.Unix(0, timestamp),
		Body:      body,
	}, nil
}

func encodeBody(msgType MessageType, body interface{}) ([]byte, error) {
	buf := new(bytes.Buffer)

	switch msgType {
	case TypeRequest:
		req := body.(*Request)
		if err := binary.Write(buf, binary.BigEndian, req.Operation); err != nil {
			return nil, err
		}

		keyBytes := []byte(req.Key)
		if err := binary.Write(buf, binary.BigEndian, uint32(len(keyBytes))); err != nil {
			return nil, err
		}
		buf.Write(keyBytes)

		if err := binary.Write(buf, binary.BigEndian, uint32(len(req.Value))); err != nil {
			return nil, err
		}
		buf.Write(req.Value)

		txIDBytes := []byte(req.TxID)
		if err := binary.Write(buf, binary.BigEndian, uint32(len(txIDBytes))); err != nil {
			return nil, err
		}
		buf.Write(txIDBytes)

		if err := binary.Write(buf, binary.BigEndian, uint32(len(req.Batch))); err != nil {
			return nil, err
		}
		for _, item := range req.Batch {
			if err := encodeBatchItem(buf, &item); err != nil {
				return nil, err
			}
		}

	case TypeResponse:
		resp := body.(*Response)
		if err := binary.Write(buf, binary.BigEndian, resp.Status); err != nil {
			return nil, err
		}

		if err := binary.Write(buf, binary.BigEndian, uint32(len(resp.Value))); err != nil {
			return nil, err
		}
		buf.Write(resp.Value)

		msgBytes := []byte(resp.Message)
		if err := binary.Write(buf, binary.BigEndian, uint32(len(msgBytes))); err != nil {
			return nil, err
		}
		buf.Write(msgBytes)

		leaderBytes := []byte(resp.LeaderID)
		if err := binary.Write(buf, binary.BigEndian, uint32(len(leaderBytes))); err != nil {
			return nil, err
		}
		buf.Write(leaderBytes)

	case TypeHeartbeat:
		hb := body.(*Heartbeat)
		nodeIDBytes := []byte(hb.NodeID)
		if err := binary.Write(buf, binary.BigEndian, uint32(len(nodeIDBytes))); err != nil {
			return nil, err
		}
		buf.Write(nodeIDBytes)

		if err := binary.Write(buf, binary.BigEndian, hb.Term); err != nil {
			return nil, err
		}

		leaderBytes := []byte(hb.LeaderID)
		if err := binary.Write(buf, binary.BigEndian, uint32(len(leaderBytes))); err != nil {
			return nil, err
		}
		buf.Write(leaderBytes)

		if err := binary.Write(buf, binary.BigEndian, hb.CommitIndex); err != nil {
			return nil, err
		}

	case TypeVoteRequest:
		vr := body.(*VoteRequest)
		if err := binary.Write(buf, binary.BigEndian, vr.Term); err != nil {
			return nil, err
		}

		candidateBytes := []byte(vr.CandidateID)
		if err := binary.Write(buf, binary.BigEndian, uint32(len(candidateBytes))); err != nil {
			return nil, err
		}
		buf.Write(candidateBytes)

		if err := binary.Write(buf, binary.BigEndian, vr.LastLogIndex); err != nil {
			return nil, err
		}
		if err := binary.Write(buf, binary.BigEndian, vr.LastLogTerm); err != nil {
			return nil, err
		}

	case TypeVoteResponse:
		vresp := body.(*VoteResponse)
		if err := binary.Write(buf, binary.BigEndian, vresp.Term); err != nil {
			return nil, err
		}
		if err := binary.Write(buf, binary.BigEndian, vresp.VoteGranted); err != nil {
			return nil, err
		}

		nodeBytes := []byte(vresp.NodeID)
		if err := binary.Write(buf, binary.BigEndian, uint32(len(nodeBytes))); err != nil {
			return nil, err
		}
		buf.Write(nodeBytes)

	case TypeAppendEntries:
		ae := body.(*AppendEntries)
		if err := binary.Write(buf, binary.BigEndian, ae.Term); err != nil {
			return nil, err
		}

		leaderBytes := []byte(ae.LeaderID)
		if err := binary.Write(buf, binary.BigEndian, uint32(len(leaderBytes))); err != nil {
			return nil, err
		}
		buf.Write(leaderBytes)

		if err := binary.Write(buf, binary.BigEndian, ae.PrevLogIndex); err != nil {
			return nil, err
		}
		if err := binary.Write(buf, binary.BigEndian, ae.PrevLogTerm); err != nil {
			return nil, err
		}

		if err := binary.Write(buf, binary.BigEndian, uint32(len(ae.Entries))); err != nil {
			return nil, err
		}
		for _, entry := range ae.Entries {
			if err := encodeLogEntry(buf, &entry); err != nil {
				return nil, err
			}
		}

		if err := binary.Write(buf, binary.BigEndian, ae.LeaderCommit); err != nil {
			return nil, err
		}

	case TypeAppendEntriesResponse:
		aer := body.(*AppendEntriesResponse)
		if err := binary.Write(buf, binary.BigEndian, aer.Term); err != nil {
			return nil, err
		}
		if err := binary.Write(buf, binary.BigEndian, aer.Success); err != nil {
			return nil, err
		}

		nodeBytes := []byte(aer.NodeID)
		if err := binary.Write(buf, binary.BigEndian, uint32(len(nodeBytes))); err != nil {
			return nil, err
		}
		buf.Write(nodeBytes)

		if err := binary.Write(buf, binary.BigEndian, aer.MatchIndex); err != nil {
			return nil, err
		}

	default:
		return nil, fmt.Errorf("unknown message type: %v", msgType)
	}

	return buf.Bytes(), nil
}

func decodeBody(msgType MessageType, data []byte) (interface{}, error) {
	buf := bytes.NewReader(data)

	switch msgType {
	case TypeRequest:
		var req Request
		if err := binary.Read(buf, binary.BigEndian, &req.Operation); err != nil {
			return nil, err
		}

		var keyLen uint32
		if err := binary.Read(buf, binary.BigEndian, &keyLen); err != nil {
			return nil, err
		}
		keyBytes := make([]byte, keyLen)
		if _, err := io.ReadFull(buf, keyBytes); err != nil {
			return nil, err
		}
		req.Key = string(keyBytes)

		var valueLen uint32
		if err := binary.Read(buf, binary.BigEndian, &valueLen); err != nil {
			return nil, err
		}
		req.Value = make([]byte, valueLen)
		if _, err := io.ReadFull(buf, req.Value); err != nil {
			return nil, err
		}

		var txIDLen uint32
		if err := binary.Read(buf, binary.BigEndian, &txIDLen); err != nil {
			return nil, err
		}
		txIDBytes := make([]byte, txIDLen)
		if _, err := io.ReadFull(buf, txIDBytes); err != nil {
			return nil, err
		}
		req.TxID = string(txIDBytes)

		var batchLen uint32
		if err := binary.Read(buf, binary.BigEndian, &batchLen); err != nil {
			return nil, err
		}
		req.Batch = make([]BatchItem, batchLen)
		for i := uint32(0); i < batchLen; i++ {
			item, err := decodeBatchItem(buf)
			if err != nil {
				return nil, err
			}
			req.Batch[i] = *item
		}

		return &req, nil

	case TypeResponse:
		var resp Response
		if err := binary.Read(buf, binary.BigEndian, &resp.Status); err != nil {
			return nil, err
		}

		var valueLen uint32
		if err := binary.Read(buf, binary.BigEndian, &valueLen); err != nil {
			return nil, err
		}
		resp.Value = make([]byte, valueLen)
		if _, err := io.ReadFull(buf, resp.Value); err != nil {
			return nil, err
		}

		var msgLen uint32
		if err := binary.Read(buf, binary.BigEndian, &msgLen); err != nil {
			return nil, err
		}
		msgBytes := make([]byte, msgLen)
		if _, err := io.ReadFull(buf, msgBytes); err != nil {
			return nil, err
		}
		resp.Message = string(msgBytes)

		var leaderLen uint32
		if err := binary.Read(buf, binary.BigEndian, &leaderLen); err != nil {
			return nil, err
		}
		leaderBytes := make([]byte, leaderLen)
		if _, err := io.ReadFull(buf, leaderBytes); err != nil {
			return nil, err
		}
		resp.LeaderID = string(leaderBytes)

		return &resp, nil

	default:
		return nil, fmt.Errorf("decoding for message type %v not implemented", msgType)
	}
}

func encodeBatchItem(buf *bytes.Buffer, item *BatchItem) error {
	if err := binary.Write(buf, binary.BigEndian, item.Operation); err != nil {
		return err
	}

	keyBytes := []byte(item.Key)
	if err := binary.Write(buf, binary.BigEndian, uint32(len(keyBytes))); err != nil {
		return err
	}
	buf.Write(keyBytes)

	if err := binary.Write(buf, binary.BigEndian, uint32(len(item.Value))); err != nil {
		return err
	}
	buf.Write(item.Value)

	return nil
}

func decodeBatchItem(buf *bytes.Reader) (*BatchItem, error) {
	var item BatchItem
	if err := binary.Read(buf, binary.BigEndian, &item.Operation); err != nil {
		return nil, err
	}

	var keyLen uint32
	if err := binary.Read(buf, binary.BigEndian, &keyLen); err != nil {
		return nil, err
	}
	keyBytes := make([]byte, keyLen)
	if _, err := io.ReadFull(buf, keyBytes); err != nil {
		return nil, err
	}
	item.Key = string(keyBytes)

	var valueLen uint32
	if err := binary.Read(buf, binary.BigEndian, &valueLen); err != nil {
		return nil, err
	}
	item.Value = make([]byte, valueLen)
	if _, err := io.ReadFull(buf, item.Value); err != nil {
		return nil, err
	}

	return &item, nil
}

func encodeLogEntry(buf *bytes.Buffer, entry *LogEntry) error {
	if err := binary.Write(buf, binary.BigEndian, entry.Index); err != nil {
		return err
	}
	if err := binary.Write(buf, binary.BigEndian, entry.Term); err != nil {
		return err
	}
	if err := binary.Write(buf, binary.BigEndian, entry.Operation); err != nil {
		return err
	}

	keyBytes := []byte(entry.Key)
	if err := binary.Write(buf, binary.BigEndian, uint32(len(keyBytes))); err != nil {
		return err
	}
	buf.Write(keyBytes)

	if err := binary.Write(buf, binary.BigEndian, uint32(len(entry.Value))); err != nil {
		return err
	}
	buf.Write(entry.Value)

	timestamp := entry.Timestamp.UnixNano()
	if err := binary.Write(buf, binary.BigEndian, timestamp); err != nil {
		return err
	}

	return nil
}