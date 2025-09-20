package protocol

import (
	"bytes"
	"testing"
	"time"
)

func TestMessageEncoding(t *testing.T) {
	req := &Request{
		Operation: OpPut,
		Key:       "test_key",
		Value:     []byte("test_value"),
		TxID:      "tx123",
	}

	msg := &Message{
		Type:      TypeRequest,
		RequestID: 12345,
		Timestamp: time.Now(),
		Body:      req,
	}

	data, err := EncodeMessage(msg)
	if err != nil {
		t.Fatalf("Failed to encode message: %v", err)
	}

	reader := bytes.NewReader(data)
	decodedMsg, err := DecodeMessage(reader)
	if err != nil {
		t.Fatalf("Failed to decode message: %v", err)
	}

	if decodedMsg.Type != msg.Type {
		t.Errorf("Type mismatch: expected %v, got %v", msg.Type, decodedMsg.Type)
	}

	if decodedMsg.RequestID != msg.RequestID {
		t.Errorf("RequestID mismatch: expected %v, got %v", msg.RequestID, decodedMsg.RequestID)
	}

	decodedReq := decodedMsg.Body.(*Request)
	if decodedReq.Operation != req.Operation {
		t.Errorf("Operation mismatch: expected %v, got %v", req.Operation, decodedReq.Operation)
	}

	if decodedReq.Key != req.Key {
		t.Errorf("Key mismatch: expected %s, got %s", req.Key, decodedReq.Key)
	}

	if string(decodedReq.Value) != string(req.Value) {
		t.Errorf("Value mismatch: expected %s, got %s", string(req.Value), string(decodedReq.Value))
	}

	if decodedReq.TxID != req.TxID {
		t.Errorf("TxID mismatch: expected %s, got %s", req.TxID, decodedReq.TxID)
	}
}

func TestResponseEncoding(t *testing.T) {
	resp := &Response{
		Status:   StatusOK,
		Value:    []byte("response_value"),
		Message:  "Success",
		LeaderID: "node1",
	}

	msg := &Message{
		Type:      TypeResponse,
		RequestID: 54321,
		Timestamp: time.Now(),
		Body:      resp,
	}

	data, err := EncodeMessage(msg)
	if err != nil {
		t.Fatalf("Failed to encode message: %v", err)
	}

	reader := bytes.NewReader(data)
	decodedMsg, err := DecodeMessage(reader)
	if err != nil {
		t.Fatalf("Failed to decode message: %v", err)
	}

	decodedResp := decodedMsg.Body.(*Response)
	if decodedResp.Status != resp.Status {
		t.Errorf("Status mismatch: expected %v, got %v", resp.Status, decodedResp.Status)
	}

	if string(decodedResp.Value) != string(resp.Value) {
		t.Errorf("Value mismatch: expected %s, got %s", string(resp.Value), string(decodedResp.Value))
	}

	if decodedResp.Message != resp.Message {
		t.Errorf("Message mismatch: expected %s, got %s", resp.Message, decodedResp.Message)
	}

	if decodedResp.LeaderID != resp.LeaderID {
		t.Errorf("LeaderID mismatch: expected %s, got %s", resp.LeaderID, decodedResp.LeaderID)
	}
}

func TestBatchItemEncoding(t *testing.T) {
	batch := []BatchItem{
		{Operation: OpPut, Key: "key1", Value: []byte("value1")},
		{Operation: OpDelete, Key: "key2", Value: nil},
		{Operation: OpPut, Key: "key3", Value: []byte("value3")},
	}

	req := &Request{
		Operation: OpBatch,
		Batch:     batch,
	}

	msg := &Message{
		Type:      TypeRequest,
		RequestID: 99999,
		Timestamp: time.Now(),
		Body:      req,
	}

	data, err := EncodeMessage(msg)
	if err != nil {
		t.Fatalf("Failed to encode batch message: %v", err)
	}

	reader := bytes.NewReader(data)
	decodedMsg, err := DecodeMessage(reader)
	if err != nil {
		t.Fatalf("Failed to decode batch message: %v", err)
	}

	decodedReq := decodedMsg.Body.(*Request)
	if len(decodedReq.Batch) != len(batch) {
		t.Errorf("Batch length mismatch: expected %d, got %d", len(batch), len(decodedReq.Batch))
	}

	for i, item := range decodedReq.Batch {
		if item.Operation != batch[i].Operation {
			t.Errorf("Batch item %d operation mismatch: expected %v, got %v",
				i, batch[i].Operation, item.Operation)
		}
		if item.Key != batch[i].Key {
			t.Errorf("Batch item %d key mismatch: expected %s, got %s",
				i, batch[i].Key, item.Key)
		}
		if string(item.Value) != string(batch[i].Value) {
			t.Errorf("Batch item %d value mismatch: expected %s, got %s",
				i, string(batch[i].Value), string(item.Value))
		}
	}
}

func BenchmarkMessageEncoding(b *testing.B) {
	req := &Request{
		Operation: OpPut,
		Key:       "benchmark_key",
		Value:     make([]byte, 1024),
		TxID:      "tx_benchmark",
	}

	msg := &Message{
		Type:      TypeRequest,
		RequestID: 1,
		Timestamp: time.Now(),
		Body:      req,
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := EncodeMessage(msg)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMessageDecoding(b *testing.B) {
	req := &Request{
		Operation: OpPut,
		Key:       "benchmark_key",
		Value:     make([]byte, 1024),
		TxID:      "tx_benchmark",
	}

	msg := &Message{
		Type:      TypeRequest,
		RequestID: 1,
		Timestamp: time.Now(),
		Body:      req,
	}

	data, err := EncodeMessage(msg)
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		reader := bytes.NewReader(data)
		_, err := DecodeMessage(reader)
		if err != nil {
			b.Fatal(err)
		}
	}
}