package storage

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"
)

func TestStorageBasicOperations(t *testing.T) {
	config := Config{
		MaxMemory:     1024 * 1024,
		EnableMetrics: true,
	}

	storage, err := NewStorage(config)
	if err != nil {
		t.Fatalf("Failed to create storage: %v", err)
	}
	defer storage.Close()

	key := "test_key"
	value := []byte("test_value")

	err = storage.Put(key, value)
	if err != nil {
		t.Fatalf("Failed to put value: %v", err)
	}

	retrievedValue, err := storage.Get(key)
	if err != nil {
		t.Fatalf("Failed to get value: %v", err)
	}

	if string(retrievedValue.Data) != string(value) {
		t.Fatalf("Expected %s, got %s", string(value), string(retrievedValue.Data))
	}

	err = storage.Delete(key)
	if err != nil {
		t.Fatalf("Failed to delete key: %v", err)
	}

	_, err = storage.Get(key)
	if err != ErrKeyNotFound {
		t.Fatalf("Expected ErrKeyNotFound, got %v", err)
	}
}

func TestStorageTransactions(t *testing.T) {
	config := Config{
		MaxMemory:     1024 * 1024,
		EnableMetrics: true,
	}

	storage, err := NewStorage(config)
	if err != nil {
		t.Fatalf("Failed to create storage: %v", err)
	}
	defer storage.Close()

	storage.Put("key1", []byte("value1"))

	tx := storage.BeginTransaction("tx1")
	if tx == nil {
		t.Fatal("Failed to begin transaction")
	}

	value, err := storage.GetInTransaction(tx, "key1")
	if err != nil {
		t.Fatalf("Failed to get in transaction: %v", err)
	}
	if string(value.Data) != "value1" {
		t.Fatalf("Expected value1, got %s", string(value.Data))
	}

	err = storage.PutInTransaction(tx, "key2", []byte("value2"))
	if err != nil {
		t.Fatalf("Failed to put in transaction: %v", err)
	}

	_, err = storage.Get("key2")
	if err != ErrKeyNotFound {
		t.Fatal("Key2 should not be visible outside transaction")
	}

	err = storage.CommitTransaction("tx1")
	if err != nil {
		t.Fatalf("Failed to commit transaction: %v", err)
	}

	value, err = storage.Get("key2")
	if err != nil {
		t.Fatalf("Failed to get key2 after commit: %v", err)
	}
	if string(value.Data) != "value2" {
		t.Fatalf("Expected value2, got %s", string(value.Data))
	}
}

func TestStorageWAL(t *testing.T) {
	tempDir := t.TempDir()
	walPath := filepath.Join(tempDir, "test.wal")

	config := Config{
		MaxMemory:     1024 * 1024,
		WALPath:       walPath,
		EnableMetrics: true,
		SyncWrites:    false,
	}

	storage, err := NewStorage(config)
	if err != nil {
		t.Fatalf("Failed to create storage: %v", err)
	}

	storage.Put("key1", []byte("value1"))
	storage.Put("key2", []byte("value2"))
	storage.Close()

	storage2, err := NewStorage(config)
	if err != nil {
		t.Fatalf("Failed to create storage from WAL: %v", err)
	}
	defer storage2.Close()

	value, err := storage2.Get("key1")
	if err != nil {
		t.Fatalf("Failed to get key1 from recovered storage: %v", err)
	}
	if string(value.Data) != "value1" {
		t.Fatalf("Expected value1, got %s", string(value.Data))
	}

	value, err = storage2.Get("key2")
	if err != nil {
		t.Fatalf("Failed to get key2 from recovered storage: %v", err)
	}
	if string(value.Data) != "value2" {
		t.Fatalf("Expected value2, got %s", string(value.Data))
	}
}

func TestStorageLRUEviction(t *testing.T) {
	config := Config{
		MaxMemory:     1000,
		EnableMetrics: true,
	}

	storage, err := NewStorage(config)
	if err != nil {
		t.Fatalf("Failed to create storage: %v", err)
	}
	defer storage.Close()

	largeValue := make([]byte, 400)
	for i := range largeValue {
		largeValue[i] = 'x'
	}

	storage.Put("key1", largeValue)
	storage.Put("key2", largeValue)

	_, err = storage.Get("key1")
	if err != nil {
		t.Fatal("key1 should exist")
	}

	storage.Put("key3", largeValue)

	_, err = storage.Get("key2")
	if err != ErrKeyNotFound {
		t.Fatal("key2 should have been evicted")
	}

	_, err = storage.Get("key1")
	if err != nil {
		t.Fatal("key1 should still exist (recently accessed)")
	}
}

func TestStorageConcurrency(t *testing.T) {
	config := Config{
		MaxMemory:     1024 * 1024,
		EnableMetrics: true,
	}

	storage, err := NewStorage(config)
	if err != nil {
		t.Fatalf("Failed to create storage: %v", err)
	}
	defer storage.Close()

	const numGoroutines = 100
	const numOperations = 100

	var wg sync.WaitGroup

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			for j := 0; j < numOperations; j++ {
				key := fmt.Sprintf("key_%d_%d", id, j)
				value := []byte(fmt.Sprintf("value_%d_%d", id, j))

				if err := storage.Put(key, value); err != nil {
					t.Errorf("Failed to put %s: %v", key, err)
					return
				}

				retrievedValue, err := storage.Get(key)
				if err != nil {
					t.Errorf("Failed to get %s: %v", key, err)
					return
				}

				if string(retrievedValue.Data) != string(value) {
					t.Errorf("Value mismatch for %s: expected %s, got %s",
						key, string(value), string(retrievedValue.Data))
					return
				}
			}
		}(i)
	}

	wg.Wait()
}

func BenchmarkStoragePut(b *testing.B) {
	config := Config{
		MaxMemory:     10 * 1024 * 1024,
		EnableMetrics: false,
	}

	storage, err := NewStorage(config)
	if err != nil {
		b.Fatalf("Failed to create storage: %v", err)
	}
	defer storage.Close()

	value := make([]byte, 100)
	for i := range value {
		value[i] = 'x'
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := fmt.Sprintf("bench_key_%d", i)
			storage.Put(key, value)
			i++
		}
	})
}

func BenchmarkStorageGet(b *testing.B) {
	config := Config{
		MaxMemory:     10 * 1024 * 1024,
		EnableMetrics: false,
	}

	storage, err := NewStorage(config)
	if err != nil {
		b.Fatalf("Failed to create storage: %v", err)
	}
	defer storage.Close()

	value := make([]byte, 100)
	for i := range value {
		value[i] = 'x'
	}

	for i := 0; i < 10000; i++ {
		key := fmt.Sprintf("bench_key_%d", i)
		storage.Put(key, value)
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := fmt.Sprintf("bench_key_%d", i%10000)
			storage.Get(key)
			i++
		}
	})
}

func BenchmarkStorageMixed(b *testing.B) {
	config := Config{
		MaxMemory:     10 * 1024 * 1024,
		EnableMetrics: false,
	}

	storage, err := NewStorage(config)
	if err != nil {
		b.Fatalf("Failed to create storage: %v", err)
	}
	defer storage.Close()

	value := make([]byte, 100)
	for i := range value {
		value[i] = 'x'
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := fmt.Sprintf("bench_key_%d", i)
			if i%10 == 0 {
				storage.Put(key, value)
			} else {
				storage.Get(key)
			}
			i++
		}
	})
}