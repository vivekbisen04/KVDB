package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/kvdb/kvdb/internal/network"
	"github.com/kvdb/kvdb/pkg/protocol"
)

type Client struct {
	network *network.Client
	txID    string
}

func main() {
	var (
		address = flag.String("address", "localhost:8080", "Server address")
		batch   = flag.Bool("batch", false, "Run in batch mode")
		file    = flag.String("file", "", "File with commands to execute")
	)
	flag.Parse()

	client := network.NewClient(*address, 5, 10*time.Second)
	defer client.Close()

	kvClient := &Client{
		network: client,
	}

	if *file != "" {
		if err := kvClient.executeFile(*file); err != nil {
			log.Fatalf("Error executing file: %v", err)
		}
		return
	}

	if *batch {
		kvClient.runBatchMode()
	} else {
		kvClient.runInteractiveMode()
	}
}

func (c *Client) runInteractiveMode() {
	fmt.Println("KVDB Client - Interactive Mode")
	fmt.Println("Commands: GET key, PUT key value, DELETE key, BEGIN, COMMIT, ROLLBACK, STATS, QUIT")
	fmt.Println()

	scanner := bufio.NewScanner(os.Stdin)

	for {
		fmt.Print("kvdb> ")
		if !scanner.Scan() {
			break
		}

		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		if strings.ToUpper(line) == "QUIT" || strings.ToUpper(line) == "EXIT" {
			break
		}

		if err := c.executeCommand(line); err != nil {
			fmt.Printf("Error: %v\n", err)
		}
		fmt.Println()
	}
}

func (c *Client) runBatchMode() {
	scanner := bufio.NewScanner(os.Stdin)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		if err := c.executeCommand(line); err != nil {
			fmt.Printf("Error: %v\n", err)
		}
	}
}

func (c *Client) executeFile(filename string) error {
	file, err := os.Open(filename)
	if err != nil {
		return err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	lineNum := 0

	for scanner.Scan() {
		lineNum++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		fmt.Printf("Line %d: %s\n", lineNum, line)
		if err := c.executeCommand(line); err != nil {
			fmt.Printf("Error on line %d: %v\n", lineNum, err)
		}
		fmt.Println()
	}

	return scanner.Err()
}

func (c *Client) executeCommand(command string) error {
	parts := c.parseCommand(command)
	if len(parts) == 0 {
		return fmt.Errorf("empty command")
	}

	cmd := strings.ToUpper(parts[0])

	switch cmd {
	case "GET":
		return c.handleGet(parts)
	case "PUT":
		return c.handlePut(parts)
	case "DELETE", "DEL":
		return c.handleDelete(parts)
	case "BEGIN":
		return c.handleBegin(parts)
	case "COMMIT":
		return c.handleCommit()
	case "ROLLBACK":
		return c.handleRollback()
	case "STATS":
		return c.handleStats()
	case "BENCHMARK":
		return c.handleBenchmark(parts)
	case "BATCH":
		return c.handleBatch(parts)
	default:
		return fmt.Errorf("unknown command: %s", cmd)
	}
}

func (c *Client) parseCommand(command string) []string {
	var parts []string
	var current strings.Builder
	inQuotes := false
	escaped := false

	for _, r := range command {
		switch {
		case escaped:
			current.WriteRune(r)
			escaped = false
		case r == '\\':
			escaped = true
		case r == '"' || r == '\'':
			inQuotes = !inQuotes
		case r == ' ' && !inQuotes:
			if current.Len() > 0 {
				parts = append(parts, current.String())
				current.Reset()
			}
		default:
			current.WriteRune(r)
		}
	}

	if current.Len() > 0 {
		parts = append(parts, current.String())
	}

	return parts
}

func (c *Client) handleGet(parts []string) error {
	if len(parts) != 2 {
		return fmt.Errorf("usage: GET key")
	}

	req := &protocol.Request{
		Operation: protocol.OpGet,
		Key:       parts[1],
	}

	resp, err := c.network.SendRequest(req)
	if err != nil {
		return err
	}

	switch resp.Status {
	case protocol.StatusOK:
		fmt.Printf("Value: %s\n", string(resp.Value))
	case protocol.StatusKeyNotFound:
		fmt.Println("Key not found")
	case protocol.StatusNotLeader:
		fmt.Printf("Not leader, try: %s\n", resp.LeaderID)
	default:
		fmt.Printf("Error: %s\n", resp.Message)
	}

	return nil
}

func (c *Client) handlePut(parts []string) error {
	if len(parts) != 3 {
		return fmt.Errorf("usage: PUT key value")
	}

	req := &protocol.Request{
		Operation: protocol.OpPut,
		Key:       parts[1],
		Value:     []byte(parts[2]),
		TxID:      c.txID,
	}

	resp, err := c.network.SendRequest(req)
	if err != nil {
		return err
	}

	switch resp.Status {
	case protocol.StatusOK:
		fmt.Println("OK")
	case protocol.StatusNotLeader:
		fmt.Printf("Not leader, try: %s\n", resp.LeaderID)
	default:
		fmt.Printf("Error: %s\n", resp.Message)
	}

	return nil
}

func (c *Client) handleDelete(parts []string) error {
	if len(parts) != 2 {
		return fmt.Errorf("usage: DELETE key")
	}

	req := &protocol.Request{
		Operation: protocol.OpDelete,
		Key:       parts[1],
		TxID:      c.txID,
	}

	resp, err := c.network.SendRequest(req)
	if err != nil {
		return err
	}

	switch resp.Status {
	case protocol.StatusOK:
		fmt.Println("OK")
	case protocol.StatusKeyNotFound:
		fmt.Println("Key not found")
	case protocol.StatusNotLeader:
		fmt.Printf("Not leader, try: %s\n", resp.LeaderID)
	default:
		fmt.Printf("Error: %s\n", resp.Message)
	}

	return nil
}

func (c *Client) handleBegin(parts []string) error {
	txID := fmt.Sprintf("tx_%d", time.Now().UnixNano())
	if len(parts) > 1 {
		txID = parts[1]
	}

	req := &protocol.Request{
		Operation: protocol.OpBeginTx,
		TxID:      txID,
	}

	resp, err := c.network.SendRequest(req)
	if err != nil {
		return err
	}

	if resp.Status == protocol.StatusOK {
		c.txID = txID
		fmt.Printf("Transaction started: %s\n", txID)
	} else {
		fmt.Printf("Error: %s\n", resp.Message)
	}

	return nil
}

func (c *Client) handleCommit() error {
	if c.txID == "" {
		return fmt.Errorf("no active transaction")
	}

	req := &protocol.Request{
		Operation: protocol.OpCommitTx,
		TxID:      c.txID,
	}

	resp, err := c.network.SendRequest(req)
	if err != nil {
		return err
	}

	switch resp.Status {
	case protocol.StatusOK:
		fmt.Printf("Transaction committed: %s\n", c.txID)
		c.txID = ""
	case protocol.StatusTxAborted:
		fmt.Printf("Transaction aborted: %s\n", c.txID)
		c.txID = ""
	default:
		fmt.Printf("Error: %s\n", resp.Message)
	}

	return nil
}

func (c *Client) handleRollback() error {
	if c.txID == "" {
		return fmt.Errorf("no active transaction")
	}

	req := &protocol.Request{
		Operation: protocol.OpRollbackTx,
		TxID:      c.txID,
	}

	resp, err := c.network.SendRequest(req)
	if err != nil {
		return err
	}

	if resp.Status == protocol.StatusOK {
		fmt.Printf("Transaction rolled back: %s\n", c.txID)
		c.txID = ""
	} else {
		fmt.Printf("Error: %s\n", resp.Message)
	}

	return nil
}

func (c *Client) handleStats() error {
	req := &protocol.Request{
		Operation: protocol.OpStats,
	}

	resp, err := c.network.SendRequest(req)
	if err != nil {
		return err
	}

	if resp.Status == protocol.StatusOK {
		var stats map[string]interface{}
		if err := json.Unmarshal(resp.Value, &stats); err == nil {
			prettyJSON, _ := json.MarshalIndent(stats, "", "  ")
			fmt.Println(string(prettyJSON))
		} else {
			fmt.Printf("Stats: %s\n", string(resp.Value))
		}
	} else {
		fmt.Printf("Error: %s\n", resp.Message)
	}

	return nil
}

func (c *Client) handleBenchmark(parts []string) error {
	if len(parts) < 2 {
		return fmt.Errorf("usage: BENCHMARK <operations> [key_prefix] [value_size]")
	}

	operations, err := strconv.Atoi(parts[1])
	if err != nil {
		return fmt.Errorf("invalid operations count: %v", err)
	}

	keyPrefix := "bench_key_"
	if len(parts) > 2 {
		keyPrefix = parts[2]
	}

	valueSize := 100
	if len(parts) > 3 {
		valueSize, err = strconv.Atoi(parts[3])
		if err != nil {
			return fmt.Errorf("invalid value size: %v", err)
		}
	}

	value := strings.Repeat("x", valueSize)

	fmt.Printf("Running benchmark: %d operations\n", operations)
	start := time.Now()

	for i := 0; i < operations; i++ {
		key := fmt.Sprintf("%s%d", keyPrefix, i)

		putReq := &protocol.Request{
			Operation: protocol.OpPut,
			Key:       key,
			Value:     []byte(value),
		}

		if _, err := c.network.SendRequest(putReq); err != nil {
			fmt.Printf("PUT error at operation %d: %v\n", i, err)
			continue
		}

		getReq := &protocol.Request{
			Operation: protocol.OpGet,
			Key:       key,
		}

		if _, err := c.network.SendRequest(getReq); err != nil {
			fmt.Printf("GET error at operation %d: %v\n", i, err)
		}

		if i%1000 == 0 && i > 0 {
			fmt.Printf("Completed %d operations...\n", i)
		}
	}

	duration := time.Since(start)
	opsPerSec := float64(operations*2) / duration.Seconds()

	fmt.Printf("Benchmark completed:\n")
	fmt.Printf("  Operations: %d (PUT+GET)\n", operations*2)
	fmt.Printf("  Duration: %v\n", duration)
	fmt.Printf("  Ops/sec: %.2f\n", opsPerSec)
	fmt.Printf("  Avg latency: %v\n", duration/time.Duration(operations*2))

	return nil
}

func (c *Client) handleBatch(parts []string) error {
	if len(parts) < 2 {
		return fmt.Errorf("usage: BATCH operation key [value] [operation key [value]]...")
	}

	var batch []protocol.BatchItem
	for i := 1; i < len(parts); {
		if i >= len(parts) {
			break
		}

		opStr := strings.ToUpper(parts[i])
		var op protocol.OperationType

		switch opStr {
		case "PUT":
			op = protocol.OpPut
		case "DELETE", "DEL":
			op = protocol.OpDelete
		default:
			return fmt.Errorf("invalid batch operation: %s", opStr)
		}

		if i+1 >= len(parts) {
			return fmt.Errorf("missing key for operation %s", opStr)
		}

		key := parts[i+1]
		var value []byte

		if op == protocol.OpPut {
			if i+2 >= len(parts) {
				return fmt.Errorf("missing value for PUT operation")
			}
			value = []byte(parts[i+2])
			i += 3
		} else {
			i += 2
		}

		batch = append(batch, protocol.BatchItem{
			Operation: op,
			Key:       key,
			Value:     value,
		})
	}

	req := &protocol.Request{
		Operation: protocol.OpBatch,
		Batch:     batch,
	}

	resp, err := c.network.SendRequest(req)
	if err != nil {
		return err
	}

	switch resp.Status {
	case protocol.StatusOK:
		fmt.Printf("Batch operation completed (%d items)\n", len(batch))
	case protocol.StatusNotLeader:
		fmt.Printf("Not leader, try: %s\n", resp.LeaderID)
	default:
		fmt.Printf("Error: %s\n", resp.Message)
	}

	return nil
}