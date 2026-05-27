package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/codedab/raft-kv/internal/kvstore"
	"github.com/codedab/raft-kv/internal/raft"
	"github.com/codedab/raft-kv/internal/server"
)

func main() {
	// Configuration via environment variables
	nodeID := getEnv("NODE_ID", "node1")
	httpAddr := getEnv("HTTP_ADDR", ":8080")
	dataDir := getEnv("DATA_DIR", "./data")

	// PEERS format: "node1=http://localhost:8080,node2=http://localhost:8081,node3=http://localhost:8082"
	peersRaw := getEnv("PEERS", "node1=http://localhost:8080")
	peers := parsePeers(peersRaw)

	log.Printf("Starting node id=%s addr=%s peers=%v", nodeID, httpAddr, peers)

	// Set up persistence
	storage, err := raft.NewFileStorage(dataDir, nodeID)
	if err != nil {
		log.Fatalf("Failed to create storage: %v", err)
	}

	// Boot Raft node
	applyCh := make(chan raft.ApplyMsg, 256)
	node := raft.NewNode(nodeID, peers, applyCh, storage)

	// Boot KV store
	store := kvstore.NewStore(node, applyCh)

	// Boot HTTP server
	srv := server.New(httpAddr, node, store)

	// Graceful shutdown
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigCh
		log.Println("Shutting down...")
		node.Kill()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(ctx)
	}()

	if err := srv.Start(); err != nil {
		log.Fatalf("Server error: %v", err)
	}
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

// parsePeers parses "node1=http://addr1,node2=http://addr2" into a map
func parsePeers(raw string) map[string]string {
	peers := make(map[string]string)
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) == 2 {
			peers[strings.TrimSpace(kv[0])] = strings.TrimSpace(kv[1])
		}
	}
	return peers
}
