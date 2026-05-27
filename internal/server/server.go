package server

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/codedab/raft-kv/internal/kvstore"
	"github.com/codedab/raft-kv/internal/raft"
)

const commandTimeout = 5 * time.Second

// Server hosts both the KV API and Raft RPC endpoints
type Server struct {
	node    *raft.Node
	store   *kvstore.Store
	httpSrv *http.Server
}

// New creates and starts the HTTP server on the given address
func New(addr string, node *raft.Node, store *kvstore.Store) *Server {
	s := &Server{node: node, store: store}
	mux := http.NewServeMux()

	// KV API
	mux.HandleFunc("/kv/", s.handleKV)
	mux.HandleFunc("/status", s.handleStatus)

	// Raft RPC endpoints (called by peers)
	mux.HandleFunc("/raft/request-vote", s.handleRequestVote)
	mux.HandleFunc("/raft/append-entries", s.handleAppendEntries)
	mux.HandleFunc("/raft/install-snapshot", s.handleInstallSnapshot)

	s.httpSrv = &http.Server{Addr: addr, Handler: mux}
	return s
}

// Start begins serving requests
func (s *Server) Start() error {
	log.Printf("[server] listening on %s", s.httpSrv.Addr)
	return s.httpSrv.ListenAndServe()
}

// Shutdown gracefully stops the server
func (s *Server) Shutdown(ctx context.Context) error {
	return s.httpSrv.Shutdown(ctx)
}

// --- KV Handlers ---

func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Path[len("/kv/"):]
	if key == "" {
		http.Error(w, "missing key", http.StatusBadRequest)
		return
	}

	switch r.Method {
	case http.MethodGet:
		value, ok := s.store.Get(key)
		if !ok {
			http.Error(w, "key not found", http.StatusNotFound)
			return
		}
		writeJSON(w, map[string]string{"key": key, "value": value})

	case http.MethodPut:
		var body struct {
			Value string `json:"value"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "invalid body", http.StatusBadRequest)
			return
		}
		ch := s.store.Set(key, body.Value)
		select {
		case result := <-ch:
			if result.Error != nil {
				if result.Error == kvstore.ErrNotLeader {
					w.Header().Set("X-Leader-ID", s.node.GetLeaderID())
					http.Error(w, "not the leader", http.StatusTemporaryRedirect)
					return
				}
				http.Error(w, result.Error.Error(), http.StatusInternalServerError)
				return
			}
			writeJSON(w, map[string]string{"key": key, "value": body.Value})
		case <-time.After(commandTimeout):
			http.Error(w, "timeout", http.StatusGatewayTimeout)
		}

	case http.MethodDelete:
		ch := s.store.Delete(key)
		select {
		case result := <-ch:
			if result.Error != nil {
				if result.Error == kvstore.ErrNotLeader {
					w.Header().Set("X-Leader-ID", s.node.GetLeaderID())
					http.Error(w, "not the leader", http.StatusTemporaryRedirect)
					return
				}
				http.Error(w, result.Error.Error(), http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		case <-time.After(commandTimeout):
			http.Error(w, "timeout", http.StatusGatewayTimeout)
		}

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	term, isLeader := s.node.GetState()
	writeJSON(w, map[string]interface{}{
		"leader":    isLeader,
		"leader_id": s.node.GetLeaderID(),
		"term":      term,
	})
}

// --- Raft RPC Handlers ---

func (s *Server) handleRequestVote(w http.ResponseWriter, r *http.Request) {
	var args raft.RequestVoteArgs
	if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var reply raft.RequestVoteReply
	s.node.RequestVote(&args, &reply)
	writeJSON(w, reply)
}

func (s *Server) handleAppendEntries(w http.ResponseWriter, r *http.Request) {
	var args raft.AppendEntriesArgs
	if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var reply raft.AppendEntriesReply
	s.node.AppendEntries(&args, &reply)
	writeJSON(w, reply)
}

func (s *Server) handleInstallSnapshot(w http.ResponseWriter, r *http.Request) {
	var args raft.InstallSnapshotArgs
	if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var reply raft.InstallSnapshotReply
	s.node.InstallSnapshot(&args, &reply)
	writeJSON(w, reply)
}

// --- Utility ---

func writeJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}
