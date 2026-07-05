package api

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"mini-kafka/internal/broker"
)

//go:embed ui.html
var uiHTML []byte

type Server struct {
	broker *broker.Broker
}

func NewServer(b *broker.Broker) *Server {
	return &Server{broker: b}
}

func (s *Server) Routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ui", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(uiHTML)
	})
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("POST /topics", s.handleCreateTopic)
	mux.HandleFunc("GET /topics", s.handleListTopics)
	mux.HandleFunc("POST /produce", s.handleProduce)
	mux.HandleFunc("GET /consume", s.handleConsume)
	mux.HandleFunc("GET /offset", s.handleGetOffset)
	mux.HandleFunc("POST /offset", s.handleCommitOffset)
	return mux
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("ok"))
}

// ── Topics ────────────────────────────────────────────────────────────────────

type createTopicRequest struct {
	Name       string `json:"name"`
	Partitions int    `json:"partitions"`
}

func (s *Server) handleCreateTopic(w http.ResponseWriter, r *http.Request) {
	var req createTopicRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json body", http.StatusBadRequest)
		return
	}
	if req.Partitions < 1 {
		req.Partitions = 1
	}

	if err := s.broker.CreateTopic(req.Name, req.Partitions); err != nil {
		if errors.Is(err, broker.ErrTopicExists) {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(map[string]any{
		"name":       req.Name,
		"partitions": req.Partitions,
	})
}

func (s *Server) handleListTopics(w http.ResponseWriter, r *http.Request) {
	names := s.broker.TopicNames()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"topics": names})
}

// ── Producer ──────────────────────────────────────────────────────────────────

type produceRequest struct {
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
	Message   string `json:"message"`
}

func (s *Server) handleProduce(w http.ResponseWriter, r *http.Request) {
	var req produceRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json body", http.StatusBadRequest)
		return
	}
	if req.Message == "" {
		http.Error(w, "message cannot be empty", http.StatusBadRequest)
		return
	}

	t, ok := s.broker.Topic(req.Topic)
	if !ok {
		http.Error(w, "topic not found", http.StatusNotFound)
		return
	}

	p, ok := t.Partition(req.Partition)
	if !ok {
		http.Error(w, "partition out of range", http.StatusBadRequest)
		return
	}

	offset, err := p.Append([]byte(req.Message))
	if err != nil {
		http.Error(w, "failed to write message", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"topic":     req.Topic,
		"partition": req.Partition,
		"offset":    offset,
	})
}

// ── Consumer ──────────────────────────────────────────────────────────────────

func (s *Server) handleConsume(w http.ResponseWriter, r *http.Request) {
	topicName := r.URL.Query().Get("topic")
	partitionStr := r.URL.Query().Get("partition")
	offsetStr := r.URL.Query().Get("offset")
	wait := r.URL.Query().Get("wait") // optional: "true" enables long-poll

	if topicName == "" || partitionStr == "" || offsetStr == "" {
		http.Error(w, "topic, partition, and offset are required", http.StatusBadRequest)
		return
	}

	partitionIdx, err := strconv.Atoi(partitionStr)
	if err != nil {
		http.Error(w, "partition must be an integer", http.StatusBadRequest)
		return
	}

	offsetVal, err := strconv.ParseUint(offsetStr, 10, 64)
	if err != nil {
		http.Error(w, "offset must be a non-negative integer", http.StatusBadRequest)
		return
	}

	t, ok := s.broker.Topic(topicName)
	if !ok {
		http.Error(w, "topic not found", http.StatusNotFound)
		return
	}

	p, ok := t.Partition(partitionIdx)
	if !ok {
		http.Error(w, "partition out of range", http.StatusBadRequest)
		return
	}

	msg, ok := p.Read(offsetVal)

	// Long-poll: if the message isn't there yet and the caller asked to wait,
	// block until it arrives or the 30-second deadline expires.
	if !ok && wait == "true" {
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		msg, ok = p.WaitRead(ctx, offsetVal)
	}

	if !ok {
		http.Error(w, "offset not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"topic":     topicName,
		"partition": partitionIdx,
		"offset":    offsetVal,
		"message":   string(msg),
	})
}

// ── Consumer Group Offsets ────────────────────────────────────────────────────

func (s *Server) handleGetOffset(w http.ResponseWriter, r *http.Request) {
	group := r.URL.Query().Get("group")
	topicName := r.URL.Query().Get("topic")
	partitionStr := r.URL.Query().Get("partition")

	if group == "" || topicName == "" || partitionStr == "" {
		http.Error(w, "group, topic, and partition are required", http.StatusBadRequest)
		return
	}

	partitionIdx, err := strconv.Atoi(partitionStr)
	if err != nil {
		http.Error(w, "partition must be an integer", http.StatusBadRequest)
		return
	}

	offset, ok := s.broker.Groups().Get(group, topicName, partitionIdx)
	if !ok {
		// Group has never committed for this partition — start from 0.
		offset = 0
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"group":     group,
		"topic":     topicName,
		"partition": partitionIdx,
		"offset":    offset,
	})
}

type commitOffsetRequest struct {
	Group     string `json:"group"`
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
	Offset    uint64 `json:"offset"`
}

func (s *Server) handleCommitOffset(w http.ResponseWriter, r *http.Request) {
	var req commitOffsetRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json body", http.StatusBadRequest)
		return
	}
	if req.Group == "" || req.Topic == "" {
		http.Error(w, "group and topic are required", http.StatusBadRequest)
		return
	}

	if err := s.broker.Groups().Commit(req.Group, req.Topic, req.Partition, req.Offset); err != nil {
		http.Error(w, "failed to commit offset", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"group":     req.Group,
		"topic":     req.Topic,
		"partition": req.Partition,
		"offset":    req.Offset,
	})
}
