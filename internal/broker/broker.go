package broker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"mini-kafka/internal/storage"
)

var (
	ErrTopicExists   = errors.New("topic already exists")
	ErrTopicNotFound = errors.New("topic not found")
)

type Broker struct {
	mu        sync.RWMutex
	topics    map[string]*Topic
	groups    *groupManager
	dataDir   string
	retention time.Duration
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	meta      *storage.MetaStore
}

func New(dataDir string, retention time.Duration) (*Broker, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}

	meta, topicEntries, err := storage.OpenMetaStore(dataDir + "/topics.log")
	if err != nil {
		return nil, fmt.Errorf("open meta store: %w", err)
	}

	groups, err := newGroupManager(dataDir)
	if err != nil {
		meta.Close()
		return nil, fmt.Errorf("open group manager: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	b := &Broker{
		topics:    make(map[string]*Topic),
		groups:    groups,
		dataDir:   dataDir,
		retention: retention,
		cancel:    cancel,
		meta:      meta,
	}

	// Replay persisted topics.
	for _, e := range topicEntries {
		t, err := NewTopic(e.Name, e.Partitions, dataDir)
		if err != nil {
			cancel()
			return nil, fmt.Errorf("replay topic %q: %w", e.Name, err)
		}
		b.topics[e.Name] = t
	}

	b.startRetentionLoop(ctx)
	return b, nil
}

func (b *Broker) CreateTopic(name string, numPartitions int) error {
	if name == "" {
		return errors.New("topic name cannot be empty")
	}
	if numPartitions < 1 {
		return fmt.Errorf("numPartitions must be >= 1, got %d", numPartitions)
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if _, exists := b.topics[name]; exists {
		return ErrTopicExists
	}

	// Persist before mutating in-memory state so a crash here is recoverable.
	if err := b.meta.WriteTopicCreate(name, numPartitions); err != nil {
		return err
	}

	t, err := NewTopic(name, numPartitions, b.dataDir)
	if err != nil {
		return err
	}
	b.topics[name] = t
	return nil
}

func (b *Broker) Topic(name string) (*Topic, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	t, ok := b.topics[name]
	return t, ok
}

func (b *Broker) TopicNames() []string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	names := make([]string, 0, len(b.topics))
	for name := range b.topics {
		names = append(names, name)
	}
	return names
}

func (b *Broker) Groups() *groupManager {
	return b.groups
}

func (b *Broker) startRetentionLoop(ctx context.Context) {
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				b.runRetention()
			case <-ctx.Done():
				return
			}
		}
	}()
}

func (b *Broker) runRetention() {
	b.mu.RLock()
	topics := make([]*Topic, 0, len(b.topics))
	for _, t := range b.topics {
		topics = append(topics, t)
	}
	b.mu.RUnlock()

	for _, t := range topics {
		for i := 0; i < t.NumPartitions(); i++ {
			if p, ok := t.Partition(i); ok {
				p.expire(b.retention)
			}
		}
	}
}

// Close stops background goroutines and flushes all open files.
func (b *Broker) Close() {
	b.cancel()
	b.wg.Wait()

	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, t := range b.topics {
		for i := 0; i < t.NumPartitions(); i++ {
			if p, ok := t.Partition(i); ok {
				p.close()
			}
		}
	}
	b.groups.close()
	b.meta.Close()
}
