package broker

import (
	"fmt"
	"sync"

	"mini-kafka/internal/storage"
)

type groupManager struct {
	mu      sync.RWMutex
	offsets map[string]uint64 // key: "group:topic:partition"
	log     *storage.OffsetLog
}

func newGroupManager(dataDir string) (*groupManager, error) {
	log, entries, err := storage.OpenOffsetLog(dataDir + "/offsets.log")
	if err != nil {
		return nil, err
	}
	offsets := make(map[string]uint64)
	for _, e := range entries {
		offsets[e.Key] = e.Offset // last write wins per key
	}
	return &groupManager{offsets: offsets, log: log}, nil
}

func (g *groupManager) Commit(group, topic string, partition int, offset uint64) error {
	key := fmt.Sprintf("%s:%s:%d", group, topic, partition)
	if err := g.log.Write(key, offset); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.offsets[key] = offset
	return nil
}

func (g *groupManager) Get(group, topic string, partition int) (uint64, bool) {
	key := fmt.Sprintf("%s:%s:%d", group, topic, partition)
	g.mu.RLock()
	defer g.mu.RUnlock()
	v, ok := g.offsets[key]
	return v, ok
}

func (g *groupManager) close() error {
	return g.log.Close()
}
