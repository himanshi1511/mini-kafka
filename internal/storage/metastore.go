package storage

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"sync"
)

// TopicEntry is one topic record replayed from disk.
type TopicEntry struct {
	Name       string
	Partitions int
}

// MetaStore is an append-only log of topic creation events.
// Wire format per record: [2-byte name_len][name_bytes][4-byte partition_count]
type MetaStore struct {
	mu   sync.Mutex
	file *os.File
}

// OpenMetaStore opens (or creates) the topic metadata log at path.
// It replays all existing entries and returns them alongside the store.
func OpenMetaStore(path string) (*MetaStore, []TopicEntry, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, nil, err
	}
	ms := &MetaStore{file: f}
	entries, err := ms.readAll()
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		f.Close()
		return nil, nil, err
	}
	return ms, entries, nil
}

// WriteTopicCreate appends a topic creation record to the log.
func (m *MetaStore) WriteTopicCreate(name string, partitions int) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	nameBytes := []byte(name)
	if err := binary.Write(m.file, binary.BigEndian, uint16(len(nameBytes))); err != nil {
		return err
	}
	if _, err := m.file.Write(nameBytes); err != nil {
		return err
	}
	return binary.Write(m.file, binary.BigEndian, uint32(partitions))
}

func (m *MetaStore) readAll() ([]TopicEntry, error) {
	if _, err := m.file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	var entries []TopicEntry
	for {
		var nameLen uint16
		if err := binary.Read(m.file, binary.BigEndian, &nameLen); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		name := make([]byte, nameLen)
		if _, err := io.ReadFull(m.file, name); err != nil {
			return nil, err
		}
		var partitions uint32
		if err := binary.Read(m.file, binary.BigEndian, &partitions); err != nil {
			return nil, err
		}
		entries = append(entries, TopicEntry{Name: string(name), Partitions: int(partitions)})
	}
	return entries, nil
}

func (m *MetaStore) Close() error {
	return m.file.Close()
}
