package storage

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"sync"
)

// OffsetEntry is one committed offset record replayed from disk.
type OffsetEntry struct {
	Key    string // "group:topic:partition"
	Offset uint64
}

// OffsetLog is an append-only log of consumer group offset commits.
// Wire format per record: [2-byte key_len][key_bytes][8-byte offset]
type OffsetLog struct {
	mu   sync.Mutex
	file *os.File
}

// OpenOffsetLog opens (or creates) the offset log at path.
// It replays all existing entries and returns them alongside the log.
func OpenOffsetLog(path string) (*OffsetLog, []OffsetEntry, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, nil, err
	}
	ol := &OffsetLog{file: f}
	entries, err := ol.readAll()
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		f.Close()
		return nil, nil, err
	}
	return ol, entries, nil
}

// Write appends an offset commit record to the log.
func (o *OffsetLog) Write(key string, offset uint64) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	keyBytes := []byte(key)
	if err := binary.Write(o.file, binary.BigEndian, uint16(len(keyBytes))); err != nil {
		return err
	}
	if _, err := o.file.Write(keyBytes); err != nil {
		return err
	}
	return binary.Write(o.file, binary.BigEndian, offset)
}

func (o *OffsetLog) readAll() ([]OffsetEntry, error) {
	if _, err := o.file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	var entries []OffsetEntry
	for {
		var keyLen uint16
		if err := binary.Read(o.file, binary.BigEndian, &keyLen); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		key := make([]byte, keyLen)
		if _, err := io.ReadFull(o.file, key); err != nil {
			return nil, err
		}
		var offset uint64
		if err := binary.Read(o.file, binary.BigEndian, &offset); err != nil {
			return nil, err
		}
		entries = append(entries, OffsetEntry{Key: string(key), Offset: offset})
	}
	return entries, nil
}

func (o *OffsetLog) Close() error {
	return o.file.Close()
}
