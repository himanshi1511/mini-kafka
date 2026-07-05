package storage

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"time"
)

// Record is one entry read back from disk.
type Record struct {
	Value     []byte
	Timestamp time.Time
}

type Store struct {
	file *os.File
}

func Open(path string) (*Store, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	return &Store{file: f}, nil
}

// Write stores: [4-byte length][8-byte unix-nano timestamp][payload].
func (s *Store) Write(msg []byte) error {
	length := uint32(len(msg))
	ts := time.Now().UnixNano()

	if err := binary.Write(s.file, binary.BigEndian, length); err != nil {
		return err
	}
	if err := binary.Write(s.file, binary.BigEndian, ts); err != nil {
		return err
	}
	_, err := s.file.Write(msg)
	return err
}

// ReadAll rewinds the file and reads every record.
func (s *Store) ReadAll() ([]Record, error) {
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}

	var records []Record
	for {
		var length uint32
		if err := binary.Read(s.file, binary.BigEndian, &length); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}

		var tsNano int64
		if err := binary.Read(s.file, binary.BigEndian, &tsNano); err != nil {
			return nil, err
		}

		msg := make([]byte, length)
		if _, err := io.ReadFull(s.file, msg); err != nil {
			return nil, err
		}

		records = append(records, Record{
			Value:     msg,
			Timestamp: time.Unix(0, tsNano),
		})
	}
	return records, nil
}

func (s *Store) Close() error {
	return s.file.Close()
}
