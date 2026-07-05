package broker

import (
	"context"
	"sync"
	"time"

	"mini-kafka/internal/storage"
)

type record struct {
	value []byte
	ts    time.Time
}

type Partition struct {
	mu         sync.Mutex
	cond       *sync.Cond
	records    []record
	baseOffset uint64
	nextOffset uint64
	store      *storage.Store
}

func newPartition(storePath string) (*Partition, error) {
	store, err := storage.Open(storePath)
	if err != nil {
		return nil, err
	}

	raw, err := store.ReadAll()
	if err != nil {
		return nil, err
	}

	records := make([]record, len(raw))
	for i, r := range raw {
		records[i] = record{value: r.Value, ts: r.Timestamp}
	}

	p := &Partition{
		records:    records,
		nextOffset: uint64(len(records)),
		store:      store,
	}
	p.cond = sync.NewCond(&p.mu)
	return p, nil
}

func (p *Partition) Append(msg []byte) (uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if err := p.store.Write(msg); err != nil {
		return 0, err
	}

	offset := p.nextOffset
	p.records = append(p.records, record{value: msg, ts: time.Now()})
	p.nextOffset++
	p.cond.Broadcast()
	return offset, nil
}

func (p *Partition) Read(offset uint64) ([]byte, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.readLocked(offset)
}

func (p *Partition) WaitRead(ctx context.Context, offset uint64) ([]byte, bool) {
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			p.cond.Broadcast()
		case <-done:
		}
	}()

	p.mu.Lock()
	defer p.mu.Unlock()

	for {
		if ctx.Err() != nil {
			return nil, false
		}
		if msg, ok := p.readLocked(offset); ok {
			return msg, true
		}
		p.cond.Wait()
	}
}

func (p *Partition) readLocked(offset uint64) ([]byte, bool) {
	if offset < p.baseOffset || offset >= p.nextOffset {
		return nil, false
	}
	return p.records[offset-p.baseOffset].value, true
}

func (p *Partition) NextOffset() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.nextOffset
}

func (p *Partition) expire(retention time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()

	cutoff := time.Now().Add(-retention)
	count := 0
	for _, r := range p.records {
		if r.ts.Before(cutoff) {
			count++
		} else {
			break
		}
	}
	if count > 0 {
		p.records = p.records[count:]
		p.baseOffset += uint64(count)
	}
}

func (p *Partition) close() error {
	return p.store.Close()
}
