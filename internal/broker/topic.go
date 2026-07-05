package broker

import "fmt"

type Topic struct {
	name       string
	partitions []*Partition
}

func NewTopic(name string, numPartitions int, dataDir string) (*Topic, error) {
	parts := make([]*Partition, numPartitions)
	for i := 0; i < numPartitions; i++ {
		path := fmt.Sprintf("%s/%s-%d.log", dataDir, name, i)
		p, err := newPartition(path)
		if err != nil {
			return nil, err
		}
		parts[i] = p
	}
	return &Topic{
		name:       name,
		partitions: parts,
	}, nil
}

func (t *Topic) Name() string {
	return t.name
}

func (t *Topic) NumPartitions() int {
	return len(t.partitions)
}

func (t *Topic) Partition(i int) (*Partition, bool) {
	if i < 0 || i >= len(t.partitions) {
		return nil, false
	}
	return t.partitions[i], true
}
