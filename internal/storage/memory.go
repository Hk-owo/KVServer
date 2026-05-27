package storage

import (
	"bytes"
	"encoding/gob"
	"errors"
	"sync"
)

var ErrKeyNotFound = errors.New("key not found")

type MemoryStorage struct {
	mu   sync.RWMutex
	data map[string]string
}

func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{
		data: make(map[string]string),
	}
}

func (m *MemoryStorage) Get(key string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	val, ok := m.data[key]
	if !ok {
		return "", ErrKeyNotFound
	}
	return val, nil
}

func (m *MemoryStorage) Set(key string, value string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.data[key] = value
	return nil
}

func (m *MemoryStorage) Delete(key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.data, key)
	return nil
}

// Serialize 把当前状态序列化，供快照使用
func (m *MemoryStorage) Serialize() ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(m.data); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// LoadFromSnapshot 从快照数据恢复状态机
func (m *MemoryStorage) LoadFromSnapshot(data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	var d map[string]string
	if err := gob.NewDecoder(bytes.NewBuffer(data)).Decode(&d); err != nil {
		return err
	}
	m.data = d
	return nil
}
