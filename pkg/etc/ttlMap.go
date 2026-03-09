package etc

import (
	"context"
	"sync"
	"time"
)

type TTLMap struct {
	mu     sync.RWMutex
	data   map[string]time.Time
	cancel context.CancelFunc
}

func NewTTLMap(ctx context.Context) *TTLMap {
	ctx, cancel := context.WithCancel(ctx)
	m := &TTLMap{
		data:   make(map[string]time.Time),
		cancel: cancel,
	}
	go m.expireCheckLoop(ctx)
	return m
}

func (m *TTLMap) Set(key string, ttl time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = time.Now().Add(ttl)
}

func (m *TTLMap) Get(key string) (time.Time, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if val, ok := m.data[key]; ok {
		return val, true
	}
	return time.Time{}, false
}

func (m *TTLMap) Stop() {
	m.cancel()
}

func (m *TTLMap) expireCheckLoop(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.mu.Lock()
			for key, expiration := range m.data {
				if time.Now().After(expiration) {
					delete(m.data, key)
				}
			}
			m.mu.Unlock()
		}
	}
}
