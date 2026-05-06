package wsclient

import (
	"sort"
	"sync"
)

type SubscriptionManager struct {
	mu   sync.RWMutex
	subs map[string][]byte
}

func newSubscriptionManager() *SubscriptionManager {
	return &SubscriptionManager{
		subs: make(map[string][]byte),
	}
}

func (s *SubscriptionManager) Add(key string, msg []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.subs[key]; exists {
		return false
	}

	cp := make([]byte, len(msg))
	copy(cp, msg)

	s.subs[key] = cp
	return true
}

func (s *SubscriptionManager) Remove(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.subs, key)
}

func (s *SubscriptionManager) Replay(fn func([]byte) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()

	keys := make([]string, 0, len(s.subs))
	for k := range s.subs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if err := fn(s.subs[k]); err != nil {
			return err
		}
	}
	return nil
}

func (s *SubscriptionManager) Clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subs = make(map[string][]byte)
}
