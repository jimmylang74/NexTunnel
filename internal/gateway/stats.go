package gateway

import (
	"sync"
	"sync/atomic"
	"time"
)

// Stats tracks gateway statistics.
type Stats struct {
	mu                sync.RWMutex
	nodesOnline       int
	clientsOnline     int
	totalBytes        int64
	nodeConnectTime   map[string]time.Time
	clientConnectTime map[string]time.Time
	totalNodes        int64
	totalClients      int64
}

// NewStats creates a new Stats collector.
func NewStats() *Stats {
	return &Stats{
		nodeConnectTime:   make(map[string]time.Time),
		clientConnectTime: make(map[string]time.Time),
	}
}

func (s *Stats) NodeConnected(name string) {
	s.mu.Lock()
	s.nodesOnline++
	s.totalNodes++
	s.nodeConnectTime[name] = time.Now()
	s.mu.Unlock()
	atomic.AddInt64(&s.totalBytes, 0)
}

func (s *Stats) NodeDisconnected(name string) {
	s.mu.Lock()
	s.nodesOnline--
	delete(s.nodeConnectTime, name)
	s.mu.Unlock()
}

func (s *Stats) ClientConnected(name string) {
	s.mu.Lock()
	s.clientsOnline++
	s.totalClients++
	s.clientConnectTime[name] = time.Now()
	s.mu.Unlock()
}

func (s *Stats) ClientDisconnected(name string) {
	s.mu.Lock()
	s.clientsOnline--
	delete(s.clientConnectTime, name)
	s.mu.Unlock()
}

func (s *Stats) RecordTraffic(bytes int64) {
	atomic.AddInt64(&s.totalBytes, bytes)
}

// Snapshot returns a snapshot of current statistics.
func (s *Stats) Snapshot() map[string]interface{} {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return map[string]interface{}{
		"nodes_online":   s.nodesOnline,
		"clients_online": s.clientsOnline,
		"total_bytes":    atomic.LoadInt64(&s.totalBytes),
		"total_nodes":    s.totalNodes,
		"total_clients":  s.totalClients,
	}
}
