// Package store is the key-value state machine that sits on top of Raft.
package store

import (
	"sync"

	"github.com/student/raft-kv/internal/raft"
)

// Command is the type stored in each Raft log entry.
type Command struct {
	Op    string `json:"op"`    // "set"
	Key   string `json:"key"`
	Value string `json:"value"`
}

// KV applies committed Raft log entries to an in-memory map.
type KV struct {
	mu          sync.RWMutex
	data        map[string]string
	lastApplied int
}

// New creates a KV store and starts a goroutine that drains applyCh.
func New(applyCh <-chan raft.ApplyMsg) *KV {
	kv := &KV{data: make(map[string]string)}
	go kv.apply(applyCh)
	return kv
}

func (kv *KV) apply(ch <-chan raft.ApplyMsg) {
	for msg := range ch {
		cmd, ok := msg.Command.(Command)
		if !ok {
			// Commands come through as map[string]interface{} after JSON round-trip.
			if m, ok2 := msg.Command.(map[string]interface{}); ok2 {
				cmd = Command{
					Op:    str(m["op"]),
					Key:   str(m["key"]),
					Value: str(m["value"]),
				}
			} else {
				continue
			}
		}
		if cmd.Op == "set" {
			kv.mu.Lock()
			kv.data[cmd.Key] = cmd.Value
			kv.lastApplied = msg.Index
			kv.mu.Unlock()
		}
	}
}

func str(v interface{}) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

// Get returns the value for key and whether it was found.
func (kv *KV) Get(key string) (string, bool) {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	v, ok := kv.data[key]
	return v, ok
}

// Applied returns the last applied log index.
func (kv *KV) Applied() int {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	return kv.lastApplied
}
