package ring

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
	"strconv"
	"sync"
)

// Node represents a backend server
type Node struct {
	ID   string `json:"id"`
	Addr string `json:"addr"`
}

// HashRing is a thread-safe consistent hash ring with virtual nodes
type HashRing struct {
	replicas int
	keys     []uint64
	hashMap  map[uint64]Node
	nodes    map[string]Node
	mu       sync.RWMutex
}

// New creates a new HashRing with given virtual node replicas
func New(replicas int) *HashRing {
	if replicas <= 0 {
		replicas = 100
	}
	return &HashRing{
		replicas: replicas,
		hashMap:  make(map[uint64]Node),
		nodes:    make(map[string]Node),
	}
}

func (r *HashRing) hashKey(s string) uint64 {
	h := sha256.Sum256([]byte(s))
	return binary.BigEndian.Uint64(h[:8])
}

// Add inserts a node and its virtual nodes into the ring
func (r *HashRing) Add(n Node) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.nodes[n.ID]; exists {
		// update address if changed
		r.nodes[n.ID] = n
		// remove and re-add to update virtual nodes
		r.removeLocked(n.ID)
	}
	r.nodes[n.ID] = n
	for i := 0; i < r.replicas; i++ {
		key := r.hashKey(n.ID + "#" + strconv.Itoa(i))
		r.keys = append(r.keys, key)
		r.hashMap[key] = n
	}
	sort.Slice(r.keys, func(i, j int) bool { return r.keys[i] < r.keys[j] })
}

// Remove deletes a node and its virtual nodes from the ring
func (r *HashRing) Remove(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.removeLocked(nodeID)
}

func (r *HashRing) removeLocked(nodeID string) {
	if _, ok := r.nodes[nodeID]; !ok {
		return
	}
	delete(r.nodes, nodeID)
	// rebuild keys slice without this node's virtual nodes
	newKeys := make([]uint64, 0, len(r.keys))
	for _, k := range r.keys {
		if r.hashMap[k].ID == nodeID {
			delete(r.hashMap, k)
			continue
		}
		newKeys = append(newKeys, k)
	}
	r.keys = newKeys
}

// Get returns the node responsible for the given key
func (r *HashRing) Get(key string) (Node, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.keys) == 0 {
		return Node{}, false
	}
	h := r.hashKey(key)
	idx := sort.Search(len(r.keys), func(i int) bool { return r.keys[i] >= h })
	if idx == len(r.keys) {
		idx = 0
	}
	n := r.hashMap[r.keys[idx]]
	return n, true
}

// List returns all registered nodes
func (r *HashRing) List() []Node {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Node, 0, len(r.nodes))
	for _, n := range r.nodes {
		out = append(out, n)
	}
	return out
}

// Distribution returns counts of keys per node for a set of keys
func (r *HashRing) Distribution(keys []string) map[string]int {
	m := make(map[string]int)
	for _, k := range keys {
		if n, ok := r.Get(k); ok {
			m[n.ID]++
		}
	}
	return m
}

// Debug helper
func (r *HashRing) String() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return fmt.Sprintf("nodes=%d virtualKeys=%d", len(r.nodes), len(r.keys))
}
