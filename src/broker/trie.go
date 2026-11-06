package broker

import (
	"strings"
	"sync"

	"cc/protocol"
)

// TrieNode represents a topic level in the 3-level hierarchy (region, station, or metric).
// With fixed 3-level depth:
// - Level 1 (region): Subs contains subscribers of "region/*"
// - Level 2 (station): Subs contains subscribers of "region/station/*"
// - Level 3 (metric): Subs contains subscribers of the exact topic "region/station/metric"
type TrieNode struct {
	Name     string
	Children map[string]*TrieNode
	Subs     map[*SubscriberSession]protocol.QoS
}

// NewTrieNode creates and initializes an empty TrieNode.
func NewTrieNode(name string) *TrieNode {
	return &TrieNode{
		Name:     name,
		Children: make(map[string]*TrieNode),
		Subs:     make(map[*SubscriberSession]protocol.QoS),
	}
}

// Trie represents the hierarchical subscription tree.
// It uses a Read/Write mutex (sync.RWMutex) so multiple UDP dispatchers
// can match topics concurrently without blocking each other.
type Trie struct {
	root *TrieNode
	mu   sync.RWMutex
}

// NewTrie creates and initializes an empty Trie with a root node.
func NewTrie() *Trie {
	return &Trie{
		root: NewTrieNode(""),
	}
}

// AddSubscription registers a subscriber for a filter (e.g. "north/*", "north/station7/*", or "north/station7/temp").
// Wildcards "/*" are stripped so the subscriber is placed directly on the corresponding level node.
// Locks are never nested: t.mu is released BEFORE sub.AddNode is called.
func (t *Trie) AddSubscription(sub *SubscriberSession, filter string, qos protocol.QoS) {
	// Strip trailing "/*" to target the exact parent node directly
	cleanPath := strings.TrimSuffix(filter, "/*")
	parts := strings.Split(cleanPath, "/")

	t.mu.Lock()
	current := t.root

	for _, part := range parts {
		child, exists := current.Children[part]
		if !exists {
			child = NewTrieNode(part)
			current.Children[part] = child
		}
		current = child
	}

	// Register subscriber directly on this level's node
	current.Subs[sub] = qos
	targetNode := current

	// Release Trie lock before taking session lock (deadlock-free!)
	t.mu.Unlock()

	// Store back-pointer in subscriber's session for O(1) removal
	sub.AddNode(filter, targetNode)
}

// RemoveSubscription removes a specific filter for a subscriber in O(1) without cloning any map.
// Locks are never nested: PopNode finishes and releases sub.mu before t.mu is acquired.
func (t *Trie) RemoveSubscription(sub *SubscriberSession, filter string) {
	node := sub.PopNode(filter)
	if node == nil {
		return
	}

	t.mu.Lock()
	delete(node.Subs, sub)
	t.mu.Unlock()
}

// RemoveSubscriber removes the subscriber from every tree node it subscribed to.
// Called when a subscriber disconnects or is evicted.
// Zero map cloning, zero repeated lock contention, zero deadlock risk.
func (t *Trie) RemoveSubscriber(sub *SubscriberSession) {
	nodes := sub.DrainNodes()
	if len(nodes) == 0 {
		return
	}

	t.mu.Lock()
	for _, node := range nodes {
		delete(node.Subs, sub)
	}
	t.mu.Unlock()
}

// Match walks the tree along the publication's topic path (e.g. "north/station7/temperature").
// At every level reached (region, station, metric), it collects that node's subscribers
// and immediately computes the effective QoS in a single pass without extra allocations.
// It ensures:
// 1. Each subscriber receives at most ONE copy (no duplicates from overlapping filters).
// 2. The highest matching QoS is selected for each subscriber.
// 3. The effective QoS is capped at the publication's QoS: min(subQoS, pubQoS).
func (t *Trie) Match(topic string, pubQoS protocol.QoS) map[*SubscriberSession]protocol.QoS {
	t.mu.RLock()
	defer t.mu.RUnlock()

	matches := make(map[*SubscriberSession]protocol.QoS)
	parts := strings.Split(topic, "/")
	current := t.root

	// Walk down through each level: region -> station -> metric
	for _, part := range parts {
		child, ok := current.Children[part]
		if !ok {
			// Path does not exist in the tree: stop traversing down
			break
		}
		current = child

		// Collect subscribers and compute effective QoS in a single pass
		for sub, qos := range current.Subs {
			effQoS := qos
			if pubQoS < effQoS {
				effQoS = pubQoS
			}
			if currentQoS, exists := matches[sub]; !exists || effQoS > currentQoS {
				matches[sub] = effQoS
			}
		}
	}

	return matches
}
