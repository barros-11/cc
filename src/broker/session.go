package broker

import (
	"net"
	"net/netip"
	"sync"
	"time"

	"cc/protocol"
)

// PublisherSession represents an active sensor connected over TCP.
// It is intentionally minimal: publishers do not receive publications,
// have no queues, and hold no tree subscriptions.
type PublisherSession struct {
	ID       string         // Node identifier (e.g. "pub1")
	TCPConn  net.Conn       // Active TCP control connection
	DataAddr netip.AddrPort // IP and UDP port announced in HELLO
}

// NewPublisherSession constructs a new publisher session.
func NewPublisherSession(id string, conn net.Conn, addr netip.AddrPort) *PublisherSession {
	return &PublisherSession{
		ID:       id,
		TCPConn:  conn,
		DataAddr: addr,
	}
}

// SubscriberSession represents an active operations centre connected over TCP.
// It holds an outgoing publication queue for fan-out isolation and pointers
// to the Trie nodes where it is subscribed for fast cleanup.
type SubscriberSession struct {
	ID        string         // Node identifier (e.g. "sub1")
	TCPConn   net.Conn       // Active TCP control connection (used to close on eviction)
	DataAddr  netip.AddrPort // IP and UDP port where EventCast datagrams are delivered
	CreatedAt time.Time      // Timestamp when session was established

	// Queue is a buffered channel holding outgoing publications.
	// A dedicated goroutine drains this channel and calls transport.Send,
	// ensuring a slow/frozen subscriber never blocks other subscribers.
	Queue chan protocol.Data

	// mu protects concurrent access to closed state and Nodes map.
	mu     sync.Mutex
	closed bool

	// Nodes maps a subscription filter string (e.g. "north/*") to the exact
	// TrieNode where this subscriber is registered.
	Nodes map[string]*TrieNode
}

// NewSubscriberSession constructs a new subscriber session with a buffered queue.
func NewSubscriberSession(id string, conn net.Conn, addr netip.AddrPort, queueSize int) *SubscriberSession {
	return &SubscriberSession{
		ID:        id,
		TCPConn:   conn,
		DataAddr:  addr,
		CreatedAt: time.Now(),
		Queue:     make(chan protocol.Data, queueSize),
		Nodes:     make(map[string]*TrieNode),
	}
}

// Enqueue attempts to place a publication onto the subscriber's outgoing queue.
// It never blocks the caller: if the queue is full, it drops the message and returns false.
func (s *SubscriberSession) Enqueue(d protocol.Data) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return false
	}

	select {
	case s.Queue <- d:
		return true
	default:
		// Queue is full: subscriber is too slow or frozen.
		// Dropping prevents the broker's dispatch loop from blocking.
		return false
	}
}

// Close closes the subscriber's TCP connection and marks the session as closed.
// It is safe to call Close multiple times concurrently.
func (s *SubscriberSession) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true

	var err error
	if s.TCPConn != nil {
		err = s.TCPConn.Close()
	}

	close(s.Queue)
	return err
}

// AddNode registers a pointer to the TrieNode for a given filter.
func (s *SubscriberSession) AddNode(filter string, node *TrieNode) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Nodes[filter] = node
}

// PopNode retrieves and removes a single node pointer in O(1).
// Zero memory copying, zero map cloning.
func (s *SubscriberSession) PopNode(filter string) *TrieNode {
	s.mu.Lock()
	defer s.mu.Unlock()

	node, exists := s.Nodes[filter]
	if exists {
		delete(s.Nodes, filter)
		return node
	}
	return nil
}

// DrainNodes steals the entire nodes map in O(1) and replaces it with an empty map.
// Zero elements are copied, and no memory allocations occur.
func (s *SubscriberSession) DrainNodes() map[string]*TrieNode {
	s.mu.Lock()
	defer s.mu.Unlock()

	nodes := s.Nodes
	s.Nodes = make(map[string]*TrieNode)
	return nodes
}
