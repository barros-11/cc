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

	// mu protects concurrent access to closed state, the queue and Nodes map.
	mu     sync.Mutex
	closed bool

	// queue holds outgoing publications. It has no size limit because dropping
	// would lose a publication already ACKed to its publisher; eviction bounds it.
	queue []protocol.Data

	// queueChanged wakes Dequeue when a publication arrives or the session closes.
	queueChanged *sync.Cond

	// Nodes maps a subscription filter string (e.g. "north/*") to the exact
	// TrieNode where this subscriber is registered.
	Nodes map[string]*TrieNode
}

// NewSubscriberSession constructs a new subscriber session with an empty queue.
func NewSubscriberSession(id string, conn net.Conn, addr netip.AddrPort) *SubscriberSession {
	session := &SubscriberSession{
		ID:        id,
		TCPConn:   conn,
		DataAddr:  addr,
		CreatedAt: time.Now(),
		Nodes:     make(map[string]*TrieNode),
	}
	session.queueChanged = sync.NewCond(&session.mu)
	return session
}

// Enqueue adds a publication to the subscriber's outgoing queue without ever
// waiting for the subscriber. It returns false only if the session is closed.
func (s *SubscriberSession) Enqueue(d protocol.Data) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return false
	}

	s.queue = append(s.queue, d)
	s.queueChanged.Signal()
	return true
}

// Dequeue blocks until a publication is queued and returns the oldest one.
// It returns false once the session is closed.
func (s *SubscriberSession) Dequeue() (protocol.Data, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for len(s.queue) == 0 && !s.closed {
		s.queueChanged.Wait()
	}
	if s.closed {
		return protocol.Data{}, false
	}

	next := s.queue[0]
	s.queue[0] = protocol.Data{} // lets the payload be freed while the queue lives on
	s.queue = s.queue[1:]
	return next, true
}

// Close closes the subscriber's TCP connection, discards its queue and marks
// the session as closed. It is safe to call Close multiple times concurrently.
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

	s.queue = nil
	s.queueChanged.Broadcast()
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
