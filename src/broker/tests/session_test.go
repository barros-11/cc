package tests

import (
	"net"
	"net/netip"
	"testing"
	"time"

	"cc/broker"
	"cc/protocol"
)

// TestPublisherSession verifies initialization of publisher session.
func TestPublisherSession(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	addr := netip.MustParseAddrPort("127.0.0.1:9000")
	pub := broker.NewPublisherSession("pub1", c1, addr)

	if pub.ID != "pub1" {
		t.Fatalf("expected pub1, got %s", pub.ID)
	}
	if pub.DataAddr != addr {
		t.Fatalf("expected %s, got %s", addr, pub.DataAddr)
	}
	if pub.TCPConn != c1 {
		t.Fatalf("expected TCPConn to match")
	}
}

// TestSubscriberSession_EnqueueAndDrain verifies normal queuing and draining.
func TestSubscriberSession_EnqueueAndDrain(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	addr := netip.MustParseAddrPort("127.0.0.1:9001")
	sub := broker.NewSubscriberSession("sub1", c1, addr, 10)

	msg := protocol.Data{
		QoS:   protocol.G1,
		MsgID: 42,
		Topic: "north/station1/temp",
	}

	ok := sub.Enqueue(msg)
	if !ok {
		t.Fatalf("expected Enqueue to succeed")
	}

	select {
	case received := <-sub.Queue:
		if received.MsgID != 42 || received.Topic != "north/station1/temp" {
			t.Fatalf("unexpected message content: %+v", received)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatalf("timed out waiting for queued message")
	}
}

// TestSubscriberSession_QueueFullDrop verifies that when the queue fills up,
// subsequent enqueues drop cleanly without blocking the caller.
func TestSubscriberSession_QueueFullDrop(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	addr := netip.MustParseAddrPort("127.0.0.1:9001")
	queueSize := 5
	sub := broker.NewSubscriberSession("sub1", c1, addr, queueSize)

	// Fill queue to capacity
	for i := 0; i < queueSize; i++ {
		ok := sub.Enqueue(protocol.Data{MsgID: uint32(i)})
		if !ok {
			t.Fatalf("expected enqueue %d to succeed", i)
		}
	}

	// Queue is now full: next enqueue MUST drop and return false immediately
	dropped := sub.Enqueue(protocol.Data{MsgID: 999})
	if dropped {
		t.Fatalf("expected enqueue on full queue to drop and return false")
	}
}

// TestSubscriberSession_EnqueueClosed verifies that enqueueing on a closed session returns false.
func TestSubscriberSession_EnqueueClosed(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	addr := netip.MustParseAddrPort("127.0.0.1:9001")
	sub := broker.NewSubscriberSession("sub1", c1, addr, 10)

	if err := sub.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	ok := sub.Enqueue(protocol.Data{MsgID: 1})
	if ok {
		t.Fatalf("expected Enqueue on closed session to return false")
	}
}

// TestSubscriberSession_CloseIdempotence verifies multiple Close calls are safe.
func TestSubscriberSession_CloseIdempotence(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	addr := netip.MustParseAddrPort("127.0.0.1:9001")
	sub := broker.NewSubscriberSession("sub1", c1, addr, 10)

	// Multiple closes must not panic or error
	for i := 0; i < 3; i++ {
		if err := sub.Close(); err != nil {
			t.Fatalf("unexpected error on Close call %d: %v", i, err)
		}
	}
}

// TestSubscriberSession_AddPopDrainNodes verifies O(1) filter-to-node tracking.
func TestSubscriberSession_AddPopDrainNodes(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	addr := netip.MustParseAddrPort("127.0.0.1:9001")
	sub := broker.NewSubscriberSession("sub1", c1, addr, 10)

	node1 := broker.NewTrieNode("north")
	node2 := broker.NewTrieNode("station1")

	sub.AddNode("north/*", node1)
	sub.AddNode("north/station1/*", node2)

	// Pop single node
	popped := sub.PopNode("north/*")
	if popped != node1 {
		t.Fatalf("expected node1, got %v", popped)
	}

	// Pop again: should be nil since it was already removed
	if secondPop := sub.PopNode("north/*"); secondPop != nil {
		t.Fatalf("expected nil on second pop, got %v", secondPop)
	}

	// Drain remaining nodes
	drained := sub.DrainNodes()
	if len(drained) != 1 || drained["north/station1/*"] != node2 {
		t.Fatalf("unexpected drained map: %+v", drained)
	}

	// After drain, session Nodes map must be empty
	afterDrain := sub.DrainNodes()
	if len(afterDrain) != 0 {
		t.Fatalf("expected empty map after drain, got %d items", len(afterDrain))
	}
}
