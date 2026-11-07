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

// dequeueWithin fails the test if no publication is queued shortly.
func dequeueWithin(t *testing.T, sub *broker.SubscriberSession) protocol.Data {
	t.Helper()

	dequeued := make(chan protocol.Data, 1)
	go func() {
		if publication, ok := sub.Dequeue(); ok {
			dequeued <- publication
		}
	}()

	select {
	case publication := <-dequeued:
		return publication
	case <-time.After(100 * time.Millisecond):
		t.Fatalf("timed out waiting for queued message")
		return protocol.Data{}
	}
}

// TestSubscriberSession_EnqueueAndDrain verifies normal queuing and draining.
func TestSubscriberSession_EnqueueAndDrain(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	addr := netip.MustParseAddrPort("127.0.0.1:9001")
	sub := broker.NewSubscriberSession("sub1", c1, addr)

	msg := protocol.Data{
		QoS:   protocol.G1,
		MsgID: 42,
		Topic: "north/station1/temp",
	}

	ok := sub.Enqueue(msg)
	if !ok {
		t.Fatalf("expected Enqueue to succeed")
	}

	received := dequeueWithin(t, sub)
	if received.MsgID != 42 || received.Topic != "north/station1/temp" {
		t.Fatalf("unexpected message content: %+v", received)
	}
}

// TestSubscriberSession_EnqueueKeepsEveryPublication verifies that a burst is
// never dropped and comes back in publication order.
func TestSubscriberSession_EnqueueKeepsEveryPublication(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	addr := netip.MustParseAddrPort("127.0.0.1:9001")
	sub := broker.NewSubscriberSession("sub1", c1, addr)

	const burstSize = 1000
	for i := 0; i < burstSize; i++ {
		if !sub.Enqueue(protocol.Data{MsgID: uint32(i)}) {
			t.Fatalf("expected enqueue %d to succeed", i)
		}
	}

	for i := 0; i < burstSize; i++ {
		if received := dequeueWithin(t, sub); received.MsgID != uint32(i) {
			t.Fatalf("expected MsgID %d, got %d", i, received.MsgID)
		}
	}
}

// TestSubscriberSession_CloseDiscardsQueue verifies that nothing queued survives Close.
func TestSubscriberSession_CloseDiscardsQueue(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()

	sub := broker.NewSubscriberSession("sub1", c1, netip.MustParseAddrPort("127.0.0.1:9001"))
	sub.Enqueue(protocol.Data{MsgID: 1})
	sub.Close()

	if publication, ok := sub.Dequeue(); ok {
		t.Fatalf("expected the queue to be discarded, got %+v", publication)
	}
}

// TestSubscriberSession_CloseWakesDequeue verifies that a sender waiting on an
// empty queue stops when the session closes.
func TestSubscriberSession_CloseWakesDequeue(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()

	sub := broker.NewSubscriberSession("sub1", c1, netip.MustParseAddrPort("127.0.0.1:9001"))

	stopped := make(chan struct{})
	go func() {
		sub.Dequeue()
		close(stopped)
	}()

	time.Sleep(10 * time.Millisecond)
	sub.Close()

	select {
	case <-stopped:
	case <-time.After(100 * time.Millisecond):
		t.Fatalf("Dequeue did not return after Close")
	}
}

// TestSubscriberSession_EnqueueClosed verifies that enqueueing on a closed session returns false.
func TestSubscriberSession_EnqueueClosed(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	addr := netip.MustParseAddrPort("127.0.0.1:9001")
	sub := broker.NewSubscriberSession("sub1", c1, addr)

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
	sub := broker.NewSubscriberSession("sub1", c1, addr)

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
	sub := broker.NewSubscriberSession("sub1", c1, addr)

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
