package broker

import (
	"fmt"
	"net"
	"net/netip"
	"os"
	"sync"
	"time"

	"cc/common"
	"cc/protocol"
	"cc/transport"
)

// EventTransport is the part of transport.Conn the broker uses, so tests can fake it.
type EventTransport interface {
	AddPeer(peer netip.AddrPort)
	RemovePeer(peer netip.AddrPort)
	Send(peer netip.AddrPort, data protocol.Data) error
	Unacked(peer netip.AddrPort) (int, time.Time)
	Close() error
}

// Broker coordinates publisher registrations, topic subscriptions,
// and datagram fan-out deliveries over UDP and TCP.
type Broker struct {
	ID          string
	Cfg         common.Config
	Trie        *Trie
	Subscribers map[string]*SubscriberSession
	PubSessions map[string]*PublisherSession
	Mu          sync.RWMutex
	Transport   EventTransport
	TCPListener net.Listener
	Done        chan struct{}
}

// NewBroker creates an unstarted Broker instance initialized with the given configuration.
func NewBroker(id string, cfg common.Config) *Broker {
	return &Broker{
		ID:          id,
		Cfg:         cfg,
		Trie:        NewTrie(),
		Subscribers: make(map[string]*SubscriberSession),
		PubSessions: make(map[string]*PublisherSession),
		Done:        make(chan struct{}),
	}
}

// Run starts the broker role, binds sockets, serves TCP and UDP traffic,
// and terminates when the configured duration expires.
func Run(id, configPath string) error {
	// Record start timestamp for mathematically rigorous duration calculation
	start := time.Now()

	// 1. Load configuration
	cfg, err := common.LoadConfig(configPath)
	if err != nil {
		return fmt.Errorf("broker %s load config: %w", id, err)
	}

	b := NewBroker(id, cfg)

	// 2. Open UDP socket for EventCast data traffic
	udpAddr := fmt.Sprintf("%s:%d", cfg.Bind, cfg.DataPort)
	udpConn, err := net.ListenPacket("udp", udpAddr)
	if err != nil {
		return fmt.Errorf("broker %s listen udp %s: %w", id, udpAddr, err)
	}

	// Initialize transport layer with default window and RTO
	connection := transport.New(udpConn, transport.Config{
		Window:     1,
		RTO:        200 * time.Millisecond,
		MaxRetries: 5,
	})
	b.Transport = connection

	// 3. Start UDP event dispatch loop
	go func() {
		_ = connection.Serve(b.Deliver)
	}()

	// 4. Open TCP listener for SubControl connections
	tcpAddr := fmt.Sprintf("%s:%d", cfg.Bind, cfg.ControlPort)
	listener, err := net.Listen("tcp", tcpAddr)
	if err != nil {
		_ = b.Transport.Close()
		return fmt.Errorf("broker %s listen tcp %s: %w", id, tcpAddr, err)
	}
	b.TCPListener = listener

	// 5. Start TCP accept loop
	go b.AcceptTCP()

	// 6. Start eviction loop for unacknowledged subscribers
	go b.EvictionLoop()

	fmt.Fprintf(os.Stderr, "broker %s started (control: %s, data: %s)\n", id, tcpAddr, udpAddr)

	// 7. Wait until duration expires (mathematically deducting setup duration)
	remaining := cfg.Duration - time.Since(start)
	if remaining > 0 {
		<-time.After(remaining)
	}

	// 8. Graceful shutdown: close sockets and signal goroutines
	b.Close()
	return nil
}

// Close stops all active listeners, closes client connections, and signals shutdown.
func (b *Broker) Close() {
	select {
	case <-b.Done:
		return // already closed
	default:
		close(b.Done)
	}

	if b.TCPListener != nil {
		_ = b.TCPListener.Close()
	}

	// Close all subscriber sessions to terminate their sender goroutines and TCP sockets
	b.Mu.Lock()
	for _, sub := range b.Subscribers {
		_ = sub.Close()
	}
	for _, pub := range b.PubSessions {
		if pub.TCPConn != nil {
			_ = pub.TCPConn.Close()
		}
	}
	b.Mu.Unlock()

	if b.Transport != nil {
		_ = b.Transport.Close()
	}
}

// Deliver is the transport.Serve callback invoked on the UDP read loop.
// It matches the published topic against the subscription Trie and enqueues
// datagram copies to matching subscribers with the appropriate effective QoS.
// This function must NOT block: Enqueue is strictly non-blocking.
func (b *Broker) Deliver(from netip.AddrPort, d protocol.Data) {
	// Find all matching subscribers and compute their effective QoS in one pass
	matches := b.Trie.Match(d.Topic, d.QoS)
	if len(matches) == 0 {
		return
	}

	for sub, effQoS := range matches {
		// Clone publication data with the subscriber's effective QoS and original MsgID
		dCopy := d
		dCopy.QoS = effQoS

		// Non-blocking enqueue: a slow or frozen subscriber must not stall the
		// central UDP read loop
		sub.Enqueue(dCopy)
	}
}

// SubscriberSender runs in a dedicated goroutine per subscriber session and sends
// its queued publications until the session closes.
func (b *Broker) SubscriberSender(sub *SubscriberSession) {
	for {
		d, ok := sub.Dequeue()
		if !ok {
			return
		}

		// The filter may have been cancelled while this publication was queued
		if _, subscribed := b.Trie.Match(d.Topic, d.QoS)[sub]; !subscribed {
			continue
		}

		if err := b.Transport.Send(sub.DataAddr, d); err != nil {
			return // session closed or transport shutdown
		}
	}
}

// EvictionLoop runs periodic checks to evict unresponsive subscribers.
func (b *Broker) EvictionLoop() {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-b.Done:
			return
		case <-ticker.C:
			b.CheckEvictions()
		}
	}
}

// CheckEvictions inspects all active subscribers. If a subscriber has pending
// unacknowledged datagrams (Unacked > 0) and has not confirmed anything for
// longer than evict_after, its TCP connection is closed to trigger eviction.
func (b *Broker) CheckEvictions() {
	b.Mu.RLock()
	subs := make([]*SubscriberSession, 0, len(b.Subscribers))
	for _, s := range b.Subscribers {
		subs = append(subs, s)
	}
	b.Mu.RUnlock()

	now := time.Now()
	for _, s := range subs {
		n, lastAck := b.Transport.Unacked(s.DataAddr)
		if n > 0 {
			refTime := lastAck
			if refTime.IsZero() {
				refTime = s.CreatedAt
			}
			if now.Sub(refTime) >= b.Cfg.EvictAfter {
				// Closing TCP sends FIN to subscriber and triggers cleanup in handleSubscriber
				_ = s.Close()
			}
		}
	}
}
