package broker

import (
	"net"
	"net/netip"

	"cc/protocol"
)

// AcceptTCP is the loop that accepts incoming client connections (Publishers, Subscribers, Peers).
// Each connection is dispatched to its own goroutine running HandleClient.
func (b *Broker) AcceptTCP() {
	for {
		conn, err := b.TCPListener.Accept()
		if err != nil {
			// Listener was closed (duration reached or shutdown)
			return
		}
		go b.HandleClient(conn)
	}
}

// HandleClient executes the mandatory SubControl handshake:
// 1. Reads the HELLO frame from the client.
// 2. Extracts client role, ID, and announced UDP port.
// 3. Registers the client's UDP address with Transport.AddPeer.
// 4. Replies with HELLO_OK containing the broker's UDP data port.
// 5. Delegates to HandlePublisher or HandleSubscriber.
func (b *Broker) HandleClient(conn net.Conn) {
	defer conn.Close()

	// 1. First frame MUST be HELLO
	frame, err := protocol.ReadFrame(conn)
	if err != nil {
		return
	}

	hello, ok := frame.(protocol.Hello)
	if !ok {
		// Non-HELLO first frame is invalid protocol behavior
		return
	}

	// 2. Build full UDP address: TCP remote IP + announced UDP port
	var clientIP netip.Addr
	if tcpAddr, ok := conn.RemoteAddr().(*net.TCPAddr); ok {
		clientIP = tcpAddr.AddrPort().Addr()
	} else {
		// Fallback for custom or in-memory pipe conns (e.g. testing)
		host, _, err := net.SplitHostPort(conn.RemoteAddr().String())
		if err == nil {
			clientIP, _ = netip.ParseAddr(host)
		}
		if !clientIP.IsValid() {
			clientIP = netip.MustParseAddr("127.0.0.1")
		}
	}
	clientUDPAddr := netip.AddrPortFrom(clientIP, hello.UDPPort)

	// 3. Authorize this client in the UDP transport layer
	b.Transport.AddPeer(clientUDPAddr)
	defer b.Transport.RemovePeer(clientUDPAddr)

	// 4. Respond with HELLO_OK carrying the broker's UDP data port
	helloOK := protocol.HelloOK{
		DataPort: uint16(b.Cfg.DataPort),
	}
	if err := protocol.WriteFrame(conn, helloOK); err != nil {
		return
	}

	// 5. Dispatch based on client role
	switch hello.Role {
	case protocol.RolePublisher:
		b.HandlePublisher(conn, hello.ID, clientUDPAddr)
	case protocol.RoleSubscriber:
		b.HandleSubscriber(conn, hello.ID, clientUDPAddr)
	case protocol.RoleBroker:
		// Phase 4: Peer broker session
	}
}

// HandlePublisher manages an active publisher TCP session.
// Publishers do not subscribe to topics; they maintain their session
// until all publications are drained, then send BYE or close TCP.
func (b *Broker) HandlePublisher(conn net.Conn, id string, addr netip.AddrPort) {
	pub := NewPublisherSession(id, conn, addr)

	b.Mu.Lock()
	b.PubSessions[id] = pub
	b.Mu.Unlock()

	defer func() {
		b.Mu.Lock()
		delete(b.PubSessions, id)
		b.Mu.Unlock()
	}()

	// Read loop: wait for BYE or connection close
	for {
		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			return // Connection closed (drain completed or killed)
		}
		if _, ok := frame.(protocol.Bye); ok {
			return // Orderly shutdown
		}
	}
}

// HandleSubscriber manages an active subscriber TCP session.
// It launches the per-subscriber UDP sender worker, processes SUBSCRIBE and UNSUBSCRIBE
// frames, and guarantees complete cleanup upon disconnection or eviction.
func (b *Broker) HandleSubscriber(conn net.Conn, id string, addr netip.AddrPort) {
	sub := NewSubscriberSession(id, conn, addr)

	b.Mu.Lock()
	b.Subscribers[id] = sub
	b.Mu.Unlock()

	defer func() {
		b.Mu.Lock()
		delete(b.Subscribers, id)
		b.Mu.Unlock()

		// Remove from all Trie nodes in O(1) and discard the outgoing queue
		b.Trie.RemoveSubscriber(sub)
		sub.Close()
	}()

	// Launch dedicated worker goroutine to drain the queue and send via UDP
	go b.SubscriberSender(sub)

	// Control loop: process SUBSCRIBE / UNSUBSCRIBE frames in arrival order
	for {
		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			return // TCP connection dropped or closed by eviction
		}

		switch m := frame.(type) {
		case protocol.Subscribe:
			b.Trie.AddSubscription(sub, m.Filter, m.QoS)
		case protocol.Unsubscribe:
			b.Trie.RemoveSubscription(sub, m.Filter)
		case protocol.Bye:
			return // Orderly subscriber shutdown
		}
	}
}
