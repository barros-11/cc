package broker

import (
	"net"
	"net/netip"

	"cc/protocol"
)

// AcceptTCP runs HandleClient on its own goroutine for each SubControl connection until the listener closes.
func (b *Broker) AcceptTCP() {
	for {
		conn, err := b.TCPListener.Accept()
		if err != nil {
			return
		}
		go b.HandleClient(conn)
	}
}

// HandleClient expects HELLO as the first frame, accepts the client's UDP address, answers HELLO_OK and runs the session of its role.
func (b *Broker) HandleClient(conn net.Conn) {
	defer conn.Close()

	tcpAddr, ok := conn.RemoteAddr().(*net.TCPAddr)
	if !ok {
		return
	}

	frame, err := protocol.ReadFrame(conn)
	if err != nil {
		return
	}

	hello, ok := frame.(protocol.Hello)
	if !ok {
		return
	}

	clientUDPAddr := netip.AddrPortFrom(tcpAddr.AddrPort().Addr(), hello.UDPPort)

	b.Transport.AddPeer(clientUDPAddr)
	defer b.Transport.RemovePeer(clientUDPAddr)

	if err := protocol.WriteFrame(conn, protocol.HelloOK{DataPort: uint16(b.Cfg.DataPort)}); err != nil {
		return
	}

	switch hello.Role {
	case protocol.RolePublisher:
		b.HandlePublisher(conn, hello.ID, clientUDPAddr)
	case protocol.RoleSubscriber:
		b.HandleSubscriber(conn, hello.ID, clientUDPAddr)
	case protocol.RoleBroker:
		// TODO(broker): phase 4 peer session
	}
}

// HandlePublisher keeps a publisher registered until BYE or the connection closes.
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

	for {
		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			return
		}
		if _, ok := frame.(protocol.Bye); ok {
			return
		}
	}
}

// HandleSubscriber starts the subscriber's sender and applies SUBSCRIBE and UNSUBSCRIBE in arrival order until BYE, close or eviction.
func (b *Broker) HandleSubscriber(conn net.Conn, id string, addr netip.AddrPort) {
	sub := NewSubscriberSession(id, conn, addr)

	b.Mu.Lock()
	b.Subscribers[id] = sub
	b.Mu.Unlock()

	defer func() {
		b.Mu.Lock()
		delete(b.Subscribers, id)
		b.Mu.Unlock()

		b.Trie.RemoveSubscriber(sub)
		sub.Close()
	}()

	go b.SubscriberSender(sub)

	for {
		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			return
		}

		switch m := frame.(type) {
		case protocol.Subscribe:
			b.Trie.AddSubscription(sub, m.Filter, m.QoS)
		case protocol.Unsubscribe:
			b.Trie.RemoveSubscription(sub, m.Filter)
		case protocol.Bye:
			return
		}
	}
}
