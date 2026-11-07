package transport

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"time"

	"cc/protocol"
)

// Config sets the reliability of a Conn.
type Config struct {
	Window     int           // max unacked datagrams per peer, >= 1
	RTO        time.Duration // retransmission timeout
	MaxRetries int           // retransmissions before giving up on a datagram
}

// Conn wraps the one UDP socket of a process.
type Conn struct {
	pc  net.PacketConn
	cfg Config

	mu     sync.Mutex
	cond   *sync.Cond // broadcast when a window slot frees, a peer goes away or c closes
	peers  map[netip.AddrPort]*peer
	closed bool
}

type peer struct {
	next    uint32
	pending map[uint32]*pending
	lastAck time.Time
}

type pending struct {
	b        []byte
	timeouts int
	timer    *time.Timer
}

func (p *peer) stop() {
	for _, pd := range p.pending {
		pd.timer.Stop()
	}
	clear(p.pending)
}

// norm unmaps ::ffff:a.b.c.d so a dual-stack socket's source addresses match
// the IPv4 addresses passed to AddPeer.
func norm(p netip.AddrPort) netip.AddrPort {
	return netip.AddrPortFrom(p.Addr().Unmap(), p.Port())
}

// New takes over pc, the process's UDP socket; taking a PacketConn lets tests pass NewLossy.
func New(pc net.PacketConn, cfg Config) *Conn {
	c := &Conn{pc: pc, cfg: cfg, peers: map[netip.AddrPort]*peer{}}
	c.cond = sync.NewCond(&c.mu)
	return c
}

// LocalPort returns the UDP port announced in HELLO.
func (c *Conn) LocalPort() uint16 { return uint16(c.pc.LocalAddr().(*net.UDPAddr).Port) }

// Close stops retransmissions, unblocks Send and makes Serve return.
func (c *Conn) Close() error {
	c.mu.Lock()
	c.closed = true
	for _, p := range c.peers {
		p.stop()
	}
	c.cond.Broadcast()
	c.mu.Unlock()
	return c.pc.Close()
}

// AddPeer accepts DATA/ACK from p. Adding a known peer keeps its state.
// lastAck starts at the time of AddPeer, so a new peer is not instantly stale.
func (c *Conn) AddPeer(p netip.AddrPort) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p = norm(p)
	if c.peers[p] == nil {
		c.peers[p] = &peer{pending: map[uint32]*pending{}, lastAck: time.Now()}
	}
}

// RemovePeer drops p's pending datagrams and seq state; a Send blocked on p
// returns an error.
func (c *Conn) RemovePeer(p netip.AddrPort) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p = norm(p)
	if pr := c.peers[p]; pr != nil {
		pr.stop()
		delete(c.peers, p)
		c.cond.Broadcast()
	}
}

// Send sets d.Seq to the next seq for to, blocks while to already has Window
// unacked datagrams, sends and returns. The datagram is resent with the same
// seq every RTO until its ACK arrives or MaxRetries retransmissions time out;
// then it is dropped from pending (it no longer counts in Unacked).
func (c *Conn) Send(to netip.AddrPort, d protocol.Data) error {
	to = norm(to)
	c.mu.Lock()
	defer c.mu.Unlock()
	var p *peer
	for {
		if c.closed {
			return net.ErrClosed
		}
		if p = c.peers[to]; p == nil {
			return fmt.Errorf("transport: unknown peer %v", to)
		}
		if len(p.pending) < c.cfg.Window {
			break
		}
		c.cond.Wait()
	}
	d.Seq = p.next
	b, err := d.Encode()
	if err != nil {
		return err
	}
	p.next++
	seq := d.Seq
	pd := &pending{b: b}
	pd.timer = time.AfterFunc(c.cfg.RTO, func() { c.timeout(to, p, seq) })
	p.pending[seq] = pd
	// A failed write stays pending: the retransmission timer retries it.
	_, err = c.pc.WriteTo(b, net.UDPAddrFromAddrPort(to))
	return err
}

func (c *Conn) timeout(to netip.AddrPort, p *peer, seq uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	pd := p.pending[seq]
	if pd == nil { // acked, peer removed or conn closed meanwhile
		return
	}
	if pd.timeouts++; pd.timeouts > c.cfg.MaxRetries {
		delete(p.pending, seq)
		c.cond.Broadcast()
		return
	}
	c.pc.WriteTo(pd.b, net.UDPAddrFromAddrPort(to)) // on error the next timeout retries
	pd.timer.Reset(c.cfg.RTO)
}

// Unacked returns how many datagrams to peer wait for an ACK and when the last
// ACK from peer arrived (AddPeer time if none yet). Zero values for unknown peers.
func (c *Conn) Unacked(p netip.AddrPort) (n int, lastAck time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	pr := c.peers[norm(p)]
	if pr == nil {
		return 0, time.Time{}
	}
	return len(pr.pending), pr.lastAck
}

func (c *Conn) ack(from netip.AddrPort, seq uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.peers[from]
	if p == nil {
		return
	}
	p.lastAck = time.Now()
	if pd := p.pending[seq]; pd != nil {
		pd.timer.Stop()
		delete(p.pending, seq)
		c.cond.Broadcast()
	}
}

func (c *Conn) known(p netip.AddrPort) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peers[p] != nil
}

// Serve is the read loop; it returns nil when c is closed. Malformed datagrams
// and datagrams from unknown peers are dropped. Every DATA is ACKed,
// duplicates included, then passed to deliver. deliver runs on the read loop
// and must not block.
func (c *Conn) Serve(deliver func(from netip.AddrPort, d protocol.Data)) error {
	buf := make([]byte, 64*1024) // Go silently truncates datagrams bigger than the buffer
	for {
		n, addr, err := c.pc.ReadFrom(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		ua, ok := addr.(*net.UDPAddr)
		if !ok {
			continue
		}
		from := norm(ua.AddrPort())
		ev, err := protocol.DecodeEvent(buf[:n])
		if err != nil {
			continue
		}
		switch ev := ev.(type) {
		case protocol.Ack:
			c.ack(from, ev.Seq)
		case protocol.Data:
			if !c.known(from) {
				continue
			}
			c.pc.WriteTo(protocol.Ack{Seq: ev.Seq}.Encode(), addr) // a lost ACK is retransmitted by the sender
			deliver(from, ev)
		}
	}
}

// seqBefore reports whether a comes before b, modulo 2^32.
func seqBefore(a, b uint32) bool { return int32(a-b) < 0 }

// run.sh starts all roles at once, so Dial retries a refused connect every dialRetry for up to dialFor.
const (
	dialRetry        = 200 * time.Millisecond
	dialFor          = 10 * time.Second
	handshakeTimeout = 10 * time.Second
)

// Dial connects TCP to brokerControl, sends HELLO with c.LocalPort(), waits
// for HELLO_OK and calls AddPeer(broker IP + HELLO_OK.DataPort). It returns
// only after HELLO_OK, so no datagram leaves before it.
func Dial(brokerControl string, role protocol.Role, id string, c *Conn) (ctrl net.Conn, brokerData netip.AddrPort, err error) {
	deadline := time.Now().Add(dialFor)
	for {
		ctrl, err = net.DialTimeout("tcp", brokerControl, dialFor)
		if err == nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(dialRetry)
	}
	if err != nil {
		return nil, netip.AddrPort{}, err
	}
	brokerData, err = handshake(ctrl, role, id, c.LocalPort())
	if err != nil {
		ctrl.Close()
		return nil, netip.AddrPort{}, err
	}
	c.AddPeer(brokerData)
	return ctrl, brokerData, nil
}

func handshake(ctrl net.Conn, role protocol.Role, id string, udpPort uint16) (netip.AddrPort, error) {
	ctrl.SetDeadline(time.Now().Add(handshakeTimeout))
	if err := protocol.WriteFrame(ctrl, protocol.Hello{Role: role, UDPPort: udpPort, ID: id}); err != nil {
		return netip.AddrPort{}, err
	}
	m, err := protocol.ReadFrame(ctrl)
	if err != nil {
		return netip.AddrPort{}, err
	}
	ok, isOK := m.(protocol.HelloOK)
	if !isOK {
		return netip.AddrPort{}, fmt.Errorf("transport: expected HELLO_OK, got %T", m)
	}
	ctrl.SetDeadline(time.Time{})
	ip := ctrl.RemoteAddr().(*net.TCPAddr).AddrPort().Addr().Unmap()
	return netip.AddrPortFrom(ip, ok.DataPort), nil
}
