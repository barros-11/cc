// Package transport runs EventCast over UDP with ACKs, retransmission and a
// per-peer seq counter, and opens the client side of a SubControl session.
// A Conn wraps the one UDP socket of a process. All three roles use it.
//
// # Must not
//
//   - build or parse bytes itself (calls package protocol)
//   - know about topics, filters, subscribers or logs
//   - decide eviction or drain: Unacked reports state, the role decides
//
// # API (planned)
//
//	type Config struct {
//	    Window     int           // max unacked datagrams per peer; start with 1
//	    RTO        time.Duration // values: OPEN(decision4)
//	    MaxRetries int
//	}
//
//	// New takes over pc (the process's UDP socket). Taking a PacketConn
//	// instead of an address lets tests pass NewLossy(...).
//	func New(pc net.PacketConn, cfg Config) *Conn
//	func (c *Conn) LocalPort() uint16
//	func (c *Conn) Close() error
//
//	// AddPeer accepts DATA/ACK from p; datagrams from other addresses are
//	// dropped. RemovePeer drops p's pending datagrams and seq state.
//	func (c *Conn) AddPeer(p netip.AddrPort)
//	func (c *Conn) RemovePeer(p netip.AddrPort)
//
//	// Send sets d.Seq to the next seq for peer, blocks while peer already has
//	// Window unacked datagrams, sends, and returns. The datagram is resent
//	// with the same seq every RTO until its ACK arrives or MaxRetries
//	// timeouts pass.
//	func (c *Conn) Send(peer netip.AddrPort, d protocol.Data) error
//
//	// Unacked returns how many datagrams to peer wait for an ACK and when the
//	// last ACK from peer arrived. Broker eviction and publisher drain use it.
//	func (c *Conn) Unacked(peer netip.AddrPort) (n int, lastAck time.Time)
//
//	// Serve is the read loop; it returns when c is closed. Per datagram:
//	// DecodeEvent, drop malformed or unknown peer, ACK every DATA, then
//	// deliver(from, d). deliver runs on the read loop: it must not block, so
//	// hand slow work to a channel.
//	func (c *Conn) Serve(deliver func(from netip.AddrPort, d protocol.Data)) error
//
//	// Dial connects TCP to brokerControl, sends HELLO with c.LocalPort(),
//	// waits for HELLO_OK and calls AddPeer(broker data address = brokerControl
//	// IP + HELLO_OK.DataPort). It returns only after HELLO_OK, so no datagram
//	// leaves before it. Callers: publisher, subscriber, broker dialing a peer
//	// in phase 4.
//	func Dial(brokerControl string, role protocol.Role, id string, c *Conn) (ctrl net.Conn, brokerData netip.AddrPort, err error)
//
//	func seqBefore(a, b uint32) bool // int32(a-b) < 0
//
//	// NewLossy wraps pc for tests: drops, duplicates or reorders outgoing
//	// datagrams with the given probabilities.
//	func NewLossy(pc net.PacketConn, drop, dup, reorder float64, rng *rand.Rand) net.PacketConn
//
// # Decisions
//
// From D2 (client side of the handshake):
//
//	Publisher registration = HELLO with role publisher (broker doesn't need
//	its topics). The client opens its UDP socket first and announces its port
//	in HELLO; the broker takes the IP from the TCP connection. The client must
//	send and receive EventCast on that same UDP socket so the broker can match
//	datagrams to sessions by source ip:port.
//
// From D3:
//
//	seq    : hop-by-hop. Each sender keeps a counter PER PEER. A retransmission
//	         reuses the same seq; a new datagram gets a new one. Compare with
//	         modular arithmetic: int32(a-b) < 0 means a is before b (needed
//	         for wraparound).
//	 - ACK every DATA received, duplicates included (in G2 drop the duplicate
//	   but still ACK, or the sender retransmits forever).
//	 - Broker only accepts DATA/ACK from ip:port pairs announced in a HELLO.
//	   Others are ignored.
//	 - Read UDP with a 64 KB buffer: Go silently truncates datagrams bigger
//	   than the buffer.
//	ACKs are hop by hop: the broker ACKing the publisher means "the broker got
//	it", not "the subscriber got it".
package transport

// Work items
//
// TODO(transport): write seqBefore; test around wraparound (0xFFFFFFFF is before 0, 0 is not before 0xFFFFFFFF)
// TODO(transport): write New, LocalPort, AddPeer, RemovePeer, Close
// TODO(transport): write Serve: 64 KB buffer, protocol.DecodeEvent, drop malformed and unknown peers, ACK every DATA, then deliver
// TODO(transport): write Send: per-peer seq counter, pending map keyed by seq, block while pending >= Window; ACK in Serve removes from pending
// TODO(transport): retransmission: resend a pending datagram with the same seq every RTO, stop on ACK or after MaxRetries timeouts
// TODO(transport): write Unacked
// TODO(transport): write Dial
// TODO(transport): write NewLossy
// TODO(transport): test Send/Serve between two local sockets through NewLossy at 20% drop: every Data reaches deliver at least once, retransmissions reuse seq, Unacked ends at 0
// TODO(report): timers table: RTO, max retries, window, with values and what happens on expiry
//
// OPEN(decision4): window: stop-and-wait vs sliding window (go-back-N / selective repeat); Config.Window starts at 1
// OPEN(decision4): RTO value, max retries, drain interplay; what a given-up datagram does to Unacked (eviction and drain read it)
// OPEN(transport): Dial when the broker is not listening yet (run.sh starts all roles at once): retry how often, for how long?
