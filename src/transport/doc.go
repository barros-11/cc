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
//
// Dial (run.sh starts all roles at once, so the broker may not listen yet):
//
//	A refused connect is retried every 200 ms for up to 10 s; the HELLO_OK
//	wait has its own 10 s timeout.
//	ACKs are hop by hop: the broker ACKing the publisher means "the broker got
//	it", not "the subscriber got it".
package transport

// Work items
//
// TODO(report): timers table: RTO, max retries, window, with values and what happens on expiry
//
// OPEN(decision4): window: stop-and-wait vs sliding window (go-back-N / selective repeat); every role uses Window 1 for now
// OPEN(decision4): RTO and max retries per role; a given-up datagram leaves Unacked, which eviction and drain read
