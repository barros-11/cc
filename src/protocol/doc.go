// Package protocol encodes and decodes SubControl (TCP) and EventCast (UDP)
// messages, and reads/writes SubControl frames on an io.Reader/io.Writer.
// Everything works on bytes and Go values, so tests need only bytes.Buffer and
// byte slices.
//
// # Must not
//
//   - import net, open sockets, start goroutines or read the clock
//   - assign seq numbers, ACK or retransmit (package transport), or dedup
//   - match topics against filters (package common)
//   - import any other package of this module
//
// # API (planned)
//
//	// QoS holds the config value: G1 = 1, G2 = 2. Only this package converts
//	// to and from the wire bit, so no other code sees 0/1.
//	type QoS uint8
//	const G1, G2 QoS = 1, 2
//	type Role uint8 // RolePublisher = 1, RoleSubscriber = 2, RoleBroker = 3
//
//	func packTypeByte(messageType uint8, role Role, qos QoS) byte
//	func unpackTypeByte(typeByte byte) (messageType uint8, role Role, qos QoS)
//
//	// SubControl, one struct per message type.
//	type Hello struct { Role Role; UDPPort uint16; ID string }
//	type HelloOK struct { DataPort uint16 }
//	type Subscribe struct { Filter string; QoS QoS }
//	type Unsubscribe struct { Filter string }
//	type Bye struct{}
//	type Control interface{ /* unexported method */ } // the five structs above
//
//	// WriteFrame encodes m and writes the whole frame in one w.Write call.
//	// net.Conn serialises concurrent Writes, so frames written by two
//	// goroutines to the same connection never interleave.
//	// Errors: a string over 255 bytes, a frame over 65535 bytes, the write error.
//	func WriteFrame(w io.Writer, m Control) error
//
//	// ReadFrame blocks until one whole frame is read and decoded. Returns
//	// io.EOF on a clean close between frames, io.ErrUnexpectedEOF on EOF
//	// inside a frame, ErrMalformed on length 0, unknown type or a body
//	// shorter or longer than its fields. The caller closes the session on any
//	// error.
//	func ReadFrame(r io.Reader) (Control, error)
//
//	// EventCast.
//	type Data struct { QoS QoS; Seq, MsgID uint32; Topic string; Payload []byte }
//	type Ack struct { Seq uint32 }
//	type Event interface{ /* unexported method */ } // Data and Ack
//	// Error for an invalid qos, a topic over 255 bytes, or a datagram over
//	// 65507 bytes (the largest UDP payload over IPv4).
//	func (data Data) Encode() ([]byte, error)
//	func (ack Ack) Encode() []byte
//
//	// DecodeEvent returns Data or Ack, or ErrMalformed (see D3 validation).
//	// Copies Topic and Payload out of datagram: the UDP read loop reuses it
//	// for the next datagram.
//	func DecodeEvent(datagram []byte) (Event, error)
//
//	var ErrMalformed error
//
// # Decisions
//
// Encoding (applies to both protocols):
//
//	All multi-byte integers are big-endian. Strings are prefixed by 1 length byte
//	(max 255).
//	Every message starts with ONE type byte, split 4/4 like the MQTT fixed
//	header, with the same layout in SubControl and EventCast:
//
//	  bits 7..4  type (1..15; 0 is invalid)
//	  bit  3     reserved
//	  bits 2..1  role, HELLO only: 1 publisher, 2 subscriber, 3 broker
//	  bit  0     qos, SUBSCRIBE and DATA only: 0 = G1, 1 = G2
//
//	Flags a message doesn't use are written 0 and ignored on read, so later
//	phases can add flags without breaking older readers. Why: the goal is the
//	shortest packets, so qos costs no byte on any DATA and role costs no byte
//	in HELLO. Cost: 15 types instead of 127, so phase 4 must fit in 6..15.
//
// D1, SubControl framing:
//
//	[length: 2 bytes][typeByte: 1 byte][body]
//	length counts typeByte + body. Max frame 65535. Receiver reads with
//	io.ReadFull (TCP is a stream, Read can return partial data). Close the
//	session on: length 0, unknown type, EOF in the middle of a frame.
//	Justify the 2-byte fixed prefix in the report (alternative considered:
//	MQTT-style variable length, rejected as more code for no gain here).
//
// D2, SubControl messages (handshake rules live in transport and broker):
//
//	1 HELLO        client -> broker: udp_port(2), id(string); role in the
//	               type byte flags
//	2 HELLO_OK     broker -> client: data_port(2)
//	3 SUBSCRIBE    sub -> broker: filter(string); qos in the type byte flags
//	4 UNSUBSCRIBE  sub -> broker: filter(string)
//	5 BYE          either direction, empty body, orderly shutdown
//	6..15 reserved for phase 4 broker<->broker messages
//	Deliberately NOT included: no version byte, no ACK for SUBSCRIBE/
//	UNSUBSCRIBE (TCP order is enough, we accepted losing visibility of when
//	the change took effect), no eviction notice (the broker just closes the
//	TCP connection), no ERROR message.
//
// D3, EventCast (seq rules live in transport, msg_id rules in publisher):
//
//	Logical types: 1 DATA (type byte 0x10 G1, 0x11 G2), 2 ACK (0x20).
//	DATA: typeByte(1) | seq(4) | msg_id(4) | topic_len(1) | topic | payload
//	      (10 fixed bytes + topic + payload). No payload_len: UDP keeps
//	      datagram boundaries, so the payload is the rest of the datagram.
//	      Saves 2 bytes on every DATA.
//	ACK:  typeByte(1, flags written 0) | seq(4)     (5 bytes)
//	Worked example: pub1 sends msg_id=7 to the broker with seq=3 (its 3rd
//	datagram to that broker); the broker sends the same msg_id=7 to sub1 with
//	seq=12 and to sub2 with seq=5 (its own counters per peer).
//	 - Validate before using: datagram shorter than the minimum, unknown type,
//	   ACK not exactly 5 bytes, or 10 + topic_len past the end -> drop. This
//	   is the "truncated header" behaviour for the report.
//	 - Cost of no payload_len: a payload cut short or padded is not detected.
//	   Safe because UDP delivers whole datagrams and transport reads with a
//	   64 KB buffer, so nothing truncates a datagram on the way in.
package protocol

// Work items
//
// TODO(report): SubControl and EventCast field tables (name, bytes, meaning) from D1-D3; justify the 2-byte length prefix
//
// OPEN(protocol): SubControl body with bytes left over after its last field: reject (ErrMalformed) or ignore?
// OPEN(protocol): 16-bit seq instead of 32: saves 2 bytes on every DATA and ACK, and makes wraparound happen in a burst test. Safe only if RTO x MaxRetries is shorter than the time to send 65536 datagrams to one peer. Needs transport's seqBefore to become int16(a-b) < 0; agree with the transport owner first
// OPEN(decision4): phase 4 broker<->broker additions to SubControl (types 6..15) and EventCast
