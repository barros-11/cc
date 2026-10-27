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
//	// to and from the wire bit (bit = qos - 1), so no other code sees 0/1.
//	type QoS uint8
//	const G1, G2 QoS = 1, 2
//
//	func packType(t uint8, q QoS) byte       // t<<1 | bit
//	func unpackType(b byte) (t uint8, q QoS) // b>>1, b&1
//
//	// SubControl, one struct per message type.
//	type Role uint8 // RolePublisher = 1, RoleSubscriber = 2, RoleBroker = 3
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
//	// shorter than its fields. The caller closes the session on any error.
//	func ReadFrame(r io.Reader) (Control, error)
//
//	// EventCast.
//	type Data struct { QoS QoS; Seq, MsgID uint32; Topic string; Payload []byte }
//	type Ack struct { Seq uint32 }
//	type Event interface{ /* unexported method */ } // Data and Ack
//	func (d Data) Encode() ([]byte, error) // error if topic > 255 or payload > 65535 bytes
//	func (a Ack) Encode() []byte
//
//	// DecodeEvent returns Data or Ack, or ErrMalformed (see D3 validation).
//	// Copies Topic and Payload out of b: the UDP read loop reuses b for the
//	// next datagram.
//	func DecodeEvent(b []byte) (Event, error)
//
//	var ErrMalformed error
//
// # Decisions
//
// Encoding (applies to both protocols):
//
//	All multi-byte integers are big-endian. Strings are prefixed by 1 length byte
//	(max 255).
//	qos on the wire is ONE BIT: 0 = G1, 1 = G2 (= config value minus 1). No
//	separate flags byte. The qos bit is the lowest bit of the type byte; the type
//	uses bits 7..1: typeByte = type<<1 | qos. Same rule in SubControl and
//	EventCast. Messages that don't use qos write 0 and ignore it on read. Reading:
//	type = b>>1, qos = b&1. Needs a pack/unpack unit test for every combination.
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
//	1 HELLO        client -> broker: role(1) [1 publisher, 2 subscriber,
//	               3 broker], udp_port(2), id(string)
//	2 HELLO_OK     broker -> client: data_port(2)
//	3 SUBSCRIBE    sub -> broker: filter(string); qos in the type bit
//	4 UNSUBSCRIBE  sub -> broker: filter(string)
//	5 BYE          either direction, empty body, orderly shutdown
//	6+ reserved for phase 4 broker<->broker messages
//	Deliberately NOT included: no version byte, no ACK for SUBSCRIBE/
//	UNSUBSCRIBE (TCP order is enough, we accepted losing visibility of when
//	the change took effect), no eviction notice (the broker just closes the
//	TCP connection), no ERROR message.
//
// D3, EventCast (seq rules live in transport, msg_id rules in publisher):
//
//	Logical types: 1 DATA, 2 ACK.
//	DATA: typeByte(1) | seq(4) | msg_id(4) | topic_len(1) | payload_len(2) |
//	      topic | payload      (12 fixed bytes + topic + payload)
//	ACK:  typeByte(1, qos written 0) | seq(4)       (5 bytes)
//	Worked example: pub1 sends msg_id=7 to the broker with seq=3 (its 3rd
//	datagram to that broker); the broker sends the same msg_id=7 to sub1 with
//	seq=12 and to sub2 with seq=5 (its own counters per peer).
//	 - Validate before using: datagram shorter than the minimum, unknown type,
//	   or 12 + topic_len + payload_len != datagram size -> drop. This is the
//	   "truncated header" behaviour for the report.
package protocol

// Work items
//
// TODO(protocol): write QoS, packType, unpackType; test every type 0..127 with both qos values round-trips
// TODO(protocol): write the 1-byte-length string helpers (error over 255 bytes) and the Hello/HelloOK/Subscribe/Unsubscribe/Bye body encode/decode
// TODO(protocol): write WriteFrame and ReadFrame with io.ReadFull; reject length 0, unknown type, short body; test with bytes.Buffer and testing/iotest.OneByteReader (partial reads)
// TODO(protocol): write Data/Ack Encode and DecodeEvent with the D3 size checks; ACK must be exactly 5 bytes
// TODO(protocol): table tests for malformed input: every truncation of a valid frame and DATA, topic_len/payload_len off by one, unknown types; nothing may panic
// TODO(report): SubControl and EventCast field tables (name, bytes, meaning) from D1-D3; justify the 2-byte length prefix
//
// OPEN(protocol): SubControl body with bytes left over after its last field: reject (ErrMalformed) or ignore?
// OPEN(decision4): phase 4 broker<->broker additions to SubControl (types 6+) and EventCast
