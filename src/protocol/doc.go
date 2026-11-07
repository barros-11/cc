// Package protocol encodes and decodes SubControl (TCP) and EventCast (UDP)
// messages, and reads/writes SubControl frames on an io.Reader/io.Writer.
// Everything works on bytes and Go values, so tests need only bytes.Buffer and
// byte slices.
//
// # Must not
//
//   - import net, open sockets, start goroutines or read the clock
//   - assign seq numbers, ACK or retransmit (package transport), or dedup
//   - match topics against filters (package broker)
//   - import any other package of this module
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
//	session on: length 0, unknown type, EOF in the middle of a frame, a body
//	shorter than its fields or with bytes left after its last field.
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
// OPEN(protocol): 16-bit seq instead of 32: saves 2 bytes on every DATA and ACK, and makes wraparound happen in a burst test. Safe only if RTO x MaxRetries is shorter than the time to send 65536 datagrams to one peer. Needs transport's seqBefore to become int16(a-b) < 0; agree with the transport owner first
// OPEN(decision4): phase 4 broker<->broker additions to SubControl (types 6..15) and EventCast
