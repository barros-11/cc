package protocol

// QoS is the delivery guarantee as written in the config; on the wire it is a single bit.
type QoS uint8

const (
	G1 QoS = 1 // at-least-once
	G2 QoS = 2 // exactly-once
)

// valid reports whether qos is G1 or G2, so a zero-value QoS is caught.
func (qos QoS) valid() bool {
	return qos == G1 || qos == G2
}

// Role is who opened a SubControl session, announced in the HELLO flags.
type Role uint8

const (
	RolePublisher  Role = 1
	RoleSubscriber Role = 2
	RoleBroker     Role = 3
)

// valid reports whether role is one of the three roles, so it fits the 2 role bits.
func (role Role) valid() bool {
	return role >= RolePublisher && role <= RoleBroker
}

// noRole and noQoS fill the flags of messages that carry no role or qos; both encode as 0 bits.
const (
	noRole Role = 0
	noQoS  QoS  = 0
)

// packTypeByte builds the first byte of every message: messageType (0..15) in bits 7..4, a reserved bit, role in bits 2..1 and qos in bit 0.
func packTypeByte(messageType uint8, role Role, qos QoS) byte {
	typeByte := messageType<<4 | uint8(role)<<1
	if qos == G2 {
		typeByte |= 1
	}
	return typeByte
}

// unpackTypeByte splits a byte built by packTypeByte, ignoring the reserved bit.
func unpackTypeByte(typeByte byte) (messageType uint8, role Role, qos QoS) {
	qos = G1
	if typeByte&1 == 1 {
		qos = G2
	}
	return typeByte >> 4, Role((typeByte >> 1) & 0b11), qos
}
