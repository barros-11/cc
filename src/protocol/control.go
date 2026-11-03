package protocol

import (
	"encoding/binary"
	"fmt"
)

// SubControl message types, 1..15; they are wire values, so never renumber them.
const (
	typeHello       uint8 = 1
	typeHelloOK     uint8 = 2
	typeSubscribe   uint8 = 3
	typeUnsubscribe uint8 = 4
	typeBye         uint8 = 5
)

// Control is one of Hello, HelloOK, Subscribe, Unsubscribe or Bye; the unexported method seals it.
type Control interface {
	// appendControl appends the type byte and the body to buffer.
	appendControl(buffer []byte) ([]byte, error)
}

// Hello opens a session; Role travels in the type byte and the broker takes the client's IP from the TCP connection.
type Hello struct {
	Role    Role
	UDPPort uint16
	ID      string
}

// HelloOK accepts a session and tells the client the broker's EventCast port.
type HelloOK struct {
	DataPort uint16
}

// Subscribe adds a filter; its QoS travels in the type byte.
type Subscribe struct {
	Filter string
	QoS    QoS
}

// Unsubscribe removes a filter.
type Unsubscribe struct {
	Filter string
}

// Bye ends a session in an orderly way; it has no body.
type Bye struct{}

func (hello Hello) appendControl(buffer []byte) ([]byte, error) {
	if !hello.Role.valid() {
		return nil, fmt.Errorf("protocol: HELLO with role %d", hello.Role)
	}
	buffer = append(buffer, packTypeByte(typeHello, hello.Role, noQoS))
	buffer = binary.BigEndian.AppendUint16(buffer, hello.UDPPort)
	return appendString(buffer, hello.ID)
}

func (helloOK HelloOK) appendControl(buffer []byte) ([]byte, error) {
	buffer = append(buffer, packTypeByte(typeHelloOK, noRole, noQoS))
	return binary.BigEndian.AppendUint16(buffer, helloOK.DataPort), nil
}

func (subscribe Subscribe) appendControl(buffer []byte) ([]byte, error) {
	if !subscribe.QoS.valid() {
		return nil, fmt.Errorf("protocol: SUBSCRIBE with qos %d", subscribe.QoS)
	}
	buffer = append(buffer, packTypeByte(typeSubscribe, noRole, subscribe.QoS))
	return appendString(buffer, subscribe.Filter)
}

func (unsubscribe Unsubscribe) appendControl(buffer []byte) ([]byte, error) {
	buffer = append(buffer, packTypeByte(typeUnsubscribe, noRole, noQoS))
	return appendString(buffer, unsubscribe.Filter)
}

func (Bye) appendControl(buffer []byte) ([]byte, error) {
	return append(buffer, packTypeByte(typeBye, noRole, noQoS)), nil
}

// decodeControl parses one frame without its length prefix; bytes after the last field make it malformed.
func decodeControl(frame []byte) (Control, error) {
	if len(frame) == 0 {
		return nil, malformed("empty frame")
	}

	messageType, role, qos := unpackTypeByte(frame[0])
	rest := frame[1:]

	var message Control
	var err error

	switch messageType {
	case typeHello:
		message, rest, err = decodeHello(role, rest)
	case typeHelloOK:
		if len(rest) < 2 {
			return nil, malformed("HELLO_OK body of %d bytes, need 2", len(rest))
		}
		message, rest = HelloOK{DataPort: binary.BigEndian.Uint16(rest)}, rest[2:]
	case typeSubscribe:
		var filter string
		filter, rest, err = readString(rest)
		message = Subscribe{Filter: filter, QoS: qos}
	case typeUnsubscribe:
		var filter string
		filter, rest, err = readString(rest)
		message = Unsubscribe{Filter: filter}
	case typeBye:
		message = Bye{}
	default:
		return nil, malformed("unknown SubControl type %d", messageType)
	}
	if err != nil {
		return nil, err
	}
	if len(rest) != 0 {
		return nil, malformed("%d bytes after the last field", len(rest))
	}
	return message, nil
}

// decodeHello reads udp_port(2) id(string) and returns the bytes after them.
func decodeHello(role Role, body []byte) (Hello, []byte, error) {
	if !role.valid() {
		return Hello{}, nil, malformed("HELLO without a role")
	}
	if len(body) < 2 {
		return Hello{}, nil, malformed("HELLO body of %d bytes, need at least 2", len(body))
	}
	hello := Hello{Role: role, UDPPort: binary.BigEndian.Uint16(body)}
	id, rest, err := readString(body[2:])
	if err != nil {
		return Hello{}, nil, err
	}
	hello.ID = id
	return hello, rest, nil
}

// appendString appends text with its 1-byte length prefix; the limit is 255 bytes, not characters.
func appendString(buffer []byte, text string) ([]byte, error) {
	if len(text) > 255 {
		return nil, fmt.Errorf("protocol: string of %d bytes, max 255", len(text))
	}
	buffer = append(buffer, byte(len(text)))
	return append(buffer, text...), nil
}

// readString reads a string with a 1-byte length prefix and returns the bytes after it.
func readString(buffer []byte) (text string, rest []byte, err error) {
	if len(buffer) == 0 {
		return "", nil, malformed("missing string length")
	}
	length := int(buffer[0])
	if len(buffer)-1 < length {
		return "", nil, malformed("string of %d bytes, only %d left", length, len(buffer)-1)
	}
	return string(buffer[1 : 1+length]), buffer[1+length:], nil
}
