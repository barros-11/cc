package protocol

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

// EventCast message types, 1..15; they are wire values, so never renumber them.
const (
	typeData uint8 = 1
	typeAck  uint8 = 2
)

const (
	dataHeaderLength = 10
	ackLength        = 5
	// maxDatagramLength is the largest UDP payload over IPv4 (65535 - 20 IP - 8 UDP).
	maxDatagramLength = 65507
)

// Event is Data or Ack; the unexported method seals it.
type Event interface {
	isEvent()
}

// Data carries one publication; Seq is per hop, MsgID is end to end.
type Data struct {
	QoS     QoS
	Seq     uint32
	MsgID   uint32
	Topic   string
	Payload []byte
}

// Ack confirms the Data with the same Seq.
type Ack struct {
	Seq uint32
}

func (Data) isEvent() {}
func (Ack) isEvent()  {}

// Encode builds the DATA datagram; it fails for an invalid QoS, a topic over 255 bytes or a datagram too big for UDP.
func (data Data) Encode() ([]byte, error) {
	if !data.QoS.valid() {
		return nil, fmt.Errorf("protocol: DATA with qos %d", data.QoS)
	}

	if len(data.Topic) > 255 {
		return nil, fmt.Errorf("protocol: topic of %d bytes, max 255", len(data.Topic))
	}

	datagramLength := dataHeaderLength + len(data.Topic) + len(data.Payload)
	if datagramLength > maxDatagramLength {
		return nil, fmt.Errorf("protocol: DATA of %d bytes, max %d", datagramLength, maxDatagramLength)
	}

	datagram := make([]byte, 0, datagramLength)
	datagram = append(datagram, packTypeByte(typeData, noRole, data.QoS))
	datagram = binary.BigEndian.AppendUint32(datagram, data.Seq)
	datagram = binary.BigEndian.AppendUint32(datagram, data.MsgID)
	datagram = append(datagram, byte(len(data.Topic)))
	datagram = append(datagram, data.Topic...)

	return append(datagram, data.Payload...), nil
}

// Encode builds the 5-byte ACK datagram.
func (ack Ack) Encode() []byte {
	datagram := make([]byte, 0, ackLength)
	datagram = append(datagram, packTypeByte(typeAck, noRole, noQoS))

	return binary.BigEndian.AppendUint32(datagram, ack.Seq)
}

// DecodeEvent parses one datagram into Data or Ack, copying out of datagram so the caller can reuse it.
func DecodeEvent(datagram []byte) (Event, error) {
	if len(datagram) == 0 {
		return nil, malformed("empty datagram")
	}

	messageType, _, qos := unpackTypeByte(datagram[0])
	switch messageType {
	case typeData:
		return decodeData(qos, datagram)
	case typeAck:
		if len(datagram) != ackLength {
			return nil, malformed("ACK of %d bytes, want %d", len(datagram), ackLength)
		}

		return Ack{Seq: binary.BigEndian.Uint32(datagram[1:5])}, nil
	default:
		return nil, malformed("unknown EventCast type %d", messageType)
	}
}

// decodeData reads the header and topic; the payload is the rest of the datagram, since UDP keeps datagram boundaries.
func decodeData(qos QoS, datagram []byte) (Event, error) {
	if len(datagram) < dataHeaderLength {
		return nil, malformed("DATA of %d bytes, need at least %d", len(datagram), dataHeaderLength)
	}

	topicEnd := dataHeaderLength + int(datagram[9])
	if len(datagram) < topicEnd {
		return nil, malformed("DATA topic ends at byte %d of %d", topicEnd, len(datagram))
	}

	return Data{
		QoS:     qos,
		Seq:     binary.BigEndian.Uint32(datagram[1:5]),
		MsgID:   binary.BigEndian.Uint32(datagram[5:9]),
		Topic:   string(datagram[dataHeaderLength:topicEnd]),
		Payload: bytes.Clone(datagram[topicEnd:]),
	}, nil
}
