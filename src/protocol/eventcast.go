package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
)

var ErrMalformed = errors.New("protocol: malformed message")

// Event is Data or Ack.
type Event interface{ event() }

type Data struct {
	QoS        QoS
	Seq, MsgID uint32
	Topic      string
	Payload    []byte
}

type Ack struct{ Seq uint32 }

func (Data) event() {}
func (Ack) event()  {}

const (
	typeData   = 1
	typeAck    = 2
	dataHeader = 12
	ackSize    = 5
)

func (d Data) Encode() ([]byte, error) {
	if len(d.Topic) > 255 {
		return nil, errors.New("protocol: topic over 255 bytes")
	}
	if len(d.Payload) > 65535 {
		return nil, errors.New("protocol: payload over 65535 bytes")
	}
	b := make([]byte, dataHeader, dataHeader+len(d.Topic)+len(d.Payload))
	b[0] = packType(typeData, d.QoS)
	binary.BigEndian.PutUint32(b[1:], d.Seq)
	binary.BigEndian.PutUint32(b[5:], d.MsgID)
	b[9] = byte(len(d.Topic))
	binary.BigEndian.PutUint16(b[10:], uint16(len(d.Payload)))
	b = append(b, d.Topic...)
	return append(b, d.Payload...), nil
}

func (a Ack) Encode() []byte {
	b := make([]byte, ackSize)
	b[0] = packType(typeAck, 0)
	binary.BigEndian.PutUint32(b[1:], a.Seq)
	return b
}

// DecodeEvent copies Topic and Payload out of b, so b can be reused.
func DecodeEvent(b []byte) (Event, error) {
	if len(b) < ackSize {
		return nil, ErrMalformed
	}
	t, q := unpackType(b[0])
	switch t {
	case typeAck:
		if len(b) != ackSize {
			return nil, ErrMalformed
		}
		return Ack{Seq: binary.BigEndian.Uint32(b[1:])}, nil
	case typeData:
		if len(b) < dataHeader {
			return nil, ErrMalformed
		}
		tl, pl := int(b[9]), int(binary.BigEndian.Uint16(b[10:]))
		if dataHeader+tl+pl != len(b) {
			return nil, ErrMalformed
		}
		return Data{
			QoS:     q,
			Seq:     binary.BigEndian.Uint32(b[1:]),
			MsgID:   binary.BigEndian.Uint32(b[5:]),
			Topic:   string(b[dataHeader : dataHeader+tl]),
			Payload: bytes.Clone(b[dataHeader+tl:]),
		}, nil
	}
	return nil, ErrMalformed
}
