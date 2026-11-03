package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

type Role uint8

const (
	RolePublisher  Role = 1
	RoleSubscriber Role = 2
	RoleBroker     Role = 3
)

type Hello struct {
	Role    Role
	UDPPort uint16
	ID      string
}
type HelloOK struct{ DataPort uint16 }
type Subscribe struct {
	Filter string
	QoS    QoS
}
type Unsubscribe struct{ Filter string }
type Bye struct{}

// Control is one of the five SubControl messages above.
type Control interface{ control() }

func (Hello) control()       {}
func (HelloOK) control()     {}
func (Subscribe) control()   {}
func (Unsubscribe) control() {}
func (Bye) control()         {}

const (
	typeHello = iota + 1
	typeHelloOK
	typeSubscribe
	typeUnsubscribe
	typeBye
)

func appendString(b []byte, s string) ([]byte, error) {
	if len(s) > 255 {
		return nil, errors.New("protocol: string over 255 bytes")
	}
	return append(append(b, byte(len(s))), s...), nil
}

func readString(b []byte) (s string, rest []byte, ok bool) {
	if len(b) < 1 || len(b) < 1+int(b[0]) {
		return "", nil, false
	}
	n := 1 + int(b[0])
	return string(b[1:n]), b[n:], true
}

// WriteFrame writes [length(2)][typeByte][body] in one Write call.
func WriteFrame(w io.Writer, m Control) error {
	b := make([]byte, 3, 64) // length placeholder + typeByte
	var err error
	switch m := m.(type) {
	case Hello:
		b[2] = packType(typeHello, 0)
		b = binary.BigEndian.AppendUint16(append(b, byte(m.Role)), m.UDPPort)
		b, err = appendString(b, m.ID)
	case HelloOK:
		b[2] = packType(typeHelloOK, 0)
		b = binary.BigEndian.AppendUint16(b, m.DataPort)
	case Subscribe:
		b[2] = packType(typeSubscribe, m.QoS)
		b, err = appendString(b, m.Filter)
	case Unsubscribe:
		b[2] = packType(typeUnsubscribe, 0)
		b, err = appendString(b, m.Filter)
	case Bye:
		b[2] = packType(typeBye, 0)
	default:
		return fmt.Errorf("protocol: unknown control message %T", m)
	}
	if err != nil {
		return err
	}
	// Bodies hold at most one 255-byte string, so the frame never exceeds 65535.
	binary.BigEndian.PutUint16(b, uint16(len(b)-2))
	_, err = w.Write(b)
	return err
}

// ReadFrame returns io.EOF on a clean close between frames,
// io.ErrUnexpectedEOF inside a frame, and ErrMalformed for length 0, an
// unknown type, a short body, or bytes left after the last field.
func ReadFrame(r io.Reader) (Control, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint16(hdr[:])
	if n == 0 {
		return nil, ErrMalformed
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	t, q := unpackType(b[0])
	body := b[1:]
	var m Control
	ok := true
	switch t {
	case typeHello:
		if len(body) < 3 {
			return nil, ErrMalformed
		}
		h := Hello{Role: Role(body[0]), UDPPort: binary.BigEndian.Uint16(body[1:])}
		h.ID, body, ok = readString(body[3:])
		m = h
	case typeHelloOK:
		if len(body) < 2 {
			return nil, ErrMalformed
		}
		m, body = HelloOK{DataPort: binary.BigEndian.Uint16(body)}, body[2:]
	case typeSubscribe:
		s := Subscribe{QoS: q}
		s.Filter, body, ok = readString(body)
		m = s
	case typeUnsubscribe:
		u := Unsubscribe{}
		u.Filter, body, ok = readString(body)
		m = u
	case typeBye:
		m = Bye{}
	default:
		return nil, ErrMalformed
	}
	if !ok || len(body) != 0 {
		return nil, ErrMalformed
	}
	return m, nil
}
