package protocol

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// controlCases holds one valid message per type with its bytes worked out by hand (40000 = 0x9C40, 7311 = 0x1C8F).
var controlCases = []struct {
	name    string
	message Control
	encoded []byte
}{
	{"HELLO", Hello{Role: RoleSubscriber, UDPPort: 40000, ID: "sub1"},
		[]byte{0x14, 0x9C, 0x40, 0x04, 's', 'u', 'b', '1'}},
	{"HELLO_OK", HelloOK{DataPort: 7311}, []byte{0x20, 0x1C, 0x8F}},
	{"SUBSCRIBE G1", Subscribe{Filter: "north/*", QoS: G1}, append([]byte{0x30, 7}, "north/*"...)},
	{"SUBSCRIBE G2", Subscribe{Filter: "north/*", QoS: G2}, append([]byte{0x31, 7}, "north/*"...)},
	{"UNSUBSCRIBE", Unsubscribe{Filter: "north/*"}, append([]byte{0x40, 7}, "north/*"...)},
	{"BYE", Bye{}, []byte{0x50}},
}

func TestControlEncode(t *testing.T) {
	for _, testCase := range controlCases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := testCase.message.appendControl(nil)
			if err != nil {
				t.Fatalf("appendControl: %v", err)
			}
			if !bytes.Equal(got, testCase.encoded) {
				t.Errorf("got % x, want % x", got, testCase.encoded)
			}
		})
	}
}

func TestControlDecode(t *testing.T) {
	for _, testCase := range controlCases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := decodeControl(testCase.encoded)
			if err != nil {
				t.Fatalf("decodeControl: %v", err)
			}
			if got != testCase.message {
				t.Errorf("got %#v, want %#v", got, testCase.message)
			}
		})
	}
}

// TestControlDecodeIgnoresUnusedFlags checks that flag bits a message does not use are ignored on read.
func TestControlDecodeIgnoresUnusedFlags(t *testing.T) {
	const reservedBit, roleBits, qosBit = 0b1000, 0b0110, 0b0001
	for _, testCase := range controlCases {
		unusedFlags := byte(reservedBit | roleBits | qosBit)
		switch testCase.message.(type) {
		case Hello:
			unusedFlags &^= roleBits
		case Subscribe:
			unusedFlags &^= qosBit
		}
		t.Run(testCase.name, func(t *testing.T) {
			encoded := bytes.Clone(testCase.encoded)
			encoded[0] |= unusedFlags
			got, err := decodeControl(encoded)
			if err != nil || got != testCase.message {
				t.Errorf("got (%#v, %v), want (%#v, nil)", got, err, testCase.message)
			}
		})
	}
}

func TestControlDecodeMalformed(t *testing.T) {
	malformedFrames := map[string][]byte{
		"unknown type 0":             {0x00},
		"reserved type 6":            {0x60},
		"highest type 15":            {0xF0},
		"HELLO without a role":       {0x10, 0x9C, 0x40, 0x00},
		"string length past the end": append([]byte{0x40, 8}, "north/*"...),
	}
	for _, testCase := range controlCases {
		for length := 0; length < len(testCase.encoded); length++ {
			malformedFrames[fmt.Sprintf("%s cut to %d bytes", testCase.name, length)] = testCase.encoded[:length]
		}
		malformedFrames[testCase.name+" plus one byte"] = append(bytes.Clone(testCase.encoded), 0x00)
	}

	for name, frame := range malformedFrames {
		t.Run(name, func(t *testing.T) {
			message, err := decodeControl(frame)
			if !errors.Is(err, ErrMalformed) {
				t.Errorf("decodeControl(% x) = (%#v, %v), want ErrMalformed", frame, message, err)
			}
		})
	}
}

func TestControlEncodeRejects(t *testing.T) {
	longestString := strings.Repeat("a", 255)
	if _, err := (Subscribe{Filter: longestString, QoS: G1}).appendControl(nil); err != nil {
		t.Errorf("255-byte filter: unexpected error %v", err)
	}

	invalidMessages := map[string]Control{
		"256-byte filter":         Subscribe{Filter: longestString + "a", QoS: G1},
		"256-byte id":             Hello{Role: RolePublisher, ID: longestString + "a"},
		"qos left at zero":        Subscribe{Filter: "north/*"},
		"role left at zero":       Hello{UDPPort: 40000, ID: "pub1"},
		"role too big for 2 bits": Hello{Role: 4, UDPPort: 40000, ID: "pub1"},
	}
	for name, message := range invalidMessages {
		t.Run(name, func(t *testing.T) {
			if encoded, err := message.appendControl(nil); err == nil {
				t.Errorf("appendControl(%#v) = % x, want an error", message, encoded)
			}
		})
	}
}
