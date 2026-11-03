package protocol

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// eventCases holds valid datagrams worked out by hand; the first is pub1 sending msg_id 7 with seq 3.
var eventCases = []struct {
	name    string
	event   Event
	encoded []byte
}{
	{"DATA G2", Data{QoS: G2, Seq: 3, MsgID: 7, Topic: "north/station7/humidity", Payload: []byte("42.5")},
		append(append([]byte{0x11, 0, 0, 0, 3, 0, 0, 0, 7, 23}, "north/station7/humidity"...), "42.5"...)},
	{"DATA G1 empty payload highest seq", Data{QoS: G1, Seq: 0xFFFFFFFF, MsgID: 1, Topic: "a/b/c", Payload: []byte{}},
		append([]byte{0x10, 0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 1, 5}, "a/b/c"...)},
	{"ACK", Ack{Seq: 3}, []byte{0x20, 0, 0, 0, 3}},
	{"ACK highest seq", Ack{Seq: 0xFFFFFFFF}, []byte{0x20, 0xFF, 0xFF, 0xFF, 0xFF}},
}

// encodeEvent calls the Encode of whichever event it gets.
func encodeEvent(event Event) ([]byte, error) {
	switch event := event.(type) {
	case Data:
		return event.Encode()
	case Ack:
		return event.Encode(), nil
	}
	return nil, fmt.Errorf("unknown event %T", event)
}

func TestEventEncode(t *testing.T) {
	for _, testCase := range eventCases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := encodeEvent(testCase.event)
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			if !bytes.Equal(got, testCase.encoded) {
				t.Errorf("got % x, want % x", got, testCase.encoded)
			}
		})
	}
}

func TestEventDecode(t *testing.T) {
	for _, testCase := range eventCases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := DecodeEvent(testCase.encoded)
			if err != nil {
				t.Fatalf("DecodeEvent: %v", err)
			}
			if !reflect.DeepEqual(got, testCase.event) {
				t.Errorf("got %#v, want %#v", got, testCase.event)
			}
		})
	}
}

// TestEventDecodeIgnoresUnusedFlags checks that flag bits a message does not use are ignored on read.
func TestEventDecodeIgnoresUnusedFlags(t *testing.T) {
	for _, testCase := range eventCases {
		unusedFlags := byte(0b1111)
		if _, isData := testCase.event.(Data); isData {
			unusedFlags = 0b1110
		}
		t.Run(testCase.name, func(t *testing.T) {
			encoded := bytes.Clone(testCase.encoded)
			encoded[0] |= unusedFlags
			got, err := DecodeEvent(encoded)
			if err != nil || !reflect.DeepEqual(got, testCase.event) {
				t.Errorf("got (%#v, %v), want (%#v, nil)", got, err, testCase.event)
			}
		})
	}
}

// TestDecodeEventCopiesOutOfDatagram checks that reusing the read buffer does not change a decoded Data.
func TestDecodeEventCopiesOutOfDatagram(t *testing.T) {
	want := eventCases[0].event
	readBuffer := bytes.Clone(eventCases[0].encoded)
	got, err := DecodeEvent(readBuffer)
	if err != nil {
		t.Fatalf("DecodeEvent: %v", err)
	}
	for index := range readBuffer {
		readBuffer[index] = 0xFF
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("after reusing the buffer got %#v, want %#v", got, want)
	}
}

func TestEventDecodeMalformed(t *testing.T) {
	workedExample := eventCases[0].encoded
	withByte := func(index int, value byte) []byte {
		changed := bytes.Clone(workedExample)
		changed[index] = value
		return changed
	}
	malformedDatagrams := map[string][]byte{
		"unknown type 0":            {0x00},
		"unknown type 3, ACK-sized": {0x30, 0, 0, 0, 3},
		"highest type 15":           {0xF0, 0, 0, 0, 3},
		"topic_len past the end":    withByte(9, 28),
		"topic_len claims 255":      {0x10, 0, 0, 0, 1, 0, 0, 0, 1, 0xFF},
	}
	for _, testCase := range eventCases {
		shortestValid := len(testCase.encoded)
		if data, isData := testCase.event.(Data); isData {
			shortestValid = 10 + len(data.Topic)
		} else {
			malformedDatagrams[testCase.name+" plus one byte"] = append(bytes.Clone(testCase.encoded), 0x00)
		}
		for length := 0; length < shortestValid; length++ {
			malformedDatagrams[fmt.Sprintf("%s cut to %d bytes", testCase.name, length)] = testCase.encoded[:length]
		}
	}

	for name, datagram := range malformedDatagrams {
		t.Run(name, func(t *testing.T) {
			event, err := DecodeEvent(datagram)
			if !errors.Is(err, ErrMalformed) {
				t.Errorf("DecodeEvent(% x) = (%#v, %v), want ErrMalformed", datagram, event, err)
			}
		})
	}
}

// TestDecodeDataPayloadIsRestOfDatagram shows the cost of having no payload_len: a wrong payload size goes undetected.
func TestDecodeDataPayloadIsRestOfDatagram(t *testing.T) {
	workedExample := eventCases[0].encoded
	testCases := map[string]struct {
		datagram    []byte
		wantPayload string
	}{
		"one byte more":          {append(bytes.Clone(workedExample), '!'), "42.5!"},
		"cut inside the payload": {workedExample[:len(workedExample)-2], "42"},
	}
	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			event, err := DecodeEvent(testCase.datagram)
			if err != nil {
				t.Fatalf("DecodeEvent: %v", err)
			}
			if got := string(event.(Data).Payload); got != testCase.wantPayload {
				t.Errorf("payload %q, want %q", got, testCase.wantPayload)
			}
		})
	}
}

func TestDataEncodeLimits(t *testing.T) {
	topic := "a/b/c"
	largestPayload := make([]byte, maxDatagramLength-dataHeaderLength-len(topic))
	if _, err := (Data{QoS: G1, Topic: topic, Payload: largestPayload}).Encode(); err != nil {
		t.Errorf("largest datagram: unexpected error %v", err)
	}

	invalidData := map[string]Data{
		"qos left at zero":      {Topic: topic},
		"256-byte topic":        {QoS: G1, Topic: strings.Repeat("a", 256)},
		"one byte over UDP max": {QoS: G1, Topic: topic, Payload: append(largestPayload, 0)},
	}
	for name, data := range invalidData {
		t.Run(name, func(t *testing.T) {
			if encoded, err := data.Encode(); err == nil {
				t.Errorf("Encode = %d bytes, want an error", len(encoded))
			}
		})
	}
}
