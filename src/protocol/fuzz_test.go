package protocol

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"testing"
)

// FuzzDecodeEvent checks that any datagram fails with ErrMalformed or decodes to an event that encodes and decodes back to itself.
func FuzzDecodeEvent(f *testing.F) {
	for _, testCase := range eventCases {
		f.Add(testCase.encoded)
	}
	f.Fuzz(func(t *testing.T, datagram []byte) {
		event, err := DecodeEvent(datagram)
		if err != nil {
			if !errors.Is(err, ErrMalformed) {
				t.Fatalf("DecodeEvent(% x) returned %v, want nil or ErrMalformed", datagram, err)
			}
			return
		}
		if len(datagram) > maxDatagramLength {
			return
		}
		encoded, err := encodeEvent(event)
		if err != nil {
			t.Fatalf("decoded %#v from % x but cannot encode it: %v", event, datagram, err)
		}
		again, err := DecodeEvent(encoded)
		if err != nil || !reflect.DeepEqual(again, event) {
			t.Fatalf("decoded %#v, re-encoded and got (%#v, %v)", event, again, err)
		}
	})
}

// FuzzReadFrame reads frames from any stream until it fails; it must fail with a known error, and every frame read must survive a write and read back.
func FuzzReadFrame(f *testing.F) {
	var stream bytes.Buffer
	for _, testCase := range controlCases {
		var frame bytes.Buffer
		if err := WriteFrame(&frame, testCase.message); err != nil {
			f.Fatalf("WriteFrame(%s): %v", testCase.name, err)
		}
		f.Add(frame.Bytes())
		stream.Write(frame.Bytes())
	}
	f.Add(stream.Bytes())

	f.Fuzz(func(t *testing.T, input []byte) {
		reader := bytes.NewReader(input)
		for {
			message, err := ReadFrame(reader)
			if err != nil {
				if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, ErrMalformed) {
					t.Fatalf("ReadFrame returned %v, want io.EOF, io.ErrUnexpectedEOF or ErrMalformed", err)
				}
				return
			}
			var frame bytes.Buffer
			if err := WriteFrame(&frame, message); err != nil {
				t.Fatalf("read %#v but cannot write it: %v", message, err)
			}
			again, err := ReadFrame(&frame)
			if err != nil || again != message {
				t.Fatalf("read %#v, wrote and read back (%#v, %v)", message, again, err)
			}
		}
	})
}
