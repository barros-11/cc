package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// maxFrameLength is the largest value the 2-byte length prefix can hold.
const maxFrameLength = 0xFFFF

// WriteFrame encodes message and writes it with its length prefix in a single Write, so concurrent frames never interleave.
func WriteFrame(writer io.Writer, message Control) error {
	frame, err := message.appendControl(make([]byte, 2, 64))

	if err != nil {
		return err
	}

	length := len(frame) - 2
	if length > maxFrameLength {
		return fmt.Errorf("protocol: frame of %d bytes, max %d", length, maxFrameLength)
	}

	binary.BigEndian.PutUint16(frame, uint16(length))
	_, err = writer.Write(frame)

	return err
}

// ReadFrame blocks until one whole frame arrives and decodes it; io.EOF means the peer closed cleanly between frames.
func ReadFrame(reader io.Reader) (Control, error) {
	var lengthPrefix [2]byte

	if _, err := io.ReadFull(reader, lengthPrefix[:]); err != nil {
		return nil, err
	}

	frame := make([]byte, binary.BigEndian.Uint16(lengthPrefix[:]))

	if _, err := io.ReadFull(reader, frame); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, io.ErrUnexpectedEOF
		}

		return nil, err
	}

	return decodeControl(frame)
}
