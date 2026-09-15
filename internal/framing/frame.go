// Package framing implements length-prefixed message frames:
// uint32 big-endian length + payload.
package framing

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
)

// MaxMessageSize caps a single frame payload and protects against abuse.
const MaxMessageSize = 16 << 20 // 16 MiB

// ErrFrameTooLarge is returned when a frame exceeds MaxMessageSize.
var ErrFrameTooLarge = errors.New("frame too large")

func WriteFrame(w io.Writer, payload []byte) error {
	if len(payload) > MaxMessageSize {
		return fmt.Errorf("write frame: %w: %d > %d", ErrFrameTooLarge, len(payload), MaxMessageSize)
	}

	var hdr [4]byte

	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload))) //nolint:gosec // bounded by the MaxMessageSize check above

	buf := net.Buffers{hdr[:], payload}

	_, err := buf.WriteTo(w)
	if err != nil {
		return fmt.Errorf("write frame: %w", err)
	}

	return nil
}

func ReadFrame(r io.Reader) ([]byte, error) {
	var hdr [4]byte

	_, err := io.ReadFull(r, hdr[:])
	if err != nil {
		return nil, fmt.Errorf("read frame header: %w", err)
	}

	frameLen := binary.BigEndian.Uint32(hdr[:])
	if frameLen > MaxMessageSize {
		return nil, fmt.Errorf("read frame: %w: %d > %d", ErrFrameTooLarge, frameLen, MaxMessageSize)
	}

	if frameLen == 0 {
		return []byte{}, nil
	}

	buf := make([]byte, frameLen)

	_, err = io.ReadFull(r, buf)
	if err != nil {
		return nil, fmt.Errorf("read frame body: %w", err)
	}

	return buf, nil
}
