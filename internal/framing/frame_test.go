package framing

import (
	"bytes"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWriteFrame(t *testing.T) {
	tests := []struct {
		name    string
		payload []byte
		wantErr error
	}{
		{name: "empty payload", payload: []byte{}},
		{name: "small payload", payload: []byte("hello")},
		{
			name:    "payload over max size",
			payload: make([]byte, MaxMessageSize+1),
			wantErr: ErrFrameTooLarge,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer

			err := WriteFrame(&buf, tt.payload)

			if tt.wantErr != nil {
				require.Error(t, err)
				require.ErrorIs(t, err, tt.wantErr)
				assert.Zero(t, buf.Len(), "nothing must be written on error")

				return
			}

			require.NoError(t, err)

			want := 4 + len(tt.payload)
			assert.Equal(t, want, buf.Len(), "frame = uint32 BE length + payload")
		})
	}
}

func TestReadFrame(t *testing.T) {
	tests := []struct {
		name       string
		input      []byte
		wantBody   []byte
		wantErr    error
		wantEOF    bool
		wantNoRead bool
	}{
		{
			name:     "empty payload frame",
			input:    []byte{0, 0, 0, 0},
			wantBody: []byte{},
		},
		{
			name:     "single byte frame",
			input:    []byte{0, 0, 0, 1, 'x'},
			wantBody: []byte("x"),
		},
		{
			name:    "truncated header",
			input:   []byte{0, 0},
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "header eof",
			input:   nil,
			wantErr: io.EOF,
		},
		{
			name:    "truncated body",
			input:   []byte{0, 0, 0, 5, 'a', 'b'},
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "declared length over max size",
			input:   []byte{0xFF, 0xFF, 0xFF, 0xFF},
			wantErr: ErrFrameTooLarge,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ReadFrame(bytes.NewReader(tt.input))

			if tt.wantErr != nil || tt.wantEOF {
				require.Error(t, err)
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantBody, got)
		})
	}
}

func TestRoundTripSequentialFrames(t *testing.T) {
	var buf bytes.Buffer

	frames := [][]byte{
		[]byte("first"),
		{},
		[]byte("third frame with bytes"),
		bytes.Repeat([]byte{0xAB}, 64*1024),
	}

	for i, f := range frames {
		require.NoError(t, WriteFrame(&buf, f), "frame %d", i)
	}

	r := bytes.NewReader(buf.Bytes())

	for i, want := range frames {
		got, err := ReadFrame(r)
		require.NoError(t, err, "frame %d", i)
		assert.Equal(t, want, got, "frame %d", i)
	}
}
