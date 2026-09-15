package quicx

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"net"
	"os"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/qlog"
	"github.com/quic-go/quic-go/qlogwriter"
)

// Connection is the QUIC-connection surface the tunnel uses. *quic.Conn satisfies it.
type Connection interface {
	OpenStreamSync(ctx context.Context) (*quic.Stream, error)
	AcceptStream(ctx context.Context) (*quic.Stream, error)
	CloseWithError(code quic.ApplicationErrorCode, desc string) error
	Context() context.Context
	RemoteAddr() net.Addr
}

const (
	defaultIdleTimeout     = 5 * time.Minute
	defaultKeepAlivePeriod = 30 * time.Second

	defaultMaxIncomingStreams    int64 = 1024
	defaultMaxIncomingUniStreams int64 = 256

	initialStreamReceiveWindow     uint64 = 256 << 10
	maxStreamReceiveWindow         uint64 = 1 << 20
	initialConnectionReceiveWindow uint64 = 1 << 20
	maxConnectionReceiveWindow     uint64 = 2 << 20
)

// QuicConfig builds the shared tunnel quic.Config. allow0RTT controls 0-RTT
// on the SERVER side only; a client's early-data attempt is driven by its
// session ticket and the listener decides whether to accept it.
func QuicConfig(enableQlog, allow0RTT bool) *quic.Config {
	cfg := &quic.Config{
		MaxIdleTimeout:                 defaultIdleTimeout,
		KeepAlivePeriod:                defaultKeepAlivePeriod,
		MaxIncomingStreams:             defaultMaxIncomingStreams,
		MaxIncomingUniStreams:          defaultMaxIncomingUniStreams,
		EnableDatagrams:                false,
		Allow0RTT:                      allow0RTT,
		InitialStreamReceiveWindow:     initialStreamReceiveWindow,
		MaxStreamReceiveWindow:         maxStreamReceiveWindow,
		InitialConnectionReceiveWindow: initialConnectionReceiveWindow,
		MaxConnectionReceiveWindow:     maxConnectionReceiveWindow,
	}

	if enableQlog {
		cfg.Tracer = func(
			_ context.Context, isClient bool, connID quic.ConnectionID,
		) qlogwriter.Trace {
			role := "server"

			if isClient {
				role = "client"
			}

			filename := role + "_" + connID.String() + ".qlog"

			file, err := os.Create(filename)
			if err != nil {
				slog.Warn("qlog: cannot create file", "filename", filename, "error", err)

				return nil
			}

			trace := qlogwriter.NewConnectionFileSeq(file, isClient, connID, []string{qlog.EventSchema})
			go trace.Run()

			return trace
		}
	}

	return cfg
}

func DialQUIC(ctx context.Context, addr string, tlsConf *tls.Config, qcfg *quic.Config) (Connection, error) {
	conn, err := quic.DialAddr(ctx, addr, tlsConf, qcfg)
	if err != nil {
		return nil, fmt.Errorf("dial quic %s: %w", addr, err)
	}

	return conn, nil
}

func ListenQUIC(addr string, tlsConf *tls.Config, qcfg *quic.Config) (*quic.Listener, error) {
	ln, err := quic.ListenAddr(addr, tlsConf, qcfg)
	if err != nil {
		return nil, fmt.Errorf("listen quic %s: %w", addr, err)
	}

	return ln, nil
}
