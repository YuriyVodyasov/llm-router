// Package quicx provides QUIC transport helpers: tuned config, dial and listen.
package quicx

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/quic-go/quic-go"
	_ "github.com/quic-go/quic-go/qlog" // registers the quic-16 event schema via init
	"github.com/quic-go/quic-go/qlogwriter"
)

// Transport tuning defaults for long-lived tunnels.
//
// Idle timeout and keepalive are deliberately short to avoid holding dead
// connections in a mesh: 50 nodes × 15 s keepalive ≈ 166 pings/s; with
// 30 s keepalive that drops to ~83/s. Connections that lose their peer are
// cleaned up within MaxIdleTimeout instead of lingering until a TCP-level
// retransmit timeout.
const (
	defaultIdleTimeout     = 5 * time.Minute
	defaultKeepAlivePeriod = 30 * time.Second

	defaultMaxIncomingStreams    int64 = 1024
	defaultMaxIncomingUniStreams int64 = 256

	initialStreamReceiveWindow     uint64 = 256 << 10 // 256 KiB
	maxStreamReceiveWindow         uint64 = 1 << 20   // 1 MiB
	initialConnectionReceiveWindow uint64 = 1 << 20   // 1 MiB
	maxConnectionReceiveWindow     uint64 = 2 << 20   // 2 MiB
)

// QuicConfig builds the shared tunnel quic.Config. allow0RTT controls 0-RTT
// on the SERVER side only (quic-go: "Only valid for the server"): a client
// always attempts 0-RTT when it holds a valid session ticket, and the
// listener's allow0RTT decides whether early data is accepted or rejected in
// favor of a full handshake. Accepting early data opens a ~seconds replay
// window for captured flights, so who may enable it is the owner's call
// (egress exposes it as -allow-0rtt, default on for the declared trusted-LAN
// threat model — see docs/architecture.md, «Ограничения и осознанные
// компромиссы»).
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
		// quic-go dropped the logging.ConnectionTracer API; the Tracer callback
		// now returns a qlogwriter.Trace. NewConnectionFileSeq writes the
		// JSON-SEQ qlog format (the FileSeq goroutine flushes and closes the
		// file when the last producer closes). The event schema is registered
		// by the qlog package's init, not passed at construction time.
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

			fileSeq := qlogwriter.NewConnectionFileSeq(file, isClient, connID)
			go fileSeq.Run()

			return fileSeq
		}
	}

	return cfg
}

func DialQUIC(ctx context.Context, addr string, tlsConf *tls.Config, qcfg *quic.Config) (*quic.Conn, error) {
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
