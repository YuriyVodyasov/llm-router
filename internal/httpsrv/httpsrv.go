// Package httpsrv holds the HTTP-server tuning knobs shared across the
// auxiliary HTTP servers (web console, metrics endpoint) and the tunnel
// ingress. The tunnel ingress keeps its own ReadHeaderTimeout (10s,
// ingress-specific); everything else shares these.
package httpsrv

import "time"

const (
	// ReadHeaderTimeout bounds request-header reads on the auxiliary HTTP
	// servers (console, metrics). The tunnel ingress uses its own 10s bound.
	ReadHeaderTimeout = 5 * time.Second

	// IdleTimeout closes established but idle connections (Slowloris-style): a
	// client may not send a body for a long time, and ReadHeaderTimeout alone
	// does not bound an established but idle connection.
	IdleTimeout = 2 * time.Minute
)
