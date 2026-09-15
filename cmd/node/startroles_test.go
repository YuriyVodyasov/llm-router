package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/egress"
	"github.com/YuriyVodyasov/llm-router/internal/ingress"
)

// testRoleFlags builds the nodeFlags startRoles reads. Unrelated fields stay
// nil (the role builders never touch them); the fakes ignore cfg, so the
// dereferenced string/bool fields only need to be non-nil.
func testRoleFlags(noEgress, noIngress bool) *nodeFlags {
	f := &nodeFlags{
		listen:     new(string),
		ollamaURL:  new(string),
		serverCert: new(string),
		serverKey:  new(string),
		ca:         new(string),
		qlog:       new(bool),
		allow0RTT:  new(bool),
	}
	f.noEgress = &noEgress
	f.noIngress = &noIngress

	return f
}

// TestStartRoles verifies role gating: only enabled roles start, each reports
// its exit to roleErrCh, and the started count matches the enabled roles.
func TestStartRoles(t *testing.T) {
	tests := []struct {
		name        string
		noEgress    bool
		noIngress   bool
		wantStarted int
		wantEgress  bool
		wantIngress bool
	}{
		{name: "both roles", noEgress: false, noIngress: false, wantStarted: 2, wantEgress: true, wantIngress: true},
		{name: "egress disabled", noEgress: true, noIngress: false, wantStarted: 1, wantEgress: false, wantIngress: true},
		{name: "ingress disabled", noEgress: false, noIngress: true, wantStarted: 1, wantEgress: true, wantIngress: false},
		{name: "both disabled", noEgress: true, noIngress: true, wantStarted: 0, wantEgress: false, wantIngress: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			var egFired, ingFired atomic.Bool

			runner := roleRunner{
				egress: func(context.Context, egress.Config) error {
					<-ctx.Done()

					egFired.Store(true)

					return nil
				},
				ingress: func(context.Context, ingress.Config) error {
					<-ctx.Done()

					ingFired.Store(true)

					return nil
				},
			}
			roleErrCh := make(chan error, 2)

			got := startRoles(
				ctx,
				testRoleFlags(tt.noEgress, tt.noIngress),
				ingress.Config{},
				nil, roleErrCh, nil, gatewaySetup{},
				runner,
			)

			require.Equal(t, tt.wantStarted, got)

			cancel()

			// Drain exactly the roles that started; each reports one error.
			for range tt.wantStarted {
				select {
				case <-roleErrCh:
				case <-time.After(2 * time.Second):
					t.Fatal("role did not report its exit")
				}
			}

			require.Equal(t, tt.wantEgress, egFired.Load(), "egress role start mismatch")
			require.Equal(t, tt.wantIngress, ingFired.Load(), "ingress role start mismatch")
		})
	}
}
