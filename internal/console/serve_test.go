package console

import (
	"context"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/occupied"
	"github.com/YuriyVodyasov/llm-router/internal/store"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// freePort grabs an ephemeral TCP port and releases it; a small race window
// remains, acceptable for tests.
func freePort(t *testing.T) string {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	return addr
}

func TestServeStopsOnContextCancel(t *testing.T) {
	ctx := context.Background()

	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "node.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(ctx) })

	detector := occupied.New(occupied.Config{})

	cfg := Config{
		Addr:  freePort(t),
		DB:    db,
		Table: membership.New(membership.Config{SelfID: "self-node"}),
		Self: func() tunnelfb.NodeStateInfo {
			return tunnelfb.NodeStateInfo{ID: "self-node"}
		},
		Models:      func() []tunnelfb.ModelEntry { return nil },
		Occupied:    detector.Status,
		SetOccupied: func(bool) error { return nil },
		SetSetting:  func(string, string) error { return nil },
	}

	serveCtx, cancel := context.WithCancel(context.Background())

	serveErrs := make(chan error, 1)
	go func() {
		serveErrs <- Serve(serveCtx, cfg)
	}()

	cancel()

	select {
	case err := <-serveErrs:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not return after context cancel")
	}
}

// TestValidateBind table-checks the CSRF guard: a bind reachable off the local
// host is refused without Basic Auth, loopback / auth / empty binds pass.
func TestValidateBind(t *testing.T) {
	cases := []struct {
		name    string
		bind    string
		auth    bool
		refused bool
	}{{
		name:    "loopback default without auth is safe",
		bind:    "127.0.0.1:8081",
		refused: false,
	}, {
		name:    "loopback ephemeral port is safe",
		bind:    "127.0.0.1:0",
		refused: false,
	}, {
		name:    "all-interfaces bind needs auth",
		bind:    "0.0.0.0:8081",
		refused: true,
	}, {
		name:    "lan ip bind needs auth",
		bind:    "10.0.0.5:8081",
		refused: true,
	}, {
		name:    "remote bind with auth is allowed",
		bind:    "0.0.0.0:8081",
		auth:    true,
		refused: false,
	}, {
		name:    "empty bind is treated as safe",
		refused: false,
	}}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var auth *BasicAuthConfig

			if c.auth {
				auth = &BasicAuthConfig{Username: "u", Password: "p"}
			}

			err := ValidateBind(c.bind, auth)

			if c.refused {
				require.Error(t, err, "remote bind without auth must be refused")

				return
			}

			require.NoError(t, err)
		})
	}
}

// TestServeRefusesRemoteBindWithoutAuth proves the guard fires at the Serve
// entry point, before any listener is opened.
func TestServeRefusesRemoteBindWithoutAuth(t *testing.T) {
	err := Serve(context.Background(), Config{Addr: "0.0.0.0:8081"})
	require.Error(t, err, "a non-loopback bind must not serve without Basic Auth")
}
