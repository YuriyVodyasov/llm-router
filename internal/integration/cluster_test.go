// Package integration exercises multi-node cluster scenarios in one process:
// real QUIC+mTLS transport, real egress and ingress roles, real SQLite
// stores and the state-sync settings replication path.
package integration

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/egress"
	"github.com/YuriyVodyasov/llm-router/internal/framing"
	"github.com/YuriyVodyasov/llm-router/internal/ingress"
	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
	"github.com/YuriyVodyasov/llm-router/internal/store"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// startEgress binds a real egress role on an ephemeral port backed by a fake
// Ollama upstream; it returns the dial address.
func startEgress(t *testing.T, paths *mtls.DevCertPaths, upstreamURL string) string {
	t.Helper()

	srv, listener, err := egress.Start(egress.Config{
		ListenAddr: "127.0.0.1:0",
		OllamaURL:  upstreamURL,
		CertFile:   paths.ServerCert,
		KeyFile:    paths.ServerKey,
		CAFile:     paths.CA,
		Allow0RTT:  false,
	})
	require.NoError(t, err)

	t.Cleanup(func() { _ = listener.Close() })

	go srv.Serve(t.Context(), listener)

	return listener.Addr().String()
}

func TestRequestCrossesIngressToRemoteOllamaOverQUIC(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = w.Write([]byte("{\"done\":false}\n{\"done\":true}\n"))
	}))
	defer upstream.Close()

	egressAddr := startEgress(t, paths, upstream.URL)

	// The ingress knows the remote node through its peer table.
	table := membership.New(membership.Config{SelfID: "node-a"})
	state := tunnelfb.NodeStateInfo{
		ID:       "node-b",
		Hostname: "gpu-box",
		Shared:   true, // sharing on by default, like a real node
		Models:   []tunnelfb.ModelEntry{{Name: "llama3.2:latest", Size: 2019393189}},
	}
	table.ApplyNodeState("node-b", egressAddr, state, 1, time.Now())

	handler, err := ingress.New(ingress.Config{
		CertFile:   paths.ClientCert,
		KeyFile:    paths.ClientKey,
		CAFile:     paths.CA,
		ServerName: "egress",
		Peers:      func() []membership.Peer { return table.Alive(time.Now()) },
	})
	require.NoError(t, err)

	client := httptest.NewServer(handler)
	defer client.Close()

	resp, err := http.Post(client.URL+"/api/generate", "application/json",
		strings.NewReader(`{"model":"llama3.2","prompt":"hi"}`))
	require.NoError(t, err)
	defer resp.Body.Close()

	body := readAll(t, resp)

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Contains(t, body, "\"done\":true", "response must come from the remote Ollama")
}

// testNode is one cluster member: identity store, peer table, syncer and a
// QUIC control-stream listener — everything except discovery.
type testNode struct {
	id     string
	db     *store.Store
	table  *membership.Table
	syncer *membership.Syncer
	gen    atomic.Uint64
	addr   string // QUIC control listener address
}

// newTestNode boots a node with its own temp DB and control listener; the
// syncer folds replicated settings into the DB last-writer-wins exactly like
// cmd/node's mergePeerState.
func newTestNode(t *testing.T, paths *mtls.DevCertPaths, id string) *testNode {
	t.Helper()

	ctx := t.Context()

	db, err := store.Open(ctx, t.TempDir()+"/node.db")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(ctx) })

	n := &testNode{id: id, db: db, table: membership.New(membership.Config{SelfID: id})}

	serverTLS, tlsErr := mtls.LoadMTLSConfig("server", paths.ServerCert, paths.ServerKey, paths.CA, "")
	require.NoError(t, tlsErr)

	listener, listenErr := quicx.ListenQUIC("127.0.0.1:0", serverTLS, quicx.QuicConfig(false, false))
	require.NoError(t, listenErr)
	t.Cleanup(func() { _ = listener.Close() })

	n.addr = listener.Addr().String()
	n.gen.Store(1)

	clientTLS, tlsErr := mtls.LoadMTLSConfig("client", paths.ClientCert, paths.ClientKey, paths.CA, "egress")
	require.NoError(t, tlsErr)

	self := func() tunnelfb.NodeStateInfo {
		return n.selfState()
	}

	n.syncer = membership.NewSyncer(n.table, quicx.NewConnCache(clientTLS, false), self)
	n.syncer.OnPeerState = func(ctx context.Context, _ string, _ string, st tunnelfb.NodeStateInfo) {
		n.mergeSettings(ctx, st)
	}

	go n.serveControl(ctx, listener)

	return n
}

func (n *testNode) selfState() tunnelfb.NodeStateInfo {
	settings, err := n.db.Settings(context.Background())
	if err != nil {
		return tunnelfb.NodeStateInfo{ID: n.id, Generation: n.gen.Load()}
	}

	entries := make([]tunnelfb.SettingEntry, 0, len(settings))

	for _, s := range settings {
		entries = append(entries, tunnelfb.SettingEntry{
			Key: s.Key, Value: s.Value, Version: s.Version,
			UpdatedAt: s.UpdatedAt.UnixNano(), Writer: s.Writer,
		})
	}

	return tunnelfb.NodeStateInfo{
		ID:         n.id,
		Generation: n.gen.Load(),
		Hostname:   n.id,
		Settings:   entries,
	}
}

// serveControl demultiplexes inbound streams: the first frame must be a
// NodeState control payload, handed to the syncer.
func (n *testNode) serveControl(ctx context.Context, ln *quic.Listener) {
	for {
		conn, err := ln.Accept(ctx)
		if err != nil {
			return
		}

		go func(c *quic.Conn) {
			for {
				stream, streamErr := c.AcceptStream(ctx)
				if streamErr != nil {
					return
				}

				frame, readErr := framing.ReadFrame(stream)
				if readErr != nil {
					return
				}

				state, ok := tunnelfb.ParseNodeState(frame)
				if !ok {
					return
				}

				info := tunnelfb.NodeStateInfoOf(state)
				n.syncer.HandleIncoming(ctx, stream, info.ID, c.RemoteAddr().String(), &info)
			}
		}(conn)
	}
}

func (n *testNode) putLocal(key, value string) {
	_, err := n.db.PutSetting(context.Background(), key, value, n.id)
	if err == nil {
		n.gen.Add(1)
	}
}

func (n *testNode) mergeSettings(ctx context.Context, st tunnelfb.NodeStateInfo) {
	for _, entry := range st.Settings {
		if entry.Key == "" {
			continue
		}

		applied, err := n.db.MergeRemoteSetting(ctx, store.Setting{
			Key:       entry.Key,
			Value:     entry.Value,
			Version:   entry.Version,
			Writer:    entry.Writer,
			UpdatedAt: time.Unix(0, entry.UpdatedAt),
		})
		if err != nil || !applied {
			continue
		}

		n.gen.Add(1)
	}
}

// syncMesh dials every ordered pair once, exchanging states in both directions.
func syncMesh(t *testing.T, nodes ...*testNode) {
	t.Helper()

	for _, from := range nodes {
		for _, to := range nodes {
			if from.id >= to.id {
				continue
			}

			require.NoError(t, from.syncer.SyncWith(t.Context(), to.addr))
		}
	}
}

func TestSettingsReplicateAcrossThreeNodesAndResolveConflicts(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	a := newTestNode(t, paths, "node-a")
	b := newTestNode(t, paths, "node-b")
	c := newTestNode(t, paths, "node-c")

	// A seeds the key and gossips it so every replica holds v1.
	a.putLocal("user_occupied", "false")
	a.putLocal("share_gpu", "init")

	syncMesh(t, a, b, c)

	for _, n := range []*testNode{a, b, c} {
		waitSetting(t, n, "user_occupied", settingExpect{value: "false", version: 1, writer: "node-a"})
		waitSetting(t, n, "share_gpu", settingExpect{value: "init", version: 1, writer: "node-a"})
	}

	// Now B and C concurrently rewrite the replicated row: both bumps land
	// on version 2, so replicas must break the tie deterministically (C
	// wrote later, and its id also sorts higher — every replica converges
	// to the same winning row).
	b.putLocal("share_gpu", "from-b") // version 2, writer node-b
	c.putLocal("share_gpu", "from-c") // version 2, writer node-c

	syncMesh(t, a, b, c)
	syncMesh(t, a, b, c) // second pass carries the resolved rows to everyone

	for _, n := range []*testNode{a, b, c} {
		waitSetting(t, n, "share_gpu", settingExpect{value: "from-c", version: 2, writer: "node-c"})
	}
}

type settingExpect struct {
	value   string
	version uint64
	writer  string
}

// waitSetting polls until the node's DB reports the expected row, proving
// gossip converged without any restarts.
func waitSetting(t *testing.T, n *testNode, key string, want settingExpect) {
	t.Helper()

	require.Eventually(t, func() bool {
		got, found, err := n.db.GetSetting(context.Background(), key)
		if err != nil || !found {
			return false
		}

		return got.Value == want.value && got.Version == want.version && got.Writer == want.writer
	}, 5*time.Second, 20*time.Millisecond, "setting %q on %s", key, n.id)
}

func readAll(t *testing.T, resp *http.Response) string {
	t.Helper()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return string(body)
}
