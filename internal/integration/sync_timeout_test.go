package integration

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/YuriyVodyasov/llm-router/internal/egress"
	"github.com/YuriyVodyasov/llm-router/internal/ingress"
	"github.com/YuriyVodyasov/llm-router/internal/membership"
	"github.com/YuriyVodyasov/llm-router/internal/mtls"
	"github.com/YuriyVodyasov/llm-router/internal/quicx"
	"github.com/YuriyVodyasov/llm-router/internal/tunnelfb"
)

// slowStreamChunks and slowStreamDelay define the fake generation: 8 chunks
// every 400 ms keep the response in flight for ~3.2 s, comfortably longer
// than the control-sync timeout used below.
const (
	slowStreamChunks = 8
	slowStreamDelay  = 400 * time.Millisecond
)

// TestDataPlaneStreamSurvivesControlSyncTimeout is the end-to-end regression
// for P0-B: a long streaming generation through a real ingress → QUIC →
// egress path must keep flowing when a control-plane state sync against the
// same peer times out. Both planes multiplex one shared ConnCache, so a
// control drop would kill the stream — before the fix the request died with a
// connection error right after the benign 3 s sync timeout.
func TestDataPlaneStreamSurvivesControlSyncTimeout(t *testing.T) {
	paths, err := mtls.GenerateDevCerts(t.TempDir())
	require.NoError(t, err)

	streamStarted := make(chan struct{})
	var startedOnce sync.Once

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")

		flusher, _ := w.(http.Flusher)

		for i := range slowStreamChunks {
			if i == 0 {
				startedOnce.Do(func() { close(streamStarted) })
			}

			_, _ = w.Write([]byte(`{"token":"` + strconv.Itoa(i) + `"}` + "\n"))

			if flusher != nil {
				flusher.Flush()
			}

			time.Sleep(slowStreamDelay)
		}

		_, _ = w.Write([]byte(`{"done":true}` + "\n"))
	}))
	defer upstream.Close()

	controlSeen := make(chan struct{})
	var controlOnce sync.Once

	controlRelease := make(chan struct{})

	srv, listener, err := egress.Start(egress.Config{
		ListenAddr: "127.0.0.1:0",
		OllamaURL:  upstream.URL,
		CertFile:   paths.ServerCert,
		KeyFile:    paths.ServerKey,
		CAFile:     paths.CA,
		Allow0RTT:  false,
		// Busy peer: consume the control frame and never reply, so the
		// initiator's reply read runs into its deadline.
		Control: func(_ context.Context, _ *quic.Stream, _, _ string, _ *tunnelfb.NodeStateInfo) {
			controlOnce.Do(func() { close(controlSeen) })
			<-controlRelease
		},
	})
	require.NoError(t, err)

	defer close(controlRelease)

	t.Cleanup(func() { _ = listener.Close() })

	go srv.Serve(t.Context(), listener)

	egressAddr := listener.Addr().String()

	clientTLS, err := mtls.LoadMTLSConfig("client", paths.ClientCert, paths.ClientKey, paths.CA, "egress")
	require.NoError(t, err)

	// One cache for both planes, exactly how cmd/node wires them.
	conns := quicx.NewConnCache(clientTLS, false)

	var drops atomic.Int32
	conns.OnDrop = func() { drops.Add(1) }

	table := membership.New(membership.Config{SelfID: "node-a"})
	table.ApplyNodeState("node-b", egressAddr, tunnelfb.NodeStateInfo{
		ID:       "node-b",
		Hostname: "gpu-box",
		Shared:   true,
		Models:   []tunnelfb.ModelEntry{{Name: "llama3.2:latest", Size: 2019393189}},
	}, 1, time.Now())

	handler, err := ingress.New(ingress.Config{
		CertFile:   paths.ClientCert,
		KeyFile:    paths.ClientKey,
		CAFile:     paths.CA,
		ServerName: "egress",
		PeerConns:  conns,
		Peers:      func() []membership.Peer { return table.Alive(time.Now()) },
	})
	require.NoError(t, err)

	client := httptest.NewServer(handler)
	defer client.Close()

	type response struct {
		status int
		body   string
		err    error
	}

	respCh := make(chan response, 1)

	go func() {
		resp, postErr := http.Post(client.URL+"/api/generate", "application/json",
			strings.NewReader(`{"model":"llama3.2","prompt":"hi","stream":true}`))
		if postErr != nil {
			respCh <- response{err: postErr}

			return
		}
		defer func() { _ = resp.Body.Close() }()

		body, readErr := readAllErr(resp)
		respCh <- response{status: resp.StatusCode, body: body, err: readErr}
	}()

	// Wait until the data stream is really flowing, so the sync below races a
	// live generation on the shared connection.
	select {
	case <-streamStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("data-plane generation never started")
	}

	syncer := membership.NewSyncer(membership.New(membership.Config{SelfID: "node-a"}), conns,
		func() tunnelfb.NodeStateInfo {
			return tunnelfb.NodeStateInfo{ID: "node-a", Hostname: "node-a", Version: "test", Generation: 1}
		})

	syncCtx, cancelSync := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancelSync()

	started := time.Now()

	syncErr := syncer.SyncWith(syncCtx, egressAddr)
	syncElapsed := time.Since(started)

	require.Error(t, syncErr, "a stalling control peer must time out")
	require.ErrorIs(t, syncErr, context.DeadlineExceeded)
	assert.Less(t, syncElapsed, 3*time.Second, "the sync must honor its own deadline")

	select {
	case <-controlSeen:
	case <-time.After(3 * time.Second):
		t.Fatal("control stream never reached the egress")
	}

	// The generation is still in flight while we assert the connection was
	// not torn down by the control-plane timeout.
	assert.EqualValues(t, 0, drops.Load(), "control-plane timeout must not drop the shared conn")
	assert.Equal(t, 1, conns.Len(), "shared conn must stay cached after the control timeout")

	var got response

	select {
	case got = <-respCh:
	case <-time.After(20 * time.Second):
		t.Fatal("data-plane request did not finish")
	}

	require.NoError(t, got.err)
	assert.Equal(t, http.StatusOK, got.status, "generation must complete despite the control timeout")
	assert.Contains(t, got.body, `{"done":true}`, "the full streamed response must arrive")
	assert.GreaterOrEqual(t, strings.Count(got.body, `"token"`), slowStreamChunks,
		"every streamed chunk must be delivered")
}

// readAllErr drains a response body without failing the test from a
// goroutine, so the caller reports the error on its own goroutine.
func readAllErr(resp *http.Response) (string, error) {
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}

	return string(body), nil
}
