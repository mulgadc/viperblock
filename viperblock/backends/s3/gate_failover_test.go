package s3

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// objectStore is the shared state behind every fake gate, the way every real
// gate fronts the same predastore cluster.
type objectStore struct {
	mu      sync.Mutex
	objects map[string][]byte
}

// fakeGate is an S3 gate over an objectStore. mode switches it between
// serving, answering 502, and answering slowly.
type fakeGate struct {
	*httptest.Server
	store    *objectStore
	requests atomic.Int64
	mode     atomic.Int32
	putDelay atomic.Int64
}

const (
	gateServing int32 = iota
	gateBadGateway
)

func newFakeGate(t *testing.T, store *objectStore) *fakeGate {
	t.Helper()
	g := &fakeGate{store: store}
	g.Server = httptest.NewServer(http.HandlerFunc(g.serve))
	t.Cleanup(g.Close)
	return g
}

func (g *fakeGate) serve(w http.ResponseWriter, r *http.Request) {
	g.requests.Add(1)
	if g.mode.Load() == gateBadGateway {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/")
	switch {
	case r.Method == http.MethodHead:
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>bucket</Name><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult>`))
	case r.Method == http.MethodPut:
		if d := time.Duration(g.putDelay.Load()); d > 0 {
			time.Sleep(d)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		g.store.mu.Lock()
		g.store.objects[path] = body
		g.store.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodGet:
		g.store.mu.Lock()
		body, ok := g.store.objects[path]
		g.store.mu.Unlock()
		if !ok {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code></Error>`))
			return
		}
		_, _ = w.Write(body)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

// refusedEndpoint returns an address nothing listens on, so a dial to it is
// refused at once, the way a stopped predastore refuses.
func refusedEndpoint(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	return "http://" + addr
}

// stalledEndpoint accepts connections and never answers, the way a SIGSTOPped
// predastore leaves them in its accept backlog.
func stalledEndpoint(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var mu sync.Mutex
	var held []net.Conn
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			held = append(held, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = l.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range held {
			_ = c.Close()
		}
	})
	return "http://" + l.Addr().String()
}

// syncBuffer is a log sink safe for the backend's concurrent writers.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) count(s string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.Count(b.buf.String(), s)
}

var fastGateTiming = gateTiming{
	stallAfter:   300 * time.Millisecond,
	probeTimeout: 300 * time.Millisecond,
	probeEvery:   100 * time.Millisecond,
}

func failoverBackend(t *testing.T, host string, fallbacks ...string) (*Backend, *syncBuffer) {
	t.Helper()
	backend, err := New(S3Config{
		VolumeName:    "vol-failover000001",
		Bucket:        "bucket",
		Region:        "us-east-1",
		AccessKey:     "failover-access",
		SecretKey:     "failover-secret",
		Host:          host,
		FallbackHosts: fallbacks,
		gateTiming:    fastGateTiming,
	})
	require.NoError(t, err)
	logs := &syncBuffer{}
	backend.SetLogger(slog.New(slog.NewTextHandler(logs, nil)))
	return backend, logs
}

// writeAndReadBack writes n objects and reads each back, all under one bound.
func writeAndReadBack(ctx context.Context, backend *Backend, n int) error {
	for i := range n {
		key := fmt.Sprintf("chunks/%04d", i)
		want := bytes.Repeat([]byte{byte(i)}, 4096)
		if err := backend.WriteKeyCtx(ctx, key, want); err != nil {
			return fmt.Errorf("write %s: %w", key, err)
		}
		got, err := backend.ReadKeyCtx(ctx, key)
		if err != nil {
			return fmt.Errorf("read %s: %w", key, err)
		}
		if !bytes.Equal(got, want) {
			return fmt.Errorf("read %s: got %d bytes that differ from the %d written", key, len(got), len(want))
		}
	}
	return nil
}

// A stopped local gate refuses connections. The volume must open, write and
// read through the next gate after a bounded retry, and log the rollover once.
func TestGateFailoverRefusedLocalGate(t *testing.T) {
	peer := newFakeGate(t, &objectStore{objects: map[string][]byte{}})
	backend, logs := failoverBackend(t, refusedEndpoint(t), peer.URL)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	require.NoError(t, backend.InitCtx(ctx), "the open failed although a peer gate serves")
	require.NoError(t, writeAndReadBack(ctx, backend, 20))
	require.Positive(t, peer.requests.Load())
	require.Equal(t, 1, logs.count(gateRolloverMsg), "want one rollover line:\n%s", logs.buf.String())
}

// A SIGSTOPped local gate accepts and never answers. A write must complete
// through the next gate well inside the 60s response header timeout.
func TestGateFailoverStalledLocalGate(t *testing.T) {
	peer := newFakeGate(t, &objectStore{objects: map[string][]byte{}})
	backend, logs := failoverBackend(t, stalledEndpoint(t), peer.URL)
	require.NoError(t, backend.InitReadOnlyCtx(context.Background()))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start := time.Now()
	require.NoError(t, writeAndReadBack(ctx, backend, 5))
	require.Less(t, time.Since(start), 8*time.Second)
	require.Equal(t, 1, logs.count(gateRolloverMsg), "want one rollover line:\n%s", logs.buf.String())
}

// After the local gate recovers, traffic must go back to it.
func TestGateFailoverReturnsToLocal(t *testing.T) {
	store := &objectStore{objects: map[string][]byte{}}
	local := newFakeGate(t, store)
	peer := newFakeGate(t, store)
	local.mode.Store(gateBadGateway)
	backend, logs := failoverBackend(t, local.URL, peer.URL)
	require.NoError(t, backend.InitReadOnlyCtx(context.Background()))

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	require.NoError(t, writeAndReadBack(ctx, backend, 3))
	require.Equal(t, 1, logs.count(gateRolloverMsg))

	local.mode.Store(gateServing)
	require.Eventually(t, func() bool {
		before := local.requests.Load()
		if err := writeAndReadBack(ctx, backend, 1); err != nil {
			return false
		}
		return local.requests.Load() >= before+2
	}, 10*time.Second, 50*time.Millisecond, "traffic never returned to the recovered local gate")
	require.Equal(t, 1, logs.count(gateRecoveredMsg), "want one recovery line:\n%s", logs.buf.String())

	peerBefore := peer.requests.Load()
	require.NoError(t, writeAndReadBack(ctx, backend, 5))
	require.Equal(t, peerBefore, peer.requests.Load(), "the peer still got traffic after the local gate recovered")
}

// A local gate that is slow but answers is live. It must keep the traffic.
func TestGateFailoverSlowLiveGateNoRollover(t *testing.T) {
	store := &objectStore{objects: map[string][]byte{}}
	local := newFakeGate(t, store)
	peer := newFakeGate(t, store)
	local.putDelay.Store(int64(3 * fastGateTiming.stallAfter))
	backend, logs := failoverBackend(t, local.URL, peer.URL)
	require.NoError(t, backend.InitReadOnlyCtx(context.Background()))

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	require.NoError(t, writeAndReadBack(ctx, backend, 3))
	require.Zero(t, peer.requests.Load(), "a slow but live local gate lost its traffic")
	require.Zero(t, logs.count(gateRolloverMsg))
}

// With no fallback hosts, or with failover switched off, a refused gate fails
// the request as it always has.
func TestGateFailoverOffKeepsOneGate(t *testing.T) {
	peer := newFakeGate(t, &objectStore{objects: map[string][]byte{}})
	for name, setup := range map[string]func(t *testing.T) *Backend{
		"no fallback hosts": func(t *testing.T) *Backend {
			b, _ := failoverBackend(t, refusedEndpoint(t))
			return b
		},
		"switched off": func(t *testing.T) *Backend {
			t.Setenv(gateFailoverEnv, "0")
			b, _ := failoverBackend(t, refusedEndpoint(t), peer.URL)
			return b
		},
	} {
		t.Run(name, func(t *testing.T) {
			backend := setup(t)
			require.NoError(t, backend.InitReadOnlyCtx(context.Background()))
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			require.Error(t, backend.WriteKeyCtx(ctx, "chunks/0000", []byte("x")))
			require.Zero(t, peer.requests.Load())
		})
	}
}

func TestGateList(t *testing.T) {
	require.Equal(t,
		[]string{"https://10.0.0.1:8443", "https://10.0.0.2:8443", "https://192.168.1.2:8443"},
		gateList("10.0.0.1:8443", []string{"https://10.0.0.1:8443", " 10.0.0.2:8443", "", "https://10.0.0.2:8443", "192.168.1.2:8443"}))
	require.Equal(t, []string{"https://127.0.0.1:8443"}, gateList("127.0.0.1:8443", nil))
}
