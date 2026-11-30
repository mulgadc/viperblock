package s3

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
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

func newFakeGate(t testing.TB, store *objectStore) *fakeGate {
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
		if rng := r.Header.Get("Range"); rng != "" {
			var from, to int
			if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &from, &to); err == nil && from <= to && to < len(body) {
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(body[from : to+1])
				return
			}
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
		key := fmt.Sprintf("chunks/chunk.%08d.bin", i)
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
			require.Error(t, backend.WriteKeyCtx(ctx, "chunks/chunk.00000000.bin", []byte("x")))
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

// Local refused and the first fallback refused: concurrent writers must reach
// the second fallback, within their SDK attempts.
func TestGateFailoverSkipsDeadTiers(t *testing.T) {
	peer := newFakeGate(t, &objectStore{objects: map[string][]byte{}})
	backend, logs := failoverBackend(t, refusedEndpoint(t), refusedEndpoint(t), peer.URL)
	require.NoError(t, backend.InitReadOnlyCtx(context.Background()))

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for w := range 16 {
		wg.Go(func() {
			key := fmt.Sprintf("chunks/chunk.%08d.bin", 100+w)
			if err := backend.WriteKeyCtx(ctx, key, []byte(key)); err != nil {
				errs <- err
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, 2, logs.count(gateRolloverMsg), "want one rollover per dead gate:\n%s", logs.buf.String())
}

// heldGate holds every PUT of one key until released, longer than the client
// waits, so the client cannot know if the write landed.
type heldGate struct {
	*fakeGate

	heldKey string
	release chan struct{}
}

// A write of a mutable key that may still land on a gate pins the key there:
// no later write of it may reach another gate until that gate answers.
func TestGateFailoverMutableKeyPinned(t *testing.T) {
	store := &objectStore{objects: map[string][]byte{}}
	peer := newFakeGate(t, store)
	local := &heldGate{heldKey: "/bucket/vol-failover000001/checkpoints/blocks.live.bin", release: make(chan struct{})}
	local.fakeGate = &fakeGate{store: store}
	local.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && r.URL.Path == local.heldKey {
			<-local.release
		}
		local.serve(w, r)
	}))
	t.Cleanup(local.Close)
	var released sync.Once
	t.Cleanup(func() { released.Do(func() { close(local.release) }) })

	backend, _ := failoverBackend(t, local.URL, peer.URL)
	backend.config.HTTPClient = &http.Client{Timeout: 300 * time.Millisecond}
	require.NoError(t, backend.InitReadOnlyCtx(context.Background()))

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	key := "checkpoints/blocks.live.bin"
	require.Error(t, backend.WriteKeyCtx(ctx, key, []byte("v1")), "the held write reported success")
	require.Error(t, backend.WriteKeyCtx(ctx, key, []byte("v2")), "a write of the pinned key went elsewhere")
	require.Zero(t, peer.requests.Load(), "a write of a pinned key reached the peer")

	released.Do(func() { close(local.release) })
	require.NoError(t, backend.WriteKeyCtx(ctx, key, []byte("v3")))
	got, err := backend.ReadKeyCtx(ctx, key)
	require.NoError(t, err)
	require.Equal(t, "v3", string(got))
}

// A gate that sends headers and part of a body, then stops answering
// anything: the read must complete from the next gate.
func TestGateFailoverStalledReadBody(t *testing.T) {
	store := &objectStore{objects: map[string][]byte{}}
	want := bytes.Repeat([]byte("abcdefgh"), 64<<10)
	store.objects["bucket/vol-failover000001/chunks/body"] = want
	peer := newFakeGate(t, store)

	frozen := make(chan struct{})
	var once sync.Once
	stop := make(chan struct{})
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-frozen:
			<-stop
			return
		default:
		}
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(want)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(want[:len(want)/2])
		w.(http.Flusher).Flush()
		once.Do(func() { close(frozen) })
		<-stop
	}))
	t.Cleanup(local.Close)
	t.Cleanup(func() { close(stop) })

	backend, _ := failoverBackend(t, local.URL, peer.URL)
	require.NoError(t, backend.InitReadOnlyCtx(context.Background()))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	got, err := backend.ReadKeyCtx(ctx, "chunks/body")
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// tlsGate serves a fakeGate over TLS with a certificate whose only SAN is
// 127.0.0.1, issued by ca.
func tlsGate(t *testing.T, store *objectStore, ca *x509.Certificate, caKey *ecdsa.PrivateKey) *fakeGate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: "gate"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	require.NoError(t, err)
	g := &fakeGate{store: store}
	g.Server = httptest.NewUnstartedServer(http.HandlerFunc(g.serve))
	g.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
	g.StartTLS()
	t.Cleanup(g.Close)
	return g
}

// With ordinary verification against the issuing CA, a gate whose
// certificate does not name the dialled address is skipped for the next one.
func TestGateFailoverVerifiesPeerCertificates(t *testing.T) {
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test formation CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	ca, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(ca)

	store := &objectStore{objects: map[string][]byte{}}
	misnamed := tlsGate(t, store, ca, caKey)
	good := tlsGate(t, store, ca, caKey)
	localhostURL := strings.Replace(misnamed.URL, "127.0.0.1", "localhost", 1)
	refused := strings.Replace(refusedEndpoint(t), "http://", "https://", 1)

	backend, logs := failoverBackend(t, refused, localhostURL, good.URL)
	tr := newS3Transport(false)
	tr.TLSClientConfig.RootCAs = roots
	backend.config.HTTPClient = &http.Client{Transport: tr}
	require.NoError(t, backend.InitReadOnlyCtx(context.Background()))

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	require.NoError(t, writeAndReadBack(ctx, backend, 3))
	require.Zero(t, misnamed.requests.Load(), "a gate whose certificate does not name it got a request")
	require.Positive(t, good.requests.Load())
	require.Equal(t, 2, logs.count(gateRolloverMsg), "\n%s", logs.buf.String())
}

// newHeldGate holds every PUT of key until release is closed, then applies it,
// the way a resumed gate applies a write its client stopped waiting for.
func newHeldGate(t *testing.T, store *objectStore, key string) (*fakeGate, func()) {
	t.Helper()
	release := make(chan struct{})
	g := &fakeGate{store: store}
	g.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && r.URL.Path == key {
			<-release
		}
		g.serve(w, r)
	}))
	t.Cleanup(g.Close)
	var once sync.Once
	releaseFn := func() { once.Do(func() { close(release) }) }
	t.Cleanup(releaseFn)
	return g, releaseFn
}

// A caller that gives up on a mutable write does not make it safe to send the
// next write of that key elsewhere: the gate may still apply the first one.
func TestGateFailoverCallerCancelPinsMutableKey(t *testing.T) {
	store := &objectStore{objects: map[string][]byte{}}
	peer := newFakeGate(t, store)
	key := "checkpoints/blocks.live.bin"
	local, release := newHeldGate(t, store, "/bucket/vol-failover000001/"+key)
	backend, _ := failoverBackend(t, local.URL, peer.URL)
	require.NoError(t, backend.InitReadOnlyCtx(context.Background()))

	short, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	require.Error(t, backend.WriteKeyCtx(short, key, []byte("v1")))

	// Down the local gate for everything else; the pinned key must not move.
	backend.gateSet.mu.Lock()
	backend.gateSet.markDownLocked(0, "test")
	backend.gateSet.mu.Unlock()
	require.NoError(t, backend.WriteKeyCtx(context.Background(), "chunks/chunk.00000001.bin", []byte("c")))
	require.Positive(t, peer.requests.Load(), "other traffic did not move to the peer")
	peerBefore := peer.requests.Load()

	done := make(chan error, 1)
	go func() { done <- backend.WriteKeyCtx(context.Background(), key, []byte("v2")) }()
	time.Sleep(300 * time.Millisecond)
	require.Equal(t, peerBefore, peer.requests.Load(), "a write of a pinned key reached the peer")
	release()
	require.NoError(t, <-done)
	require.Equal(t, peerBefore, peer.requests.Load())
}

// Only chunk PUTs are cancelled and resent when a gate stalls. A WAL PUT on
// the same stalled gate keeps its own transport timeout, then moves on.
func TestGateFailoverEarlyCancelOnlyChunks(t *testing.T) {
	peer := newFakeGate(t, &objectStore{objects: map[string][]byte{}})
	for _, c := range []struct {
		key       string
		cancelled bool
	}{
		{"chunks/chunk.00000000000000000003.00000000000000000007.bin", true},
		{"wal/chunks/wal.00000007.bin", false},
	} {
		t.Run(c.key, func(t *testing.T) {
			backend, _ := failoverBackend(t, stalledEndpoint(t), peer.URL)
			backend.config.HTTPClient = &http.Client{Timeout: 2 * time.Second}
			require.NoError(t, backend.InitReadOnlyCtx(context.Background()))
			start := time.Now()
			require.NoError(t, backend.WriteKeyCtx(context.Background(), c.key, []byte("x")))
			took := time.Since(start)
			if c.cancelled {
				require.Less(t, took, 2*time.Second, "a chunk PUT waited for the transport timeout")
			} else {
				require.GreaterOrEqual(t, took, 2*time.Second, "a WAL PUT was cancelled early")
			}
		})
	}
}

// A completion on the gate early in a read must not hide a freeze that comes
// later: each stall window is judged on its own.
func TestGateFailoverStallAfterOverlappingCompletion(t *testing.T) {
	store := &objectStore{objects: map[string][]byte{}}
	want := bytes.Repeat([]byte("0123456789abcdef"), 32<<10)
	store.objects["bucket/vol-failover000001/chunks/chunk.00000009.bin"] = want
	peer := newFakeGate(t, store)

	bodyStarted := make(chan struct{})
	frozen := make(chan struct{})
	stop := make(chan struct{})
	var startOnce, freezeOnce sync.Once
	local := &fakeGate{store: store}
	local.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-frozen:
			<-stop
			return
		default:
		}
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "chunk.00000009.bin") {
			w.Header().Set("Content-Length", strconv.Itoa(len(want)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(want[:len(want)/4])
			w.(http.Flusher).Flush()
			startOnce.Do(func() { close(bodyStarted) })
			<-stop
			return
		}
		local.serve(w, r)
	}))
	t.Cleanup(local.Close)
	t.Cleanup(func() { close(stop) })

	backend, _ := failoverBackend(t, local.URL, peer.URL)
	require.NoError(t, backend.InitReadOnlyCtx(context.Background()))
	go func() {
		<-bodyStarted
		_ = backend.WriteKeyCtx(context.Background(), "chunks/chunk.00000010.bin", []byte("overlap"))
		freezeOnce.Do(func() { close(frozen) })
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start := time.Now()
	got, err := backend.ReadKeyCtx(ctx, "chunks/chunk.00000009.bin")
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Less(t, time.Since(start), 5*time.Second)
}

// A fallback must use the preferred gate's scheme, so a gate list cannot send
// signed volume traffic to a plaintext endpoint.
func TestGateListRefusesSchemeDowngrade(t *testing.T) {
	require.Equal(t,
		[]string{"https://10.0.0.1:8443", "https://10.0.0.2:8443"},
		gateList("10.0.0.1:8443", []string{"http://10.0.0.3:8443", "10.0.0.2:8443", "https://user:pw@10.0.0.4:8443", "https://10.0.0.5:8443/?x=1", "https://10.0.0.6:8443/token", "https://10.0.0.7:8443#token"}))
}

// The body a gate attempt read reaches the caller without a second copy.
func TestReadBodyReusesBufferedBytes(t *testing.T) {
	data := []byte("chunk bytes")
	got, err := readBody(&bufferedBody{Reader: bytes.NewReader(data), data: data})
	require.NoError(t, err)
	require.Equal(t, &data[0], &got[0], "the buffered body was copied again")
	got, err = readBody(strings.NewReader("plain"))
	require.NoError(t, err)
	require.Equal(t, "plain", string(got))
}

func testGateSet(endpoints ...string) *gateSet {
	s := newGateSet("vol-failover000001", endpoints, fastGateTiming, func() *slog.Logger { return slog.New(slog.DiscardHandler) })
	s.probe = func(context.Context) error { return nil }
	return s
}

// Another request's answer between this request's two local failures resets
// the local count; this request must still go to the peer, not stop.
func TestGateFailoverExhaustedLocalGoesToPeer(t *testing.T) {
	s := testGateSet("https://10.0.0.1:8443", "https://10.0.0.2:8443")
	mine, other := map[int]int{}, map[int]int{}
	refused := fmt.Errorf("connection refused")

	a := s.start("k", false, mine, func(error) {}, true)
	require.Equal(t, 0, a.gate)
	s.end(a, false, false, "GetObject")
	s.failed(0, refused)

	b := s.start("k2", false, other, func(error) {}, true)
	require.Equal(t, 0, b.gate)
	s.end(b, true, true, "GetObject")

	a = s.start("k", false, mine, func(error) {}, true)
	require.Equal(t, 0, a.gate)
	s.end(a, false, false, "GetObject")
	s.failed(0, refused)
	require.False(t, s.gates[0].down, "the reset count leaves the local gate up")

	a = s.start("k", false, mine, func(error) {}, true)
	require.NotNil(t, a, "the request stopped with a healthy peer left")
	require.Equal(t, 1, a.gate)
	s.end(a, true, true, "GetObject")
	require.Nil(t, s.start("k", false, mine, func(error) {}, true), "every gate used up ends the request")
}

// A try registered when its gate is picked is cancelled when that gate goes
// down before the request is sent.
func TestGateFailoverDownAfterPickCancelsTry(t *testing.T) {
	s := testGateSet("https://10.0.0.1:8443", "https://10.0.0.2:8443")
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	a := s.start("k", false, map[int]int{}, cancel, true)
	require.Equal(t, 0, a.gate)

	s.failed(0, fmt.Errorf("refused"))
	s.failed(0, fmt.Errorf("refused"))
	require.ErrorIs(t, context.Cause(ctx), errGateDown)
	s.end(a, false, false, "GetObject")
}
