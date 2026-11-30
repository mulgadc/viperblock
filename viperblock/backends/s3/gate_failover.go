package s3

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyendpoints "github.com/aws/smithy-go/endpoints"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// gateFailoverEnv set to "0" makes the backend ignore FallbackHosts. The data
// path runs in nbdkit, which has no config file, so this is its only switch.
const gateFailoverEnv = "VB_S3_GATE_FAILOVER"

const (
	gateRolloverMsg  = "S3 gate unavailable, rolling over"
	gateTookOverMsg  = "S3 gate took over"
	gateRecoveredMsg = "S3 gate recovered, returning to it"
)

const (
	defaultGateStallAfter   = 5 * time.Second
	defaultGateProbeTimeout = 3 * time.Second
	defaultGateProbeEvery   = 5 * time.Second

	// preferredGateTries is the preferred gate's first try plus its one
	// immediate retry. Every other gate gets one try.
	preferredGateTries = 2
)

// gateTiming sets how fast a stalled gate is found and a down gate re-probed.
// Zero fields take the defaults.
type gateTiming struct {
	stallAfter   time.Duration
	probeTimeout time.Duration
	probeEvery   time.Duration
}

func (t gateTiming) withDefaults() gateTiming {
	if t.stallAfter <= 0 {
		t.stallAfter = defaultGateStallAfter
	}
	if t.probeTimeout <= 0 {
		t.probeTimeout = defaultGateProbeTimeout
	}
	if t.probeEvery <= 0 {
		t.probeEvery = defaultGateProbeEvery
	}
	return t
}

// gateList returns the ordered, deduplicated gate endpoints, host first. An
// entry that is not a plain scheme, host and port, or that uses a different
// scheme than host, is dropped: no plaintext peer and no credential in a log.
func gateList(host string, fallbacks []string) []string {
	seen := make(map[string]bool, len(fallbacks)+1)
	var out []string
	scheme := ""
	for _, h := range append([]string{host}, fallbacks...) {
		h = strings.TrimSpace(h)
		if h == "" {
			continue
		}
		e := normalizeEndpoint(h)
		u, err := url.Parse(e)
		if err != nil || u.User != nil || u.RawQuery != "" || u.Fragment != "" || strings.Trim(u.Path, "/") != "" || u.Host == "" {
			continue
		}
		if scheme == "" {
			scheme = u.Scheme
		} else if u.Scheme != scheme {
			continue
		}
		if !seen[e] {
			seen[e] = true
			out = append(out, e)
		}
	}
	return out
}

// gateFailoverEnabled reports whether fallback gates may be used at all.
func gateFailoverEnabled() bool {
	return os.Getenv(gateFailoverEnv) != "0"
}

// errGateDown is the cancel cause of an attempt moved off a gate marked down.
var errGateDown = errors.New("S3 gate marked down")

type gateKey struct{}
type probeGateKey struct{}

type gateAttempt struct {
	gate       int
	started    time.Time // start of the current stall window
	cancel     context.CancelCauseFunc
	replayable bool
	timer      *time.Timer
	finished   bool
}

type gateState struct {
	endpoint  string
	down      bool
	fails     int
	nextProbe time.Time
	probing   bool
	lastDone  time.Time
	inflight  map[*gateAttempt]struct{}
}

// gateSet routes each request to the first gate that is up, the preferred
// gate first, and moves requests off a gate that refuses or stalls.
type gateSet struct {
	mu     sync.Mutex
	gates  []*gateState
	timing gateTiming
	log    func() *slog.Logger
	volume string

	// probe asks one gate for an answer; nil means the gate answered.
	probe func(ctx context.Context) error

	// pins holds mutable keys whose last write on a gate may still land.
	pins map[string]int

	tookOver     bool
	fallbackPuts int64
	fallbackGets int64
}

func newGateSet(volume string, endpoints []string, timing gateTiming, log func() *slog.Logger) *gateSet {
	s := &gateSet{volume: volume, timing: timing.withDefaults(), log: log, pins: map[string]int{}}
	for _, e := range endpoints {
		s.gates = append(s.gates, &gateState{endpoint: e, inflight: map[*gateAttempt]struct{}{}})
	}
	return s
}

// firstUpLocked is the gate traffic goes to: the first gate that is up, or
// the preferred gate when every gate is down.
func (s *gateSet) firstUpLocked() int {
	for i, g := range s.gates {
		if !g.down {
			return i
		}
	}
	return 0
}

// gateTries is how many tries one request may send to gate.
func gateTries(gate int) int {
	if gate == 0 {
		return preferredGateTries
	}
	return 1
}

// start picks the gate for one try and registers the attempt under one lock,
// so a gate marked down after the pick still cancels it. It skips gates the
// request has used up and probes any more preferred gate that is down and due.
func (s *gateSet) start(key string, mutable bool, tries map[int]int, cancel context.CancelCauseFunc, replayable bool) *gateAttempt {
	s.mu.Lock()
	defer s.mu.Unlock()
	chosen := -1
	if g, ok := s.pins[key]; mutable && ok {
		if tries[g] < gateTries(g) {
			chosen = g
		}
	} else {
		chosen = s.pickLocked(tries)
		first := s.firstUpLocked()
		allDown := s.gates[first].down
		now := time.Now()
		for i, g := range s.gates {
			if (i < first || allDown) && g.down && !g.probing && !now.Before(g.nextProbe) {
				g.probing = true
				go s.runProbe(i)
			}
		}
	}
	if chosen < 0 {
		return nil
	}
	tries[chosen]++
	a := &gateAttempt{gate: chosen, started: time.Now(), cancel: cancel, replayable: replayable}
	s.gates[chosen].inflight[a] = struct{}{}
	a.timer = time.AfterFunc(s.timing.stallAfter, func() { s.checkStall(a) })
	return a
}

// pickLocked is the first up gate with tries left, or the preferred gate when
// every gate is down and it has tries left; -1 means the request is done.
func (s *gateSet) pickLocked(tries map[int]int) int {
	allDown := true
	for i, g := range s.gates {
		if g.down {
			continue
		}
		allDown = false
		if tries[i] < gateTries(i) {
			return i
		}
	}
	if allDown && tries[0] < gateTries(0) {
		return 0
	}
	return -1
}

// end records an attempt's outcome. answered means the gate gave an HTTP
// answer, so it is alive whatever the status.
func (s *gateSet) end(a *gateAttempt, answered, ok bool, op string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a.finished = true
	a.timer.Stop()
	g := s.gates[a.gate]
	delete(g.inflight, a)
	if !answered {
		return
	}
	g.lastDone = time.Now()
	g.fails = 0
	if !ok || a.gate == 0 || !s.gates[0].down {
		return
	}
	switch op {
	case "PutObject":
		s.fallbackPuts++
		if !s.tookOver {
			s.tookOver = true
			s.log().Info(gateTookOverMsg, "volumeName", s.volume, "gate", g.endpoint, "op", op)
		}
	case "GetObject":
		s.fallbackGets++
	}
}

// failed counts a failure on gate; the preferred gate is down at its second
// failure in a row, any other gate at its first.
func (s *gateSet) failed(gate int, reason error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g := s.gates[gate]
	if g.down {
		return
	}
	g.fails++
	if g.fails >= gateTries(gate) {
		s.markDownLocked(gate, reason.Error())
	}
}

func (s *gateSet) pin(key string, gate int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pins[key] = gate
}

func (s *gateSet) unpin(key string, gate int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if g, ok := s.pins[key]; ok && g == gate {
		delete(s.pins, key)
	}
}

func (s *gateSet) markDownLocked(gate int, reason string) {
	g := s.gates[gate]
	if g.down {
		return
	}
	g.down = true
	g.fails = 0
	g.nextProbe = time.Now().Add(s.timing.probeEvery)
	for a := range g.inflight {
		if a.replayable {
			a.cancel(errGateDown)
		}
	}
	if gate == 0 {
		s.tookOver = false
		s.fallbackPuts, s.fallbackGets = 0, 0
	}
	s.log().Warn(gateRolloverMsg, "volumeName", s.volume, "from", g.endpoint, "to", s.gates[s.firstUpLocked()].endpoint, "reason", reason)
}

// checkStall runs each stallAfter while an attempt waits. If its gate has
// answered nothing in that window, one probe decides if it is down.
func (s *gateSet) checkStall(a *gateAttempt) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if a.finished {
		return
	}
	g := s.gates[a.gate]
	if !g.down && !g.probing && !g.lastDone.After(a.started) {
		g.probing = true
		go s.runProbe(a.gate)
	}
	a.started = time.Now()
	a.timer.Reset(s.timing.stallAfter)
}

func (s *gateSet) runProbe(gate int) {
	ctx, cancel := context.WithTimeout(context.Background(), s.timing.probeTimeout)
	err := s.probe(context.WithValue(ctx, probeGateKey{}, gate))
	cancel()

	s.mu.Lock()
	defer s.mu.Unlock()
	g := s.gates[gate]
	g.probing = false
	if err != nil {
		g.nextProbe = time.Now().Add(s.timing.probeEvery)
		s.markDownLocked(gate, "probe failed: "+err.Error())
		return
	}
	g.fails = 0
	if !g.down {
		return
	}
	routed := s.firstUpLocked()
	g.down = false
	if gate < routed || s.gates[routed].down {
		s.log().Info(gateRecoveredMsg, "volumeName", s.volume, "gate", g.endpoint, "from", s.gates[routed].endpoint,
			"fallback_puts", s.fallbackPuts, "fallback_gets", s.fallbackGets)
	}
}

// gateFailure sorts an attempt's error by what it says about the gate.
type gateFailure int

const (
	// gateAnswered is an HTTP answer only a live gate can give.
	gateAnswered gateFailure = iota
	// gateNotReached is a request that never reached the gate.
	gateNotReached
	// gateAmbiguous is a request the gate may have received.
	gateAmbiguous
)

func classifyGateErr(err error) gateFailure {
	// The SDK wraps a send failure in a response error with status 0.
	var statusErr interface{ HTTPStatusCode() int }
	if errors.As(err, &statusErr) && statusErr.HTTPStatusCode() > 0 {
		switch statusErr.HTTPStatusCode() {
		case http.StatusBadGateway, http.StatusGatewayTimeout:
			return gateAmbiguous
		}
		return gateAnswered
	}
	_, sent := errors.AsType[*smithyhttp.RequestSendError](err)
	_, body := errors.AsType[*gateBodyError](err)
	stopped := errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
	if !sent && !body && !stopped {
		return gateAnswered
	}
	if opErr, ok := errors.AsType[*net.OpError](err); ok && opErr.Op == "dial" {
		return gateNotReached
	}
	_, verify := errors.AsType[*tls.CertificateVerificationError](err)
	_, host := errors.AsType[x509.HostnameError](err)
	_, auth := errors.AsType[x509.UnknownAuthorityError](err)
	if verify || host || auth || strings.Contains(err.Error(), "TLS handshake") {
		return gateNotReached
	}
	return gateAmbiguous
}

// gateBodyError is a GetObject body that failed part way.
type gateBodyError struct{ err error }

func (e *gateBodyError) Error() string { return "read S3 response body: " + e.err.Error() }
func (e *gateBodyError) Unwrap() error { return e.err }

// writeOnceKey reports keys that are never overwritten, so a late copy of an
// old write cannot replace a newer one.
func writeOnceKey(path string) bool {
	return strings.Contains(path, "/chunks/") || strings.Contains(path, "/wal/")
}

// chunkKey reports a chunk object, written once under a new id: the only
// write a stalled gate's attempt may be cancelled and resent for.
func chunkKey(path string) bool {
	return strings.Contains(path, "/chunks/chunk.") && strings.HasSuffix(path, ".bin")
}

var replayableReads = map[string]bool{
	"GetObject": true, "HeadObject": true, "HeadBucket": true, "ListObjectsV2": true,
}

// ID implements middleware.FinalizeMiddleware.
func (s *gateSet) ID() string { return "GateFailover" }

// HandleFinalize sends one SDK attempt to the first gate that is up, and on a
// gate failure resends it to the next gate within the same attempt.
func (s *gateSet) HandleFinalize(ctx context.Context, in middleware.FinalizeInput, next middleware.FinalizeHandler) (
	middleware.FinalizeOutput, middleware.Metadata, error,
) {
	if gate, ok := ctx.Value(probeGateKey{}).(int); ok {
		return next.HandleFinalize(context.WithValue(ctx, gateKey{}, gate), in)
	}
	req, ok := in.Request.(*smithyhttp.Request)
	if !ok {
		return next.HandleFinalize(ctx, in)
	}
	op := awsmiddleware.GetOperationName(ctx)
	key := req.URL.Path
	writeOnce := writeOnceKey(key)
	mutable := (op == "PutObject" || op == "DeleteObject") && !writeOnce
	replayable := replayableReads[op] || (op == "PutObject" && chunkKey(key))

	tries := make(map[int]int, len(s.gates))
	var (
		out middleware.FinalizeOutput
		md  middleware.Metadata
		err error
	)
	for {
		actx, cancel := context.WithCancelCause(ctx)
		a := s.start(key, mutable, tries, cancel, replayable)
		if a == nil {
			cancel(nil)
			return out, md, err
		}
		gate := a.gate

		attemptReq := req.Clone()
		if err != nil {
			if rerr := attemptReq.RewindStream(); rerr != nil {
				s.end(a, false, false, op)
				cancel(nil)
				return out, md, err
			}
		}
		attemptIn := in
		attemptIn.Request = attemptReq

		var answered bool
		out, md, answered, err = s.attempt(actx, a, attemptIn, next, op)
		cancel(nil)
		if err == nil || answered {
			if mutable {
				s.unpin(key, gate)
			}
			return out, md, err
		}
		if ctx.Err() != nil {
			// The caller gave up, but the gate may still apply the write.
			if mutable && classifyGateErr(err) != gateNotReached {
				s.pin(key, gate)
			}
			return out, md, err
		}
		s.failed(gate, err)
		if mutable && classifyGateErr(err) == gateAmbiguous {
			s.pin(key, gate)
			return out, md, err
		}
	}
}

// attempt sends the registered try a. A GetObject body is read inside the try,
// so a gate that stops mid-body is covered by the stall watch.
func (s *gateSet) attempt(actx context.Context, a *gateAttempt, in middleware.FinalizeInput, next middleware.FinalizeHandler,
	op string,
) (middleware.FinalizeOutput, middleware.Metadata, bool, error) {
	out, md, err := next.HandleFinalize(context.WithValue(actx, gateKey{}, a.gate), in)
	if err == nil && op == "GetObject" {
		if res, ok := out.Result.(*s3.GetObjectOutput); ok && res.Body != nil {
			data, rerr := io.ReadAll(res.Body)
			_ = res.Body.Close()
			if rerr != nil {
				err = &gateBodyError{err: rerr}
			} else {
				res.Body = &bufferedBody{Reader: bytes.NewReader(data), data: data}
			}
		}
	}
	answered := err == nil || classifyGateErr(err) == gateAnswered
	if errors.Is(context.Cause(actx), errGateDown) {
		answered = false
	}
	s.end(a, answered, err == nil, op)
	return out, md, answered, err
}

// gateResolver points each try at the gate its middleware chose.
type gateResolver struct {
	set  *gateSet
	base s3.EndpointResolverV2
}

var _ s3.EndpointResolverV2 = (*gateResolver)(nil)

func (r *gateResolver) ResolveEndpoint(ctx context.Context, p s3.EndpointParameters) (smithyendpoints.Endpoint, error) {
	if gate, ok := ctx.Value(gateKey{}).(int); ok {
		p.Endpoint = aws.String(r.set.gates[gate].endpoint)
	}
	return r.base.ResolveEndpoint(ctx, p)
}

// bufferedBody is a response body already read inside the attempt. readBody
// hands its bytes to the caller without a second copy.
type bufferedBody struct {
	*bytes.Reader

	data []byte
}

func (b *bufferedBody) Close() error { return nil }

// readBody returns the whole body, reusing the bytes a gate attempt read.
func readBody(body io.Reader) ([]byte, error) {
	if b, ok := body.(*bufferedBody); ok && b.Len() == len(b.data) {
		return b.data, nil
	}
	return io.ReadAll(body)
}
