package viperblock

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mulgadc/viperblock/types"
	"github.com/stretchr/testify/require"
)

// errLeaderChange has the shape the S3 backend returns when predastore answers
// the map-head lookup with 503 while its meta raft elects a leader.
var errLeaderChange = errors.New("operation error S3: ListObjectsV2, exceeded maximum number of attempts, 3, " +
	"https response error StatusCode: 503, api error ServiceUnavailable: Map-head authority unavailable")

// leaderChangeAuthority fails the first `fail` map-head lookups with failErr,
// then answers from the listing, as an authority does once a leader is elected.
// A failing lookup returns failKey with failErr. When cancel is set it is
// called on lookup number cancelAt.
type leaderChangeAuthority struct {
	omitMapEpochFromList

	fail     *atomic.Int64
	failKey  string
	failErr  error
	cancel   context.CancelFunc
	cancelAt int64
}

func (b leaderChangeAuthority) LatestMapHeadCtx(ctx context.Context, prefix string) (string, error) {
	if b.queries != nil && b.queries.Add(1) == b.cancelAt && b.cancel != nil {
		b.cancel()
	}
	if b.fail.Add(-1) >= 0 {
		return b.failKey, b.failErr
	}
	inner := b.omitMapEpochFromList
	inner.queries = nil
	return inner.LatestMapHeadCtx(ctx, prefix)
}

func newLeaderChangeVolume(t *testing.T) *mapVolume {
	t.Helper()
	mv := newMapVolume(t, volumeSize, nil)
	seed, _ := mv.create(t, 5)
	seed.Detach()
	activated := claimQualified(t, mv, 6)
	writeDrain(t, activated, 0, randomBlockData(1))
	activated.Detach()
	return mv
}

// electingSuccessor is the next launcher of the volume, behind an authority
// that fails `fails` lookups with failErr. Waits between lookups are 1 µs.
func electingSuccessor(t *testing.T, mv *mapVolume, fails int64, failErr error) (*VB, *leaderChangeAuthority, *atomic.Int64) {
	t.Helper()
	successor, _ := mv.engine(t, 7)
	successor.mapHeadRetryBackoff = time.Microsecond
	fail, queries := &atomic.Int64{}, &atomic.Int64{}
	fail.Store(fails)
	authority := &leaderChangeAuthority{
		omitMapEpochFromList: omitMapEpochFromList{Backend: successor.Backend, queries: queries},
		fail:                 fail, failErr: failErr,
	}
	successor.Backend = authority
	return successor, authority, queries
}

func TestVolumeOpenWaitsOutMapHeadLeaderChange(t *testing.T) {
	successor, _, queries := electingSuccessor(t, newLeaderChangeVolume(t), 3, errLeaderChange)

	require.NoError(t, successor.LoadStateAndLiveCheckpointCtx(t.Context()))
	require.Equal(t, int64(4), queries.Load(), "three failed lookups, then the one that answered")
}

func TestVolumeOpenStopsOnDeterministicMapHeadError(t *testing.T) {
	forbidden := fmt.Errorf("%w: 403 Forbidden", types.ErrBackendNonRetryable)
	for _, tc := range []struct {
		name string
		key  string
		err  error
		want error
	}{
		{name: "non-retryable", err: forbidden, want: forbidden},
		{name: "canceled", err: context.Canceled, want: context.Canceled},
		{name: "deadline", err: context.DeadlineExceeded, want: context.DeadlineExceeded},
		{name: "confirmed missing", want: ErrMapHeadMissing},
		{name: "invalid key", key: "vol-map/map/head.zzz", want: types.ErrBackendNonRetryable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			successor, authority, queries := electingSuccessor(t, newLeaderChangeVolume(t), 100, tc.err)
			authority.failKey = tc.key

			err := successor.LoadStateAndLiveCheckpointCtx(t.Context())
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, int64(1), queries.Load())
		})
	}
}

func TestVolumeOpenStopsWhenMapHeadStaysUnavailable(t *testing.T) {
	successor, authority, queries := electingSuccessor(t, newLeaderChangeVolume(t), 100, errLeaderChange)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	authority.cancel, authority.cancelAt = cancel, 5

	err := successor.LoadStateAndLiveCheckpointCtx(ctx)
	require.ErrorIs(t, err, ErrMapHeadAuthority)
	require.ErrorContains(t, err, "503")
	require.Equal(t, int64(5), queries.Load(), "the lookups stop when the open's context ends")
}

func TestNewerWriterFenceKeepsOneMapHeadLookup(t *testing.T) {
	successor, authority, queries := electingSuccessor(t, newLeaderChangeVolume(t), 0, errLeaderChange)
	require.NoError(t, successor.LoadStateAndLiveCheckpointCtx(t.Context()))
	queries.Store(0)
	authority.fail.Store(100)

	_, err := successor.higherEpochHeadExists(t.Context())
	require.ErrorIs(t, err, ErrMapHeadAuthority)
	require.Equal(t, int64(1), queries.Load(), "cleanup requeues on a failed lookup; it does not wait")
}

// BenchmarkReadLatestMapHead measures map-head discovery on volume open: the
// common case, where the authority answers the first lookup, and the leader
// change case, where three lookups fail with the observed 503 first.
func BenchmarkReadLatestMapHead(b *testing.B) {
	logger := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	b.Cleanup(func() { slog.SetDefault(logger) })
	for _, tc := range []struct {
		name  string
		fails int64
	}{{"answered", 0}, {"after-leader-change", 3}} {
		b.Run(tc.name, func(b *testing.B) {
			mv := newMapVolume(b, volumeSize, nil)
			seed, _ := mv.create(b, 5)
			seed.Detach()
			vb, _ := mv.engine(b, 6)
			fail := &atomic.Int64{}
			vb.Backend = leaderChangeAuthority{
				omitMapEpochFromList: omitMapEpochFromList{Backend: vb.Backend},
				fail:                 fail, failErr: errLeaderChange,
			}
			vb.mapHeadRetryBackoff = time.Microsecond
			require.NoError(b, vb.LoadState())
			ctx := context.Background()
			for b.Loop() {
				fail.Store(tc.fails)
				// The base fails the leader change case; the tests own correctness.
				if _, _, err := vb.readLatestMapHead(ctx); err != nil && !errors.Is(err, ErrMapHeadAuthority) {
					b.Fatal(err)
				}
			}
		})
	}
}
