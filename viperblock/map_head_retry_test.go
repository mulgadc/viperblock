package viperblock

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// errLeaderChange has the shape the S3 backend returns when predastore answers
// the map-head lookup with 503 while its meta raft elects a leader.
var errLeaderChange = errors.New("operation error S3: ListObjectsV2, exceeded maximum number of attempts, 3, " +
	"https response error StatusCode: 503, api error ServiceUnavailable: Map-head authority unavailable")

// leaderChangeAuthority fails the first `fail` map-head lookups with failErr,
// then answers from the listing, as an authority does once a leader is elected.
type leaderChangeAuthority struct {
	omitMapEpochFromList
	fail    *atomic.Int64
	failErr error
}

func (b leaderChangeAuthority) LatestMapHeadCtx(ctx context.Context, prefix string) (string, error) {
	if b.queries != nil {
		b.queries.Add(1)
	}
	if b.fail.Add(-1) >= 0 {
		return "", b.failErr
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

func TestVolumeOpenWaitsOutMapHeadLeaderChange(t *testing.T) {
	mv := newLeaderChangeVolume(t)
	successor, _ := mv.engine(t, 7)
	fail, queries := &atomic.Int64{}, &atomic.Int64{}
	fail.Store(3)
	successor.Backend = leaderChangeAuthority{
		omitMapEpochFromList: omitMapEpochFromList{Backend: successor.Backend, queries: queries},
		fail:                 fail, failErr: errLeaderChange,
	}

	require.NoError(t, successor.LoadStateAndLiveCheckpointCtx(t.Context()))
	require.Equal(t, int64(4), queries.Load(), "three failed lookups, then the one that answered")
}

// BenchmarkReadLatestMapHead measures map-head discovery on volume open when
// the authority answers the first lookup, the common case.
func BenchmarkReadLatestMapHead(b *testing.B) {
	logger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	b.Cleanup(func() { slog.SetDefault(logger) })
	mv := newMapVolume(b, volumeSize, nil)
	seed, _ := mv.create(b, 5)
	seed.Detach()
	vb, _ := mv.engine(b, 6)
	vb.Backend = leaderChangeAuthority{
		omitMapEpochFromList: omitMapEpochFromList{Backend: vb.Backend},
		fail:                 &atomic.Int64{},
	}
	require.NoError(b, vb.LoadState())
	ctx := context.Background()
	for b.Loop() {
		if _, _, err := vb.readLatestMapHead(ctx); err != nil {
			b.Fatal(err)
		}
	}
}
