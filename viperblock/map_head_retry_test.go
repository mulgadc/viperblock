package viperblock

import (
	"context"
	"errors"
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
