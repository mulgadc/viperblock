package viperblock

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/mulgadc/viperblock/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNextGCStartIsAlignedAndOffsetBySlot(t *testing.T) {
	interval := 5 * time.Minute
	now := time.Date(2026, 12, 22, 10, 7, 30, 0, time.UTC)
	cases := []struct {
		slot int
		want time.Time
	}{
		{0, time.Date(2026, 12, 22, 10, 10, 0, 0, time.UTC)},
		{30, time.Date(2026, 12, 22, 10, 7, 30, 0, time.UTC).Add(interval)},
		{59, time.Date(2026, 12, 22, 10, 9, 55, 0, time.UTC)},
	}
	for _, c := range cases {
		assert.Equal(t, c.want, nextGCStart(now, interval, c.slot, gcSlots), "slot %d", c.slot)
	}
	// A pass that ends after its slot waits for the slot of the next interval.
	end := time.Date(2026, 12, 22, 10, 10, 0, 1, time.UTC)
	assert.Equal(t, time.Date(2026, 12, 22, 10, 15, 0, 0, time.UTC), nextGCStart(end, interval, 0, gcSlots))
	assert.Equal(t, time.Date(2026, 12, 22, 10, 10, 0, 0, time.UTC), nextGCStart(now, interval, -1, gcSlots), "a bad slot falls back to slot 0")
}

func TestGCSlotSpreadsVolumes(t *testing.T) {
	counts := make([]int, gcSlots)
	const volumes = 6000
	for i := range volumes {
		counts[gcSlot(fmt.Sprintf("vol-%017x", uint64(i)*0x9e3779b97f4a7c15))]++
	}
	for slot, n := range counts {
		assert.Greater(t, n, volumes/gcSlots/2, "slot %d has too few volumes", slot)
		assert.Less(t, n, volumes/gcSlots*2, "slot %d has too many volumes", slot)
	}
}

func TestCtxMutexLockCtxEndsWithTheContext(t *testing.T) {
	var m ctxMutex
	m.Lock()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, m.LockCtx(ctx), context.Canceled)
	m.Unlock()
	require.NoError(t, m.LockCtx(context.Background()))
	m.Unlock()
}

// holdChunkPuts blocks every chunk PUT until the request's context ends.
type holdChunkPuts struct {
	types.Backend

	entered chan struct{}
}

func (b *holdChunkPuts) WriteCtx(ctx context.Context, fileType types.FileType, objectID uint64, headers *[]byte, data *[]byte) error {
	if fileType != types.FileTypeChunk {
		return b.Backend.WriteCtx(ctx, fileType, objectID, headers, data)
	}
	select {
	case b.entered <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return ctx.Err()
}

// TestStopChunkGCReturnsWhileAPassIsInABackendRequest: a detach stops GC
// while its pass waits on a chunk PUT that never answers.
func TestStopChunkGCReturnsWhileAPassIsInABackendRequest(t *testing.T) {
	mv := newMapVolume(t, 64<<20, nil)
	vb, _ := mv.create(t, 5)
	require.NoError(t, vb.Write(0, bytes.Repeat([]byte{0x5a}, int(vb.BlockSize))))
	held := &holdChunkPuts{Backend: vb.Backend, entered: make(chan struct{}, 1)}
	vb.Backend = held
	vb.GCInterval = time.Millisecond
	vb.StartChunkGC()

	select {
	case <-held.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the GC pass did not reach its chunk PUT")
	}
	stopped := make(chan struct{})
	go func() {
		vb.StopChunkGC()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("StopChunkGC waited for a backend request that never answers")
	}
}

// TestSweepDeletesAtMostTheLimitAndLaterSweepsTakeTheRest: a backlog of
// unreferenced chunks is deleted over several sweeps, the limit at a time.
func TestSweepDeletesAtMostTheLimitAndLaterSweepsTakeTheRest(t *testing.T) {
	vb := newGCTestVB(t, t.TempDir(), "vol-limit", true)
	for range 6 {
		writeAndChunk(t, vb, 0, randomBlockData(4))
	}
	require.Equal(t, 6, countChunkObjects(t, vb.Backend, vb.VolumeName))
	vb.gcDeleteLimit = 2
	ctx := context.Background()
	for _, want := range []int{4, 2, 1, 1} {
		vb.runGCSweep(ctx)
		assert.Equal(t, want, countChunkObjects(t, vb.Backend, vb.VolumeName))
	}
	assertClosure(t, vb)
}

// liveBlocksByScan tallies the live blocks of each chunk from the map.
func liveBlocksByScan(vb *VB) map[types.ChunkRef]uint64 {
	out := map[types.ChunkRef]uint64{}
	vb.BlocksToObject.lookup.scan(func(e BlockLookup) bool {
		out[e.chunkRef()] += uint64(e.NumBlocks)
		return true
	})
	return out
}

func requireLiveCountsMatchMap(t *testing.T, vb *VB) {
	t.Helper()
	vb.BlocksToObject.mu.RLock()
	defer vb.BlocksToObject.mu.RUnlock()
	want := liveBlocksByScan(vb)
	for ref, n := range vb.gcRefcount {
		require.Equal(t, want[ref], n, "chunk %v", ref)
	}
	for ref, n := range want {
		require.Equal(t, n, vb.gcRefcount[ref], "chunk %v missing from the live counts", ref)
	}
}

// TestLiveBlockCountsMatchTheMap: after overlapping random writes, a reopen
// and a WAL recovery, each chunk's count equals the live blocks the map
// names in it.
func TestLiveBlockCountsMatchTheMap(t *testing.T) {
	mv := newMapVolume(t, 64<<20, nil)
	vb, _ := mv.create(t, 5)
	rng := newTestRand(3)
	bs := int(vb.BlockSize)
	write := func(rounds int) {
		for range rounds {
			n := 1 + rng.IntN(40)
			data := make([]byte, n*bs)
			rng.Read(data)
			require.NoError(t, vb.Write(uint64(rng.IntN(4000)), data))
			if rng.IntN(8) == 0 {
				require.NoError(t, vb.DrainToBackendCtx(context.Background()))
			}
		}
	}
	write(400)
	require.NoError(t, vb.DrainToBackendCtx(context.Background()))
	requireLiveCountsMatchMap(t, vb)
	write(100) // left in the WAL for the next open to recover
	require.NoError(t, vb.Flush())
	vb.Detach()

	re, _, err := mv.open(t, 6)
	require.NoError(t, err)
	requireLiveCountsMatchMap(t, re)
}

// testRand is a seeded source of ints and bytes for a repeatable load.
type testRand struct {
	*rand.Rand

	bytes *rand.ChaCha8
}

func newTestRand(seed uint64) *testRand {
	var s [32]byte
	binary.LittleEndian.PutUint64(s[:], seed)
	c := rand.NewChaCha8(s)
	return &testRand{Rand: rand.New(c), bytes: c}
}

// Read fills p with random bytes.
func (r *testRand) Read(p []byte) { _, _ = r.bytes.Read(p) }
