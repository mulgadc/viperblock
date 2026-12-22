package viperblock

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mulgadc/bluebottle/pkg/masterkey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dbLoad is a database-like write load on an injected clock: a journal ring
// written in order, a very hot area and a warm area with scattered page
// writes, and cold data written once. Sizes are in blocks.
type dbLoad struct {
	journal, veryHot, warm, cold uint64
	tickBlocks, ticksPerDay      int
	journalShare, veryHotShare   float64
}

// storedChunkBytes sums the chunk objects the file backend holds.
func storedChunkBytes(t *testing.T, root, volume string) int64 {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(root, volume, "chunks"))
	require.NoError(t, err)
	var total int64
	for _, e := range entries {
		info, err := e.Info()
		require.NoError(t, err)
		total += info.Size()
	}
	return total
}

func liveBlockBytes(vb *VB) int64 {
	var blocks uint64
	vb.BlocksToObject.mu.RLock()
	vb.BlocksToObject.lookup.scan(func(e BlockLookup) bool {
		blocks += uint64(e.NumBlocks)
		return true
	})
	vb.BlocksToObject.mu.RUnlock()
	return int64(blocks) * int64(vb.blockStride())
}

// runDBLoad writes the load for days and returns stored/live at the end of
// each day. GC runs after each tick, as the background goroutine does.
func runDBLoad(t *testing.T, load dbLoad, days int, key *masterkey.Key) []float64 {
	t.Helper()
	mv := newMapVolume(t, 1<<30, key)
	vb, _ := mv.create(t, 5)
	// Each pass may move five sixths of one tick's writes: the default rate
	// (1 MiB/s) over the busiest prod volume's write rate (1.2 MiB/s).
	vb.CompactMaxBytesPerSec = int64(load.tickBlocks*int(vb.blockStride())*5/6) / int64(DefaultGCInterval/time.Second)
	var waited time.Duration
	vb.compactWait = func(_ context.Context, d time.Duration) error {
		waited += d
		return nil
	}
	// The reads of one pass are paced to the pass budget, plus at most one
	// chunk that a pass may always move.
	chunkTime := time.Duration(int64(vb.chunkBlocks()) * int64(vb.blockStride()) * int64(time.Second) / vb.CompactMaxBytesPerSec)
	paced := false
	ctx := context.Background()
	rng := newTestRand(7)
	bs := int(vb.BlockSize)
	model := map[uint64][8]byte{} // block -> first bytes of its newest data
	put := func(start uint64, n int) {
		data := make([]byte, n*bs)
		rng.Read(data)
		require.NoError(t, vb.Write(start, data))
		for i := range n {
			model[start+uint64(i)] = [8]byte(data[i*bs : i*bs+8])
		}
	}
	wBase := load.journal + load.veryHot
	for b := uint64(0); b < wBase+load.warm+load.cold; b += 1024 {
		put(b, 1024)
	}
	require.NoError(t, vb.DrainToBackendCtx(ctx))

	tick := 24 * time.Hour / time.Duration(load.ticksPerDay)
	var jPos uint64
	var amp []float64
	for range days {
		for range load.ticksPerDay {
			left := load.tickBlocks
			for nj := int(float64(left) * load.journalShare); nj > 0; {
				n := min(nj, 256, int(load.journal-jPos%load.journal))
				put(jPos%load.journal, n)
				jPos += uint64(n)
				nj -= n
				left -= n
			}
			for nv := int(float64(load.tickBlocks) * load.veryHotShare); nv > 0; {
				n := min(nv, 1+rng.IntN(7))
				put(load.journal+uint64(rng.Int64N(int64(load.veryHot)-8)), n)
				nv -= n
				left -= n
			}
			for left > 0 {
				n := min(left, 1+rng.IntN(7))
				put(wBase+uint64(rng.Int64N(int64(load.warm)-8)), n)
				left -= n
			}
			require.NoError(t, vb.DrainToBackendCtx(ctx))
			mv.clock.advance(tick)
			waited = 0
			vb.runGCSweep(ctx)
			require.LessOrEqual(t, waited, DefaultGCInterval+chunkTime, "a pass read more than its budget")
			paced = paced || waited > 0
		}
		amp = append(amp, float64(storedChunkBytes(t, mv.root, mv.name))/float64(liveBlockBytes(vb)))
	}
	require.True(t, paced, "no pass waited for the rate")
	check := func(v *VB) {
		for b, want := range model {
			if b%16 == 0 {
				require.Equal(t, want, [8]byte(readBlocks(t, v, b, 1)[:8]), "block %d", b)
			}
		}
		assertClosure(t, v)
	}
	check(vb)
	vb.Detach()
	re, _, err := mv.open(t, 6)
	require.NoError(t, err)
	check(re)
	return amp
}

// The measured write shape of the prod database volume at a small scale:
// runs of 1 to 7 blocks, a quarter of the writes to a small hot area.
var shortDBLoad = dbLoad{
	journal: 2048, veryHot: 1024, warm: 22000, cold: 32000,
	tickBlocks: 2048, ticksPerDay: 32,
	journalShare: 0.10, veryHotShare: 0.25,
}

// TestScatteredOverwritesKeepStoredNearLive: after each day of a
// database-like load, stored chunk bytes stay at or below twice live bytes.
func TestScatteredOverwritesKeepStoredNearLive(t *testing.T) {
	for day, ratio := range runDBLoad(t, shortDBLoad, 3, nil) {
		t.Logf("day %d: stored/live %.2f", day+1, ratio)
		assert.LessOrEqual(t, ratio, 2.0, "day %d: stored/live", day+1)
	}
}
