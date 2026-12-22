package viperblock

import (
	"context"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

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
func runDBLoad(t *testing.T, load dbLoad, days int) []float64 {
	t.Helper()
	mv := newMapVolume(t, 1<<30, nil)
	vb, _ := mv.create(t, 5)
	// Two ticks of writes for each pass, with no pacing wait.
	vb.CompactMaxBytesPerSec = int64(2*load.tickBlocks*int(vb.blockStride())) / int64(DefaultGCInterval/time.Second)
	vb.compactWait = func(context.Context, time.Duration) error { return nil }
	ctx := context.Background()
	rng := rand.New(rand.NewSource(7))
	bs := int(vb.BlockSize)
	put := func(start uint64, n int) {
		data := make([]byte, n*bs)
		rng.Read(data)
		require.NoError(t, vb.Write(start, data))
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
				n := min(nv, 1+rng.Intn(7))
				put(load.journal+uint64(rng.Int63n(int64(load.veryHot)-8)), n)
				nv -= n
				left -= n
			}
			for left > 0 {
				n := min(left, 1+rng.Intn(7))
				put(wBase+uint64(rng.Int63n(int64(load.warm)-8)), n)
				left -= n
			}
			require.NoError(t, vb.DrainToBackendCtx(ctx))
			mv.clock.advance(tick)
			vb.runGCSweep(ctx)
		}
		amp = append(amp, float64(storedChunkBytes(t, mv.root, mv.name))/float64(liveBlockBytes(vb)))
	}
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
	for day, ratio := range runDBLoad(t, shortDBLoad, 3) {
		t.Logf("day %d: stored/live %.2f", day+1, ratio)
		assert.LessOrEqual(t, ratio, 2.0, "day %d: stored/live", day+1)
	}
}
