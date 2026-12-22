package viperblock

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mulgadc/bluebottle/pkg/masterkey"
	"github.com/mulgadc/viperblock/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const rigBlocks = 4096

// compactRig is a format-2 volume, a model of what the guest wrote, and a
// write load that leaves most chunks sparse.
type compactRig struct {
	t     *testing.T
	mv    *mapVolume
	vb    *VB
	rng   *testRand
	model map[uint64][]byte
}

func rigKey(t *testing.T) *masterkey.Key {
	t.Helper()
	raw := bytes.Repeat([]byte{0x4b}, masterkey.MasterKeySize)
	aead, err := masterkey.NewAEAD(raw)
	require.NoError(t, err)
	return &masterkey.Key{AEAD: aead, Fingerprint: masterkey.Fingerprint(raw)}
}

func newCompactRig(t *testing.T, key *masterkey.Key) *compactRig {
	t.Helper()
	mv := newMapVolume(t, 64<<20, key)
	vb, _ := mv.create(t, 5)
	r := &compactRig{t: t, mv: mv, vb: vb, rng: newTestRand(5), model: map[uint64][]byte{}}
	r.tune(vb)
	r.write(0, rigBlocks)
	r.drain()
	return r
}

// tune removes the pacing wait and sets a budget larger than any pass here.
func (r *compactRig) tune(vb *VB) {
	vb.compactWait = func(context.Context, time.Duration) error { return nil }
	vb.CompactMaxBytesPerSec = 1 << 30
}

func (r *compactRig) write(start uint64, n int) {
	bs := int(r.vb.BlockSize)
	data := make([]byte, n*bs)
	r.rng.Read(data)
	require.NoError(r.t, r.vb.Write(start, data))
	for i := range n {
		r.model[start+uint64(i)] = data[i*bs : (i+1)*bs]
	}
}

func (r *compactRig) drain() {
	require.NoError(r.t, r.vb.DrainToBackendCtx(context.Background()))
}

// scatter overwrites random single blocks, one chunk of them for each round.
func (r *compactRig) scatter(rounds int) {
	for range rounds {
		for range 1024 {
			r.write(uint64(r.rng.IntN(rigBlocks)), 1)
		}
		r.drain()
	}
}

// pass runs one GC pass two hours later, as the GC goroutine does.
func (r *compactRig) pass() {
	r.mv.clock.advance(2 * time.Hour)
	r.vb.runGCSweep(context.Background())
}

func (r *compactRig) check(vb *VB) {
	r.t.Helper()
	for b := range uint64(rigBlocks) {
		want, ok := r.model[b]
		if !ok {
			continue
		}
		require.Equal(r.t, want, readBlocks(r.t, vb, b, 1), "block %d", b)
	}
	assertClosure(r.t, vb)
}

func (r *compactRig) reopen(epoch uint64) {
	r.t.Helper()
	r.vb.Detach()
	vb, _, err := r.mv.open(r.t, epoch)
	require.NoError(r.t, err)
	r.tune(vb)
	r.vb = vb
}

func referencedChunks(vb *VB) int {
	vb.BlocksToObject.mu.RLock()
	defer vb.BlocksToObject.mu.RUnlock()
	return len(liveBlocksByScan(vb))
}

// TestS7_CompactionNeverLosesAnAcknowledgedWrite: random writes, GC passes
// that compact and sweep, and reopens never change what a block reads, and
// no map entry names a chunk that is gone.
func TestS7_CompactionNeverLosesAnAcknowledgedWrite(t *testing.T) {
	for _, c := range []struct {
		name string
		key  func(*testing.T) *masterkey.Key
	}{{"cleartext", func(*testing.T) *masterkey.Key { return nil }}, {"encrypted", rigKey}} {
		t.Run(c.name, func(t *testing.T) {
			r := newCompactRig(t, c.key(t))
			epoch := uint64(5)
			moved := 0
			for round := range 12 {
				r.scatter(2)
				before := r.vb.ObjectNum.Load()
				r.pass()
				r.pass()
				moved += int(r.vb.ObjectNum.Load() - before)
				r.check(r.vb)
				if round%4 == 3 {
					r.drain()
					epoch++
					r.reopen(epoch)
					r.write(uint64(r.rng.IntN(rigBlocks)), 1)
					r.drain()
					r.check(r.vb)
				}
			}
			require.Positive(t, moved, "no pass compacted anything")
			// At a quarter threshold the map names at most four times the
			// live data in chunks.
			assert.LessOrEqual(t, referencedChunks(r.vb), 4*rigBlocks/1024, "the map still names many sparse chunks")
		})
	}
}

// TestCompactionGuestWriteBetweenPutAndInstallWins: a guest write that
// lands after the new chunk is written and before its install keeps its
// data, whether it is still pending or already drained.
func TestCompactionGuestWriteBetweenPutAndInstallWins(t *testing.T) {
	for _, drained := range []bool{false, true} {
		r := newCompactRig(t, nil)
		r.scatter(6)
		var raced []uint64
		r.vb.beforeCompactInstall = func() {
			if raced != nil {
				return
			}
			for b := uint64(0); b < rigBlocks && len(raced) < 40; b += 97 {
				r.write(b, 1)
				raced = append(raced, b)
			}
			if drained {
				r.drain()
			}
		}
		r.pass()
		require.NotNil(t, raced, "no compaction chunk was written")
		r.drain()
		r.check(r.vb)
		r.reopen(6)
		r.check(r.vb)
	}
}

// TestCompactionCrashAtEachStepLosesNothing: an engine that stops without
// a drain after the PUT, after the install, after the head commit, or after
// the delete reopens to the same data.
func TestCompactionCrashAtEachStepLosesNothing(t *testing.T) {
	steps := []struct {
		name  string
		after func(r *compactRig)
	}{
		{"after the PUT", func(r *compactRig) {}},
		{"after the install", func(r *compactRig) {}},
		{"after the head commit", func(r *compactRig) { r.drain() }},
		{"after the delete", func(r *compactRig) {
			sources := emptiedChunks(r.vb)
			require.NotEmpty(r.t, sources, "the pass emptied no chunk")
			r.drain()
			r.pass()
			r.pass()
			gone := 0
			for _, ref := range sources {
				if _, err := os.Stat(chunkPath(r.mv, ref)); errors.Is(err, os.ErrNotExist) {
					gone++
				}
			}
			require.Positive(r.t, gone, "no relocated source chunk was deleted")
		}},
	}
	for _, s := range steps {
		t.Run(s.name, func(t *testing.T) {
			r := newCompactRig(t, nil)
			r.t = t
			r.scatter(6)
			if s.name == "after the PUT" {
				r.vb.beforeCompactInstall = func() { panic(errCrash) }
				func() {
					defer func() { require.Equal(t, errCrash, recover()) }()
					r.pass()
				}()
			} else {
				r.pass()
			}
			s.after(r)
			r.vb.Detach()
			vb, _, err := r.mv.open(t, 6)
			require.NoError(t, err)
			r.check(vb)
		})
	}
}

var errCrash = errors.New("crash")

// TestCompactionStopsWhenANewerHolderClaims: a second engine claims the
// volume in the middle of a pass. The first engine's map cannot commit, and
// the second reads the model.
func TestCompactionStopsWhenANewerHolderClaims(t *testing.T) {
	r := newCompactRig(t, nil)
	r.scatter(6)
	var second *VB
	r.vb.beforeCompactInstall = func() {
		if second != nil {
			return
		}
		vb, _, err := r.mv.open(t, 9)
		require.NoError(t, err)
		second = vb
	}
	head := r.vb.mapChain.head.clone()
	r.mv.clock.advance(2 * time.Hour)
	require.True(t, r.vb.sweepChunks(context.Background()))
	sum := r.vb.compactPass(context.Background())
	require.NotNil(t, second)
	require.ErrorIs(t, sum.err, ErrMapFenced)
	assert.Zero(t, sum.blocks, "a move was installed after the takeover")
	_ = r.vb.DrainToBackendCtx(context.Background())
	assert.Equal(t, head, r.vb.mapChain.head, "the old holder's head advanced after the takeover")
	r.check(second)
}

// TestCompactionStopsForASnapshot: once a snapshot references the volume,
// GC latches off and no pass compacts, and the snapshot reads the data it
// froze.
func TestCompactionStopsForASnapshot(t *testing.T) {
	r := newCompactRig(t, nil)
	r.scatter(6)
	frozen := maps.Clone(r.model)
	_, err := r.vb.CreateSnapshot("snap-vol-map")
	require.NoError(t, err)
	r.scatter(2)
	before := r.vb.ObjectNum.Load()
	r.pass()
	r.pass()
	require.True(t, r.vb.gcLatchedOff.Load())
	require.Equal(t, before, r.vb.ObjectNum.Load(), "a pass compacted a snapshotted volume")
	r.check(r.vb)
	clone := createCloneVB(t, r.vb, "snap-vol-map")
	for b := uint64(0); b < rigBlocks; b += 7 {
		require.Equal(t, frozen[b], readBlocks(t, clone, b, 1), "snapshot block %d", b)
	}
}

// TestCompactionSkipsAMissingOrCorruptSource: a source chunk that is gone,
// or a block that does not verify, is counted and not moved.
func TestCompactionSkipsAMissingOrCorruptSource(t *testing.T) {
	r := newCompactRig(t, rigKey(t))
	r.scatter(6)
	r.mv.clock.advance(2 * time.Hour)
	require.True(t, r.vb.sweepChunks(context.Background()))

	victims := sparseChunks(r.vb)
	require.GreaterOrEqual(t, len(victims), 2)
	gone, bad := victims[0], victims[1]
	require.NoError(t, os.Remove(chunkPath(r.mv, gone)))
	corruptChunk(t, chunkPath(r.mv, bad))
	r.vb.BlocksToObject.mu.RLock()
	badBefore := liveBlocksByScan(r.vb)[bad]
	r.vb.BlocksToObject.mu.RUnlock()

	sum := r.vb.compactPass(context.Background())
	require.NoError(t, sum.err)
	assert.Positive(t, sum.missing)
	assert.Positive(t, sum.unverified)
	r.vb.BlocksToObject.mu.RLock()
	stillNamed := liveBlocksByScan(r.vb)
	r.vb.BlocksToObject.mu.RUnlock()
	assert.Positive(t, stillNamed[gone], "blocks of a missing source were moved")
	assert.Equal(t, badBefore, stillNamed[bad], "blocks of a source that did not verify were moved")
}

// TestCompactionEndsOnNoSpace: a full backend ends the pass and the data
// stays as it was.
func TestCompactionEndsOnNoSpace(t *testing.T) {
	r := newCompactRig(t, nil)
	r.scatter(6)
	r.vb.Backend = &createFails{Backend: r.vb.Backend, err: types.ErrNoSpace}
	r.mv.clock.advance(2 * time.Hour)
	require.True(t, r.vb.sweepChunks(context.Background()))
	sum := r.vb.compactPass(context.Background())
	require.ErrorIs(t, sum.err, types.ErrNoSpace)
	assert.Zero(t, sum.blocks)
	r.check(r.vb)
}

// TestCompactionGathersNeighbours: moved blocks are packed in address
// order, so the new chunks need fewer extents than the sources did for the
// same blocks.
func TestCompactionGathersNeighbours(t *testing.T) {
	r := newCompactRig(t, nil)
	r.scatter(16)
	r.vb.BlocksToObject.mu.RLock()
	old := r.vb.BlocksToObject.lookup.copy()
	r.vb.BlocksToObject.mu.RUnlock()
	first := r.vb.ObjectNum.Load()
	r.pass()

	var after int
	moved := map[uint64]bool{}
	r.vb.BlocksToObject.mu.RLock()
	r.vb.BlocksToObject.lookup.scan(func(e BlockLookup) bool {
		if e.ObjectID >= first {
			after++
			for i := range uint64(e.NumBlocks) {
				moved[e.StartBlock+i] = true
			}
		}
		return true
	})
	r.vb.BlocksToObject.mu.RUnlock()
	before := 0
	old.scan(func(e BlockLookup) bool {
		for i := range uint64(e.NumBlocks) {
			if moved[e.StartBlock+i] {
				before++
				break
			}
		}
		return true
	})
	t.Logf("moved %d blocks: %d extents in the sources, %d in the new chunks", len(moved), before, after)
	require.NotEmpty(t, moved)
	assert.Less(t, after, before)
	r.check(r.vb)
}

// TestCompactionWaitsForAnOwnCommittedChunk: after a claim, no pass runs
// until a committed head names a chunk this engine minted.
func TestCompactionWaitsForAnOwnCommittedChunk(t *testing.T) {
	r := newCompactRig(t, nil)
	r.scatter(6)
	r.reopen(6)
	before := r.vb.ObjectNum.Load()
	r.pass()
	require.Equal(t, before, r.vb.ObjectNum.Load(), "an engine with no committed chunk of its own compacted")
	r.write(0, 1)
	r.drain()
	r.pass()
	require.Greater(t, r.vb.ObjectNum.Load(), before+1, "the pass after the first committed chunk did not compact")
	r.check(r.vb)
}

// TestStaleCompactionPutNeverReplacesAChunk: two engines share a key. A
// stale create that arrives after the holder's chunk is refused; one that
// arrives first is replaced by the holder's flush. The holder's data reads
// back either way.
func TestStaleCompactionPutNeverReplacesAChunk(t *testing.T) {
	r := newCompactRig(t, nil)
	creator, ok := r.vb.Backend.(chunkCreator)
	require.True(t, ok)
	headers := r.vb.ChunkHeader()
	stale := bytes.Repeat([]byte{0xee}, 4096)

	// The holder's chunk exists first.
	r.write(10, 1)
	r.drain()
	id, _, _, err := r.vb.LookupBlockToObject(10)
	require.NoError(t, err)
	require.ErrorIs(t, creator.CreateChunkCtx(context.Background(), id, &headers, &stale), types.ErrObjectExists)
	r.check(r.vb)

	// The stale chunk lands first, at the key the holder mints next.
	next := r.vb.ObjectNum.Load()
	require.NoError(t, creator.CreateChunkCtx(context.Background(), next, &headers, &stale))
	r.write(11, 1)
	r.drain()
	id, _, _, err = r.vb.LookupBlockToObject(11)
	require.NoError(t, err)
	require.Equal(t, next, id)
	r.check(r.vb)
}

func sparseChunks(vb *VB) []types.ChunkRef {
	vb.BlocksToObject.mu.RLock()
	defer vb.BlocksToObject.mu.RUnlock()
	var out []types.ChunkRef
	for ref, n := range vb.gcRefcount {
		if n > 0 && n < vb.chunkBlocks()/compactLiveDivisor {
			out = append(out, ref)
		}
	}
	return out
}

func chunkPath(mv *mapVolume, ref types.ChunkRef) string {
	return filepath.Join(mv.root, types.GetFilePath(types.FileTypeChunk, ref.ID, mv.name))
}

func corruptChunk(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	for i := 64; i < len(data); i += 4112 {
		data[i] ^= 0xff
	}
	require.NoError(t, os.WriteFile(path, data, 0o600))
}

// createFails refuses every create-only chunk write with err.
type createFails struct {
	types.Backend

	err error
}

func (b *createFails) CreateChunkCtx(context.Context, uint64, *[]byte, *[]byte) error {
	return b.err
}

// TestCompactionProgressesAtALowRate: a rate whose pass budget is under
// half a chunk still moves a chunk each pass.
func TestCompactionProgressesAtALowRate(t *testing.T) {
	r := newCompactRig(t, nil)
	r.scatter(6)
	r.vb.CompactMaxBytesPerSec = 1024
	before := referencedChunks(r.vb)
	r.pass()
	r.pass()
	assert.Less(t, referencedChunks(r.vb), before)
	r.check(r.vb)
}

// TestCompactionSelectStopsWhenCancelled: a stopped GC ends selection
// between map windows instead of scanning the whole volume.
func TestCompactionSelectStopsWhenCancelled(t *testing.T) {
	r := newCompactRig(t, nil)
	r.scatter(6)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got, err := r.vb.compactSelect(ctx, r.vb.ObjectNum.Load(), 1<<40)
	require.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, got)
}

// emptiedChunks are chunks GC still tracks that the map no longer names.
func emptiedChunks(vb *VB) []types.ChunkRef {
	vb.BlocksToObject.mu.RLock()
	defer vb.BlocksToObject.mu.RUnlock()
	var out []types.ChunkRef
	for ref, n := range vb.gcRefcount {
		if n == 0 {
			out = append(out, ref)
		}
	}
	return out
}

// shortReads answers every read of one chunk as a short read.
type shortReads struct {
	types.Backend

	chunk uint64
}

func (b *shortReads) ReadCtx(ctx context.Context, ft types.FileType, id uint64, off, n uint32) ([]byte, error) {
	if ft == types.FileTypeChunk && id == b.chunk {
		return nil, types.ErrShortRead
	}
	return b.Backend.ReadCtx(ctx, ft, id, off, n)
}

func (b *shortReads) CreateChunkCtx(ctx context.Context, id uint64, h, d *[]byte) error {
	c, ok := b.Backend.(chunkCreator)
	if !ok {
		return errors.New("no create-only writes")
	}
	return c.CreateChunkCtx(ctx, id, h, d)
}

// TestCompactionSkipsAShortSourceRead: a truncated source is skipped and
// the pass goes on to the healthy ones.
func TestCompactionSkipsAShortSourceRead(t *testing.T) {
	r := newCompactRig(t, nil)
	r.scatter(6)
	r.mv.clock.advance(2 * time.Hour)
	require.True(t, r.vb.sweepChunks(context.Background()))
	short := sparseChunks(r.vb)[0]
	r.vb.Backend = &shortReads{Backend: r.vb.Backend, chunk: short.ID}
	sum := r.vb.compactPass(context.Background())
	require.NoError(t, sum.err)
	assert.Positive(t, sum.unverified)
	assert.Positive(t, sum.blocks, "the pass stopped at the short source")
}

// TestSweepDeletesNothingOnceStopped: a sweep whose GC was stopped
// abandons its scan and issues no delete.
func TestSweepDeletesNothingOnceStopped(t *testing.T) {
	r := newCompactRig(t, nil)
	r.scatter(6)
	r.pass()
	r.drain()
	r.mv.clock.advance(2 * time.Hour)
	r.vb.sweepChunks(context.Background()) // first sight starts the deferral
	r.mv.clock.advance(2 * time.Hour)
	before := len(emptiedChunks(r.vb))
	require.Positive(t, before)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.False(t, r.vb.sweepChunks(ctx))
	assert.Len(t, emptiedChunks(r.vb), before, "a stopped sweep deleted chunks")
}

// mappedChunk returns the chunk the map names for block b.
func mappedChunk(t *testing.T, vb *VB, b uint64) types.ChunkRef {
	t.Helper()
	vb.BlocksToObject.mu.RLock()
	defer vb.BlocksToObject.mu.RUnlock()
	var ref types.ChunkRef
	found := false
	vb.BlocksToObject.lookup.scan(func(e BlockLookup) bool {
		if b >= e.StartBlock && b < e.end() {
			ref, found = e.chunkRef(), true
			return false
		}
		return true
	})
	require.True(t, found, "block %d unmapped", b)
	return ref
}

// TestCompactionEmptiesTwoNearlyEmptySources: two chunks left with one live
// block each are merged into one small chunk, and that chunk alone is not
// moved again.
func TestCompactionEmptiesTwoNearlyEmptySources(t *testing.T) {
	r := newCompactRig(t, nil)
	a, b := mappedChunk(t, r.vb, 0), mappedChunk(t, r.vb, 1024)
	require.NotEqual(t, a, b)
	r.write(1, 1023)
	r.write(1025, 1023)
	r.drain()
	before := referencedChunks(r.vb)

	r.pass()
	assert.NotEqual(t, a, mappedChunk(t, r.vb, 0))
	assert.Equal(t, mappedChunk(t, r.vb, 0), mappedChunk(t, r.vb, 1024))
	assert.Equal(t, before-1, referencedChunks(r.vb))

	minted := r.vb.ObjectNum.Load()
	r.pass()
	assert.Equal(t, minted, r.vb.ObjectNum.Load(), "a lone small chunk was moved again")
	r.check(r.vb)
}

// TestReconcileStopsWhenCancelled: a stopped GC leaves the chunk-prefix
// reconcile pending, and the next sweep completes it.
func TestReconcileStopsWhenCancelled(t *testing.T) {
	r := newCompactRig(t, nil)
	r.vb.gcReconciled.Store(false)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r.vb.reconcileChunksOnce(ctx)
	assert.False(t, r.vb.gcReconciled.Load())
	r.vb.reconcileChunksOnce(context.Background())
	assert.True(t, r.vb.gcReconciled.Load())
}

// TestCandidateFilterStopsWhenCancelled: a stopped GC gets no delete
// candidates and keeps each chunk's first-seen time.
func TestCandidateFilterStopsWhenCancelled(t *testing.T) {
	r := newCompactRig(t, nil)
	ref := types.ChunkRef{ID: 1}
	seen := r.vb.mapNow().Add(-24 * time.Hour)
	r.vb.mapChain.chunkSeen = map[types.ChunkRef]time.Time{ref: seen, {ID: 2}: seen}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r.vb.BlocksToObject.mu.Lock()
	got := r.vb.mapChunkCandidatesLocked(ctx, []types.ChunkRef{ref})
	r.vb.BlocksToObject.mu.Unlock()
	assert.Empty(t, got)
	assert.Len(t, r.vb.mapChain.chunkSeen, 2)

	r.vb.BlocksToObject.mu.Lock()
	got = r.vb.mapChunkCandidatesLocked(context.Background(), []types.ChunkRef{ref})
	r.vb.BlocksToObject.mu.Unlock()
	assert.Equal(t, []types.ChunkRef{ref}, got)
}

// TestCandidateCleanupStopsWhenCancelled: a stopped GC ends the first-seen
// cleanup part way, and the next sweep finishes it.
func TestCandidateCleanupStopsWhenCancelled(t *testing.T) {
	r := newCompactRig(t, nil)
	seen := r.vb.mapNow()
	r.vb.mapChain.chunkSeen = map[types.ChunkRef]time.Time{}
	for i := range uint64(3 * 4096) {
		r.vb.mapChain.chunkSeen[types.ChunkRef{ID: 1<<30 + i}] = seen
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r.vb.BlocksToObject.mu.Lock()
	defer r.vb.BlocksToObject.mu.Unlock()
	assert.Empty(t, r.vb.mapChunkCandidatesLocked(ctx, nil))
	assert.NotEmpty(t, r.vb.mapChain.chunkSeen, "a stopped cleanup walked the whole map")
	r.vb.mapChunkCandidatesLocked(context.Background(), nil)
	assert.Empty(t, r.vb.mapChain.chunkSeen)
}
