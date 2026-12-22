package viperblock

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/mulgadc/bluebottle/pkg/safecast"
	"github.com/mulgadc/viperblock/types"
)

const (
	// DefaultCompactMaxBytesPerSec paces the live bytes a volume's
	// compaction moves. The busiest prod volume writes 1.2 MiB/s itself.
	DefaultCompactMaxBytesPerSec = 1 << 20
	// compactMinAge keeps a chunk out of compaction until it is this old,
	// so blocks the guest is still overwriting are not moved twice.
	compactMinAge = time.Hour
	// compactWindowBlocks is the address range one map query covers.
	compactWindowBlocks = 1 << 18
)

// chunkCreator is a backend that can write a numeric chunk only if no
// object has its key. Compaction runs only on such a backend.
type chunkCreator interface {
	CreateChunkCtx(ctx context.Context, objectID uint64, headers, data *[]byte) error
}

// compactAge is the chunk counter at an instant: a chunk below id existed
// at t.
type compactAge struct {
	t  time.Time
	id uint64
}

// compactSummary is one pass's outcome, logged as one line.
type compactSummary struct {
	sources, chunks, blocks, lostRace int
	missing, unverified               int
	bytes                             int64
	err                               error
}

// movedBlock is one live block on its way from a sparse chunk to a new one.
type movedBlock struct {
	block, seq uint64
	src        types.ChunkRef
	srcOff     uint32
	sealed     []byte
}

// compactPassBudget is the bytes one pass may move: the rate over one GC
// interval.
func (vb *VB) compactPassBudget() int64 {
	rate := vb.CompactMaxBytesPerSec
	if rate <= 0 {
		rate = DefaultCompactMaxBytesPerSec
	}
	interval := vb.GCInterval
	if interval <= 0 {
		interval = DefaultGCInterval
	}
	return int64(float64(rate) * interval.Seconds())
}

// compactAgeWatermark records the chunk counter now and returns the counter
// of compactMinAge ago: every chunk below it is old enough to move. The
// first call treats every chunk that exists as old.
func (vb *VB) compactAgeWatermark() uint64 {
	now := vb.mapNow()
	if len(vb.compactAges) == 0 {
		vb.compactAges = append(vb.compactAges, compactAge{id: vb.ObjectNum.Load()})
	}
	vb.compactAges = append(vb.compactAges, compactAge{t: now, id: vb.ObjectNum.Load()})
	cut := now.Add(-compactMinAge)
	keep := 0
	for i, a := range vb.compactAges {
		if !a.t.After(cut) {
			keep = i
		}
	}
	vb.compactAges = vb.compactAges[keep:]
	if vb.compactAges[0].t.After(cut) {
		return 0
	}
	return vb.compactAges[0].id
}

// compactPass moves the live blocks of sparse chunks into new chunks, in
// block-address order from a cursor, up to the pass budget. It deletes
// nothing: the sweep deletes a source once no block names it. Called only
// from the GC goroutine, after a sweep that could delete.
func (vb *VB) compactPass(ctx context.Context) (sum compactSummary) {
	creator, ok := vb.Backend.(chunkCreator)
	if !ok || !vb.IsMapDelta() || vb.mapChain.qualified.Load() || !vb.ownChunkCommitted.Load() {
		return sum
	}
	watermark := vb.compactAgeWatermark()
	if watermark == 0 {
		return sum
	}
	extents := vb.compactSelect(watermark, vb.compactPassBudget())
	if len(extents) == 0 {
		return sum
	}
	moved, err := vb.compactRead(ctx, extents, &sum)
	if err != nil {
		sum.err = err
		return sum
	}
	// A new chunk under half full would soon be sparse itself, so a short
	// last batch waits for a later pass.
	perChunk := safecast.Uint64ToInt(vb.chunkBlocks())
	if full := len(moved) / perChunk * perChunk; len(moved)-full < perChunk/2 {
		moved = moved[:full]
	}
	sources := map[types.ChunkRef]struct{}{}
	for _, m := range moved {
		sources[m.src] = struct{}{}
	}
	sum.sources = len(sources)
	sum.err = vb.compactWrite(ctx, creator, moved, &sum)
	return sum
}

// compactSelect walks the map from the cursor and returns the extents of
// sparse, old chunks up to budget bytes, in block order. It stops after one
// full turn of the address space.
func (vb *VB) compactSelect(watermark uint64, budget int64) []BlockLookup {
	stride := int64(vb.blockStride())
	sparseBelow := vb.chunkBlocks() / compactLiveDivisor
	end := vb.VolumeSize / uint64(vb.BlockSize)
	if end == 0 {
		return nil
	}
	var out, window []BlockLookup
	var taken int64
	cursor := vb.compactCursor % end
	for scanned := uint64(0); scanned < end && taken < budget; {
		// The map lock is held for one window at a time, so a guest flush
		// waits for at most one range query.
		hi := min(cursor+compactWindowBlocks, end)
		vb.BlocksToObject.mu.RLock()
		window = vb.BlocksToObject.lookup.collectOverlaps(window[:0], cursor, hi)
		next := hi
		for _, e := range window {
			ref := e.chunkRef()
			live := vb.gcRefcount[ref]
			if ref.Epoch != 0 || ref.ID >= watermark || live == 0 || live >= sparseBelow || e.StartBlock < cursor {
				continue
			}
			out = append(out, e)
			taken += int64(e.NumBlocks) * stride
			if taken >= budget {
				next = e.end()
				break
			}
		}
		vb.BlocksToObject.mu.RUnlock()
		scanned += next - cursor
		cursor = next % end
	}
	vb.compactCursor = cursor
	return out
}

// compactRead fetches the sealed bytes of each extent, bypassing the read
// cache, and verifies them on an encrypted volume. A source that is gone or
// does not verify is skipped and counted.
func (vb *VB) compactRead(ctx context.Context, extents []BlockLookup, sum *compactSummary) ([]movedBlock, error) {
	stride := vb.blockStride()
	var moved []movedBlock
	var scratch []byte
	for _, e := range extents {
		length := uint32(e.NumBlocks) * stride
		raw, err := vb.readChunk(ctx, vb.VolumeName, e.chunkRef(), e.ObjectOffset, length)
		if errors.Is(err, os.ErrNotExist) {
			sum.missing++
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("compact: read chunk %d: %w", e.ObjectID, err)
		}
		if len(raw) != int(length) {
			sum.unverified++
			continue
		}
		if vb.EncryptionEnabled {
			if n := int(e.NumBlocks) * int(vb.BlockSize); cap(scratch) < n {
				scratch = make([]byte, n)
			} else {
				scratch = scratch[:n]
			}
			cb := ConsecutiveBlock{
				StartBlock: e.StartBlock, NumBlocks: e.NumBlocks,
				ObjectID: e.ObjectID, ObjectOffset: e.ObjectOffset,
				SeqNums: e.sliceSeqNums(0, int(e.NumBlocks)),
			}
			if err := vb.openChunkRun(raw, cb, vb.VolumeUUID, vb.volumeNameHash, scratch); err != nil {
				sum.unverified++
				vb.logger().Warn("compact: block did not verify, chunk skipped", "volume", vb.VolumeName, "chunk", e.ObjectID, "err", err)
				continue
			}
		}
		for i := range int(e.NumBlocks) {
			moved = append(moved, movedBlock{
				block: e.StartBlock + uint64(i), seq: e.seqNumAt(i),
				src: e.chunkRef(), srcOff: e.offsetAt(i, stride),
				sealed: raw[i*int(stride) : (i+1)*int(stride)],
			})
		}
	}
	return moved, nil
}

// compactWrite packs the moved blocks into new chunks, paced by the rate,
// and installs each block only if the map still names its source.
func (vb *VB) compactWrite(ctx context.Context, creator chunkCreator, moved []movedBlock, sum *compactSummary) error {
	stride := vb.blockStride()
	perChunk := safecast.Uint64ToInt(vb.chunkBlocks())
	headers := vb.ChunkHeader()
	rate := vb.CompactMaxBytesPerSec
	if rate <= 0 {
		rate = DefaultCompactMaxBytesPerSec
	}
	for start := 0; start < len(moved); start += perChunk {
		batch := moved[start:min(start+perChunk, len(moved))]
		body := make([]byte, 0, len(batch)*int(stride))
		for _, m := range batch {
			body = append(body, m.sealed...)
		}
		if err := vb.compactPause(ctx, time.Duration(int64(len(body))*int64(time.Second)/rate)); err != nil {
			return err
		}
		ref, err := vb.nextChunkRef()
		if err != nil {
			return err
		}
		if err := creator.CreateChunkCtx(ctx, ref.ID, &headers, &body); err != nil {
			return fmt.Errorf("compact: write chunk %d: %w", ref.ID, err)
		}
		sum.chunks++
		sum.bytes += int64(len(body))
		if vb.beforeCompactInstall != nil {
			vb.beforeCompactInstall()
		}
		vb.compactInstall(ref, safecast.IntToUint32(len(headers)), batch, sum)
	}
	return nil
}

// compactInstall maps each block of batch onto chunk ref, if the map still
// names the block's source chunk, offset and SeqNum. A guest write since
// the read wins and the block is counted as lost.
func (vb *VB) compactInstall(ref types.ChunkRef, headerLen uint32, batch []movedBlock, sum *compactSummary) {
	stride := vb.blockStride()
	vb.BlocksToObject.mu.Lock()
	defer vb.BlocksToObject.mu.Unlock()
	still := func(m movedBlock) bool {
		cur, ok := vb.BlocksToObject.lookup.find(m.block)
		if !ok || cur.chunkRef() != m.src {
			return false
		}
		i := safecast.Uint64ToInt(m.block - cur.StartBlock)
		return cur.offsetAt(i, stride) == m.srcOff && cur.seqNumAt(i) == m.seq
	}
	var gcRefcount map[types.ChunkRef]uint64
	if vb.GCEnabled {
		gcRefcount = vb.gcRefcount
		if _, tracked := gcRefcount[ref]; !tracked {
			gcRefcount[ref] = 0
		}
	}
	installed := 0
	for i := 0; i < len(batch); {
		if !still(batch[i]) {
			sum.lostRace++
			i++
			continue
		}
		j := i + 1
		for j < len(batch) && j-i < 65535 && batch[j].block == batch[j-1].block+1 && still(batch[j]) {
			j++
		}
		seqs := make([]uint64, j-i)
		blocks := make([]uint64, j-i)
		for k := i; k < j; k++ {
			seqs[k-i], blocks[k-i] = batch[k].seq, batch[k].block
		}
		nb := BlockLookup{
			StartBlock:   batch[i].block,
			NumBlocks:    safecast.IntToUint16(j - i),
			ObjectID:     ref.ID,
			ChunkEpoch:   ref.Epoch,
			ObjectOffset: headerLen + safecast.IntToUint32(i)*stride,
			SeqNum:       seqs[0],
			SeqNums:      seqs,
		}
		vb.BlocksToObject.insertCoalescedLocked(nb, stride, gcRefcount)
		if vb.BlocksToObject.trackChanges {
			vb.BlocksToObject.changes = append(vb.BlocksToObject.changes, nb)
		}
		if vb.UseBlockStore && vb.BlockStore != nil {
			vb.BlockStore.setPersistedRangeRef(blocks, ref, nb.ObjectOffset, stride, seqs)
		}
		installed += j - i
		i = j
	}
	if installed > 0 {
		vb.BlocksToObject.dirty.Store(true)
	}
	sum.blocks += installed
}

// compactPause waits d, or until ctx ends.
func (vb *VB) compactPause(ctx context.Context, d time.Duration) error {
	if vb.compactWait != nil {
		return vb.compactWait(ctx, d)
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// logCompactPass writes one line for each pass that did work or failed.
func (vb *VB) logCompactPass(sum compactSummary, took time.Duration) {
	if sum.sources == 0 && sum.err == nil && sum.missing == 0 && sum.unverified == 0 {
		return
	}
	attrs := []any{"volume", vb.VolumeName, "sources", sum.sources, "newChunks", sum.chunks,
		"blocksMoved", sum.blocks, "lostRace", sum.lostRace, "bytes", sum.bytes,
		"sourcesMissing", sum.missing, "verifyFailed", sum.unverified, "cursor", vb.compactCursor, "took", took}
	if sum.err != nil {
		vb.logger().Warn("chunk compaction: pass ended early", append(attrs, "err", sum.err)...)
		return
	}
	vb.logger().Info("chunk compaction: pass complete", attrs...)
}

// markClaimStart records the first chunk key this engine can mint.
func (vb *VB) markClaimStart() {
	vb.claimFirstObject.Store(max(vb.ObjectNum.Load(), 1))
}

// noteCommittedRuns opens the compaction gate once a committed map names a
// chunk this engine minted after its claim.
func (vb *VB) noteCommittedRuns(runs []BlockLookup) {
	first := vb.claimFirstObject.Load()
	if first == 0 || vb.ownChunkCommitted.Load() {
		return
	}
	for _, r := range runs {
		if r.ChunkEpoch == 0 && r.ObjectID >= first {
			vb.ownChunkCommitted.Store(true)
			return
		}
	}
}
