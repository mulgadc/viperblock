package viperblock

import (
	"context"
	"hash/fnv"
	"sync"
	"time"
)

// gcSlots is the number of start offsets the GC passes of the volumes on a
// host spread across, one interval wide.
const gcSlots = 60

// gcSlot is the volume's start offset, stable across restarts.
func gcSlot(volume string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(volume))
	return int(h.Sum32() % gcSlots)
}

// nextGCStart is the first instant after now at which a pass of the slot
// starts: aligned to the wall clock and offset by the slot's share of the
// interval. predastore's compactor staggers its nodes the same way.
func nextGCStart(now time.Time, interval time.Duration, slot, slots int) time.Time {
	if slots < 1 || slot < 0 || slot >= slots {
		slot, slots = 0, 1
	}
	phase := interval * time.Duration(slot) / time.Duration(slots)
	t := now.Truncate(interval).Add(phase)
	for !t.After(now) {
		t = t.Add(interval)
	}
	return t
}

// ctxMutex is a mutex whose wait can end with a context. The zero value is
// unlocked.
type ctxMutex struct {
	once sync.Once
	ch   chan struct{}
}

func (m *ctxMutex) sem() chan struct{} {
	m.once.Do(func() { m.ch = make(chan struct{}, 1) })
	return m.ch
}

func (m *ctxMutex) Lock() { m.sem() <- struct{}{} }

// LockCtx locks m, or returns ctx's error if ctx ends first.
func (m *ctxMutex) LockCtx(ctx context.Context) error {
	select {
	case m.sem() <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *ctxMutex) Unlock() { <-m.sem() }

// compactLiveDivisor sets the live share below which a chunk is sparse:
// under a quarter of its blocks live.
const compactLiveDivisor = 4

// chunkBlocks is the number of blocks a full chunk holds.
func (vb *VB) chunkBlocks() uint64 {
	return uint64(vb.ObjBlockSize / vb.blockStride())
}
