package viperblock

import (
	"bytes"
	"errors"
	"os"
	"runtime"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// goid returns the calling goroutine's id from its stack header.
func goid() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	field := bytes.Fields(buf[:n])[1]
	id, _ := strconv.ParseUint(string(field), 10, 64)
	return id
}

// fileCalls records the goroutine of every shard append and sync.
type fileCalls struct {
	mu      sync.Mutex
	appends []uint64
	syncs   map[*os.File][]uint64
}

func recordFileCalls(sw *ShardedWAL) *fileCalls {
	c := &fileCalls{syncs: map[*os.File][]uint64{}}
	sw.appendFile = func(f *os.File, b []byte) (int, error) {
		c.mu.Lock()
		c.appends = append(c.appends, goid())
		c.mu.Unlock()
		return f.Write(b)
	}
	sw.syncFile = func(f *os.File) error {
		c.mu.Lock()
		c.syncs[f] = append(c.syncs[f], goid())
		c.mu.Unlock()
		return f.Sync()
	}
	return c
}

// A flush of one block appends and syncs its shard on the caller's goroutine.
func TestShardedFlushOfOneShardRunsOnCaller(t *testing.T) {
	_, vb := newShardEnv(t, nil)
	calls := recordFileCalls(vb.ShardedWAL)

	writeBlock(t, vb, 3, sentinelBlock(3))
	caller := goid()
	require.NoError(t, vb.Flush())

	require.Equal(t, []uint64{caller}, calls.appends, "the append ran on another goroutine")
	shard := vb.ShardedWAL.Shards[3]
	require.Len(t, calls.syncs, 1, "only the dirty shard is synced")
	require.Equal(t, []uint64{caller}, calls.syncs[shard.DB], "the sync ran on another goroutine")
}

// A flush over three shards appends and syncs each once, keeps the others
// clean, and reports every block as flushed.
func TestShardedFlushOfThreeShardsSyncsEachOnce(t *testing.T) {
	_, vb := newShardEnv(t, nil)
	calls := recordFileCalls(vb.ShardedWAL)

	blocks := []uint64{2, 5, 9}
	for _, b := range blocks {
		writeBlock(t, vb, b, sentinelBlock(byte(b)))
	}
	require.NoError(t, vb.Flush())

	assert.Len(t, calls.appends, len(blocks))
	require.Len(t, calls.syncs, len(blocks))
	for _, b := range blocks {
		shard := vb.ShardedWAL.Shards[b&ShardMask]
		assert.Len(t, calls.syncs[shard.DB], 1, "shard %d", b&ShardMask)
		assert.False(t, shard.dirty.Load(), "shard %d", b&ShardMask)
	}
	vb.Writes.mu.RLock()
	assert.Empty(t, vb.Writes.Blocks)
	vb.Writes.mu.RUnlock()
	for _, b := range blocks {
		requireBlock(t, vb, b, sentinelBlock(byte(b)))
	}
}

// A clean shard whose rollback failed still fails every flush, even one whose
// records are all in other shards.
func TestShardedFlushReportsACleanPoisonedShard(t *testing.T) {
	_, vb := newShardEnv(t, nil)
	poisoned := vb.ShardedWAL.Shards[7]
	failed := errors.New("injected rollback failure")
	poisoned.rollbackErr.Store(&failed)
	require.False(t, poisoned.dirty.Load())

	writeBlock(t, vb, 1, sentinelBlock(1))
	err := vb.Flush()
	require.ErrorIs(t, err, failed)
}
