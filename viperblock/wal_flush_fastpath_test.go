package viperblock

import (
	"bytes"
	"errors"
	"os"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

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
		shard := vb.ShardedWAL.Shards[b&ShardMask]
		records, _, err := vb.readWALFileForRecovery(shard.DB.Name())
		require.NoError(t, err, "shard %d", b&ShardMask)
		require.Len(t, records, 1, "shard %d", b&ShardMask)
		assert.Equal(t, b, records[0].Block)
		assert.True(t, bytes.Equal(sentinelBlock(byte(b)), records[0].Data), "shard %d record bytes", b&ShardMask)
	}
}

// A sync that clears a shard's flag while a torn append holds the shard, and
// whose rollback then fails, leaves the shard clean with a latched error. Every
// later flush must still fail, even one whose records are in other shards.
func TestShardedFlushReportsACleanPoisonedShard(t *testing.T) {
	_, vb := newShardEnv(t, nil)
	sw := vb.ShardedWAL
	shard := sw.Shards[0]
	writeBlock(t, vb, 0, sentinelBlock(0))
	require.NoError(t, vb.flushWrites())
	require.True(t, shard.dirty.Load())

	// The torn append goes straight to the shard, so no buffered block
	// retries it and the next flush reaches the sync phase.
	shortOnce(sw)
	injected := errors.New("injected truncate failure")
	synced := make(chan error, 1)
	sw.truncateFile = func(*os.File, int64) error {
		go func() { synced <- shard.sync() }()
		assert.Eventually(t, func() bool { return !shard.dirty.Load() }, 5*time.Second, time.Millisecond)
		return injected
	}
	require.Error(t, vb.WriteShardedWAL(Block{SeqNum: 1 << 40, Block: 16, Len: uint64(vb.BlockSize), Data: sentinelBlock(16)}))
	require.NoError(t, <-synced)
	sw.truncateFile = nil
	require.False(t, shard.dirty.Load(), "the racing sync left the shard clean")
	require.NotNil(t, shard.rollbackErr.Load())

	writeBlock(t, vb, 1, sentinelBlock(1))
	err := vb.Flush()
	require.ErrorIs(t, err, injected, "a clean shard with a failed rollback must fail the flush's sync")
	assert.Contains(t, err.Error(), "sharded WAL sync, shard 0")
}
