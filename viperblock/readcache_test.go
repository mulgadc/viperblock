package viperblock

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mulgadc/viperblock/types"
	"github.com/stretchr/testify/require"
)

func newTestReadCache(t *testing.T, capBytes int64) *readCache {
	t.Helper()
	c, err := newReadCache(t.TempDir(), capBytes)
	require.NoError(t, err)
	c.statfs = func(string) (uint64, uint64, error) { return 900 << 30, 1000 << 30, nil }
	return c
}

func startReady(t *testing.T, c *readCache) {
	t.Helper()
	c.start()
	require.Eventually(t, c.ready.Load, 5*time.Second, time.Millisecond)
	t.Cleanup(func() { c.close() })
}

// fillAll misses the range twice (admission) and waits for the fills.
func fillAll(t *testing.T, c *readCache, key string, obj []byte, offset, length uint32) {
	t.Helper()
	fetch := func(_ context.Context, us uint32) ([]byte, error) {
		return obj[us:min(int(us)+readCacheUnit, len(obj))], nil
	}
	c.missed(key, offset, length, fetch)
	c.missed(key, offset, length, fetch)
	require.Eventually(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return len(c.filling) == 0
	}, 5*time.Second, time.Millisecond)
}

func randBytes[N int | uint32](t testing.TB, n N) []byte {
	t.Helper()
	b := make([]byte, n)
	_, err := rand.Read(b)
	require.NoError(t, err)
	return b
}

func TestReadCacheAdmitsOnSecondMissAndServesRanges(t *testing.T) {
	c := newTestReadCache(t, 64<<20)
	startReady(t, c)
	obj := randBytes(t, 3*readCacheUnit+1000)
	fetch := func(_ context.Context, us uint32) ([]byte, error) {
		return obj[us:min(int(us)+readCacheUnit, len(obj))], nil
	}

	c.missed("k", 10, 100, fetch)
	require.Eventually(t, func() bool { return c.admitSkips.Load() == 1 }, time.Second, time.Millisecond)
	_, ok := c.read("k", 10, 100)
	require.False(t, ok, "a first miss must not fill")

	fillAll(t, c, "k", obj, 0, uint32(len(obj)))
	for _, r := range [][2]uint32{{10, 100}, {readCacheUnit - 50, 100}, {0, uint32(len(obj))}, {3 * readCacheUnit, 1000}} {
		got, ok := c.read("k", r[0], r[1])
		require.True(t, ok, "range %v", r)
		require.Equal(t, obj[r[0]:r[0]+r[1]], got, "range %v", r)
	}
	_, ok = c.read("k", 3*readCacheUnit, 1001)
	require.False(t, ok, "a range past the object end is a miss")
}

func TestReadCacheEvictsOldestAtCap(t *testing.T) {
	c := newTestReadCache(t, 2*readCacheUnit)
	startReady(t, c)
	obj := randBytes(t, 3*readCacheUnit)
	fillAll(t, c, "a", obj, 0, readCacheUnit)
	fillAll(t, c, "b", obj, 0, readCacheUnit)
	_, ok := c.read("a", 0, 10) // a is now the most recent
	require.True(t, ok)
	fillAll(t, c, "c", obj, 0, readCacheUnit)

	_, okA := c.read("a", 0, 10)
	_, okB := c.read("b", 0, 10)
	_, okC := c.read("c", 0, 10)
	require.True(t, okA)
	require.False(t, okB, "the least recently used unit goes first")
	require.True(t, okC)
	require.LessOrEqual(t, c.used, c.capBytes)
}

func TestReadCacheGuardSkipsFillsBelowReserve(t *testing.T) {
	c := newTestReadCache(t, 64<<20)
	var free atomic.Uint64
	free.Store(100 << 30)
	c.statfs = func(string) (uint64, uint64, error) { return free.Load(), 1000 << 30, nil } // reserve 150 GiB
	startReady(t, c)
	obj := randBytes(t, readCacheUnit)
	fillAll(t, c, "k", obj, 0, readCacheUnit)
	_, ok := c.read("k", 0, 10)
	require.False(t, ok, "no fill below the reserve")
	require.Equal(t, int64(1), c.guardStops.Load())

	free.Store(150<<30 + 512<<20) // above the reserve, inside the 1 GiB margin
	fillAll(t, c, "k", obj, 0, readCacheUnit)
	_, ok = c.read("k", 0, 10)
	require.False(t, ok, "no fill inside the margin")

	free.Store(200 << 30)
	fillAll(t, c, "k", obj, 0, readCacheUnit)
	_, ok = c.read("k", 0, 10)
	require.True(t, ok)
}

func TestReadCacheUsageMarkCoversBytesOnDisk(t *testing.T) {
	c := newTestReadCache(t, 64<<20)
	startReady(t, c)
	obj := randBytes(t, 8*readCacheUnit)
	fillAll(t, c, "k", obj, 0, uint32(len(obj)))

	// No close: this is what an unclean stop leaves.
	require.GreaterOrEqual(t, ReadCacheUsageBytes(c.dir), dirBytes(t, c.dir))
	c.close()
	require.Equal(t, c.used, ReadCacheUsageBytes(c.dir))
}

func dirBytes(t *testing.T, dir string) int64 {
	t.Helper()
	var n int64
	require.NoError(t, filepath.Walk(dir, func(p string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && filepath.Dir(p) != dir {
			n += info.Size()
		}
		return err
	}))
	return n
}

func TestReadCacheRebuildsAfterRestartWithoutBlockingOpen(t *testing.T) {
	c := newTestReadCache(t, 64<<20)
	startReady(t, c)
	obj := randBytes(t, 2*readCacheUnit)
	fillAll(t, c, "k", obj, 0, uint32(len(obj)))
	c.close()

	c2, err := newReadCache(c.dir, 64<<20)
	require.NoError(t, err)
	c2.statfs = c.statfs
	release := make(chan struct{})
	c2.rebuildFn = func() { <-release }
	begin := time.Now()
	c2.start()
	require.Less(t, time.Since(begin), time.Second, "start must not wait for the rebuild")
	_, ok := c2.read("k", 0, 10)
	require.False(t, ok, "reads miss while the rebuild runs")
	close(release)
	require.Eventually(t, c2.ready.Load, 5*time.Second, time.Millisecond)
	t.Cleanup(func() { c2.close() })
	got, ok := c2.read("k", 0, uint32(len(obj)))
	require.True(t, ok)
	require.Equal(t, obj, got)
}

func TestReadCacheDropRemovesUnits(t *testing.T) {
	c := newTestReadCache(t, 64<<20)
	startReady(t, c)
	obj := randBytes(t, 2*readCacheUnit)
	fillAll(t, c, "k", obj, 0, uint32(len(obj)))
	c.drop("k", readCacheUnit-10, 20)
	_, ok := c.read("k", 0, 10)
	require.False(t, ok)
	_, ok = c.read("k", readCacheUnit, 10)
	require.False(t, ok)
	require.Equal(t, int64(2), c.aeadDrops.Load())
}

func TestReadCacheWriteErrorPausesFills(t *testing.T) {
	c := newTestReadCache(t, 64<<20)
	startReady(t, c)
	require.NoError(t, os.WriteFile(filepath.Join(c.dir, "blocker"), nil, 0o600))
	// Each unit subdirectory is replaced by a file, so every write fails.
	for i := range 256 {
		require.NoError(t, os.WriteFile(filepath.Join(c.dir, hexByte(i)), nil, 0o600))
	}
	obj := randBytes(t, readCacheUnit)
	fillAll(t, c, "k", obj, 0, readCacheUnit)
	_, ok := c.read("k", 0, 10)
	require.False(t, ok)
	c.mu.Lock()
	paused := time.Now().Before(c.fillsOff)
	c.mu.Unlock()
	require.True(t, paused, "a write error pauses fills")
}

func hexByte(i int) string {
	return string("0123456789abcdef"[i>>4]) + string("0123456789abcdef"[i&15])
}

func TestReadCacheCloseStopsFills(t *testing.T) {
	c := newTestReadCache(t, 64<<20)
	startReady(t, c)
	block := make(chan struct{})
	fetch := func(ctx context.Context, _ uint32) ([]byte, error) {
		select {
		case <-block:
		case <-ctx.Done():
		}
		return nil, ctx.Err()
	}
	c.missed("k", 0, 10, fetch)
	c.missed("k", 0, 10, fetch)
	done := make(chan struct{})
	go func() { c.close(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("close did not stop the fill")
	}
	close(block)
}

func TestEnableReadCacheRefusesUnencryptedVolume(t *testing.T) {
	vb := newFileBackedVB(t, "vol-rc-clear", nil)
	err := vb.EnableReadCache(t.TempDir(), 64<<20)
	require.True(t, errors.Is(err, ErrReadCacheUnencrypted))
}

// encryptedCachedVB writes payload, moves it to chunks and turns on the cache.
func encryptedCachedVB(t *testing.T, name string, payload []byte) *VB {
	t.Helper()
	vb := newFileBackedVB(t, name, testKey(t, 0x42))
	vb.BlockSize = DefaultBlockSize
	vb.ObjBlockSize = 16 * DefaultBlockSize
	require.NoError(t, vb.SetCacheSize(0, 0))
	require.NoError(t, vb.SaveState())
	openWALsForReadTest(t, vb)
	require.NoError(t, vb.WriteAt(0, payload))
	require.NoError(t, vb.Flush())
	require.NoError(t, vb.WriteWALToChunk(true))
	require.NoError(t, vb.EnableReadCache(filepath.Join(t.TempDir(), "rc"), 64<<20))
	vb.readCache.statfs = func(string) (uint64, uint64, error) { return 900 << 30, 1000 << 30, nil }
	require.Eventually(t, vb.readCache.ready.Load, 5*time.Second, time.Millisecond)
	t.Cleanup(func() { vb.readCache.close() })
	return vb
}

func readUncached(t *testing.T, vb *VB, n uint64) []byte {
	t.Helper()
	got, err := vb.ReadAt(0, n)
	require.NoError(t, err)
	return got
}

func warmReadCache(t *testing.T, vb *VB, n uint64) {
	t.Helper()
	for range 2 {
		_, err := vb.ReadAt(0, n)
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			vb.readCache.mu.Lock()
			defer vb.readCache.mu.Unlock()
			return len(vb.readCache.filling) == 0
		}, 5*time.Second, time.Millisecond)
	}
	require.Positive(t, vb.readCache.fills.Load(), "two misses fill the cache")
}

func TestReadCacheServesEncryptedVolume(t *testing.T) {
	payload := randBytes(t, 6*DefaultBlockSize)
	vb := encryptedCachedVB(t, "vol-rc-serve", payload)
	warmReadCache(t, vb, uint64(len(payload)))
	hits := vb.readCache.hits.Load()
	require.Equal(t, payload, readUncached(t, vb, uint64(len(payload))))
	require.Greater(t, vb.readCache.hits.Load(), hits, "the third read comes from the cache")
}

func TestReadCacheCorruptUnitIsDroppedAndReadFromBackend(t *testing.T) {
	payload := randBytes(t, 6*DefaultBlockSize)
	vb := encryptedCachedVB(t, "vol-rc-corrupt", payload)
	warmReadCache(t, vb, uint64(len(payload)))

	vb.readCache.mu.Lock()
	var paths []string
	for _, e := range vb.readCache.ents {
		paths = append(paths, e.path)
	}
	vb.readCache.mu.Unlock()
	require.NotEmpty(t, paths)
	for _, p := range paths {
		b, err := os.ReadFile(p)
		require.NoError(t, err)
		for i := 64; i < len(b); i++ {
			b[i] ^= 0xff // same length, different bytes
		}
		require.NoError(t, os.WriteFile(p, b, 0o600))
	}

	require.Equal(t, payload, readUncached(t, vb, uint64(len(payload))), "a corrupt unit must not change what a read returns")
	require.Positive(t, vb.readCache.aeadDrops.Load())
}

func TestReadCacheUnitFromReplacedObjectCannotReturnOtherData(t *testing.T) {
	payload := randBytes(t, 6*DefaultBlockSize)
	vb := encryptedCachedVB(t, "vol-rc-replaced", payload)
	// A second chunk, for other blocks, of the same size.
	require.NoError(t, vb.WriteAt(uint64(16*DefaultBlockSize), randBytes(t, 6*DefaultBlockSize)))
	require.NoError(t, vb.Flush())
	require.NoError(t, vb.WriteWALToChunk(true))
	n := uint64(len(payload))
	warmReadCache(t, vb, n)

	vb.BlocksToObject.mu.RLock()
	first, ok1 := vb.BlocksToObject.lookup.find(0)
	second, ok2 := vb.BlocksToObject.lookup.find(16)
	vb.BlocksToObject.mu.RUnlock()
	require.True(t, ok1 && ok2)
	require.NotEqual(t, first.ObjectID, second.ObjectID)
	pathOf := func(id uint64) string {
		return filepath.Join(vb.BaseDir, types.GetFilePath(types.FileTypeChunk, id, vb.VolumeName))
	}
	other, err := os.ReadFile(pathOf(second.ObjectID))
	require.NoError(t, err)
	// A delayed legacy PUT: the first chunk's key now holds other sealed data.
	require.NoError(t, os.WriteFile(pathOf(first.ObjectID), other, 0o600))

	require.Equal(t, payload, readUncached(t, vb, n), "cached units of the original object authenticate for the live map")

	vb.readCache.drop(first.chunkRef().Key(vb.VolumeName), 0, uint32(len(other)))
	for range 3 {
		got, err := vb.ReadAt(0, n)
		require.ErrorIs(t, err, ErrIntegrity, "the replaced object gives the existing error, never other data (got %d bytes)", len(got))
		require.Eventually(t, func() bool {
			vb.readCache.mu.Lock()
			defer vb.readCache.mu.Unlock()
			return len(vb.readCache.filling) == 0
		}, 5*time.Second, time.Millisecond)
	}
}

func TestReadCacheReadsMatchWithoutCacheAfterOverwrite(t *testing.T) {
	payload := randBytes(t, 32*DefaultBlockSize)
	vb := encryptedCachedVB(t, "vol-rc-overwrite", payload)
	warmReadCache(t, vb, uint64(len(payload)))
	patch := randBytes(t, 3*DefaultBlockSize)
	require.NoError(t, vb.WriteAt(uint64(5*DefaultBlockSize), patch))
	require.NoError(t, vb.Flush())
	require.NoError(t, vb.WriteWALToChunk(true))
	want := bytes.Clone(payload)
	copy(want[5*DefaultBlockSize:], patch)
	for range 3 {
		require.Equal(t, want, readUncached(t, vb, uint64(len(want))))
	}
}

// TestReadCacheMixedKeysCloneAndReopen reads a clone whose source holds an
// epoch-zero chunk and a qualified chunk, and whose own write is a third
// chunk, with the cache on, across a restart of the cache.
func TestReadCacheMixedKeysCloneAndReopen(t *testing.T) {
	ctx := context.Background()
	mv := newMapVolume(t, volumeSize, testKey(t, 0x42))
	seed, _ := mv.create(t, 5)
	legacyBytes := randomBlockData(1)
	writeDrain(t, seed, 0, legacyBytes)
	seed.Detach()

	source, _ := mv.engine(t, 6)
	require.NoError(t, source.LoadState())
	require.NoError(t, source.LoadLiveCheckpoint())
	source.mapChain.qualified.Store(true)
	source.LaunchChunkIDs = &atomic.Uint64{}
	require.NoError(t, source.ClaimMapCtx(ctx))
	require.NoError(t, source.RecoverLocalWALs())
	openMapWALs(t, source)
	qualifiedBytes := randomBlockData(1)
	writeDrain(t, source, 1, qualifiedBytes)
	_, err := source.CreateSnapshot("snap")
	require.NoError(t, err)

	cloneName := "clone-rc"
	clone, err := New(&VB{
		VolumeName: cloneName, VolumeSize: source.VolumeSize, BaseDir: source.BaseDir, WALSyncInterval: -1,
		Cache: Cache{Config: CacheConfig{Size: 0}}, MasterKey: mv.key, EncryptionEnabled: true,
	}, source.Backend.GetBackendType(), cloneBackendConfigFor(source, cloneName))
	require.NoError(t, err)
	t.Cleanup(func() { _ = clone.RemoveLocalFiles() })
	openCloneBackend(t, clone)
	require.NoError(t, clone.OpenFromSnapshot("snap"))
	ownBytes := randomBlockData(1)
	require.NoError(t, clone.Write(2, ownBytes))
	require.NoError(t, clone.DrainToBackendCtx(ctx))

	want := append(append(bytes.Clone(legacyBytes), qualifiedBytes...), ownBytes...)
	dir := filepath.Join(t.TempDir(), "rc")
	for round := range 2 {
		require.NoError(t, clone.EnableReadCache(dir, 64<<20))
		clone.readCache.statfs = func(string) (uint64, uint64, error) { return 900 << 30, 1000 << 30, nil }
		require.Eventually(t, clone.readCache.ready.Load, 5*time.Second, time.Millisecond)
		for range 3 {
			require.Equal(t, want, readBlocks(t, clone, 0, 3), "round %d", round)
			require.Eventually(t, func() bool {
				clone.readCache.mu.Lock()
				defer clone.readCache.mu.Unlock()
				return len(clone.readCache.filling) == 0
			}, 5*time.Second, time.Millisecond)
		}
		require.Positive(t, clone.readCache.hits.Load(), "round %d", round)
		clone.readCache.close()
	}
}

// BenchmarkReadCacheHit reads one 8 KiB page from a cached unit.
func BenchmarkReadCacheHit(b *testing.B) {
	c, err := newReadCache(b.TempDir(), 64<<20)
	require.NoError(b, err)
	c.statfs = func(string) (uint64, uint64, error) { return 900 << 30, 1000 << 30, nil }
	c.start()
	require.Eventually(b, c.ready.Load, 5*time.Second, time.Millisecond)
	defer c.close()
	obj := make([]byte, readCacheUnit)
	fetch := func(context.Context, uint32) ([]byte, error) { return obj, nil }
	c.missed("k", 0, 8192, fetch)
	c.missed("k", 0, 8192, fetch)
	require.Eventually(b, func() bool { _, ok := c.read("k", 0, 8192); return ok }, 5*time.Second, time.Millisecond)
	b.ResetTimer()
	for b.Loop() {
		if _, ok := c.read("k", 4096, 8192); !ok {
			b.Fatal("miss")
		}
	}
}
