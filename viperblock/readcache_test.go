package viperblock

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mulgadc/viperblock/types"
	"github.com/mulgadc/viperblock/viperblock/backends/s3"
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
	c.missed(key, offset, length, fetch, nil)
	c.missed(key, offset, length, fetch, nil)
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

	c.missed("k", 10, 100, fetch, nil)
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
	c.missed("k", 0, 10, fetch, nil)
	c.missed("k", 0, 10, fetch, nil)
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
	require.ErrorIs(t, err, ErrReadCacheUnencrypted)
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
		p = filepath.Join(vb.readCache.dir, p)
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
	c.missed("k", 0, 8192, fetch, nil)
	c.missed("k", 0, 8192, fetch, nil)
	require.Eventually(b, func() bool {
		_, ok := c.read("k", 0, 8192)
		return ok
	}, 5*time.Second, time.Millisecond)
	b.ResetTimer()
	for b.Loop() {
		if _, ok := c.read("k", 4096, 8192); !ok {
			b.Fatal("miss")
		}
	}
}

// TestReadCacheNeverTouchesVolumeState points the cache at a volume's state
// directory and at a cache that holds foreign files: startup refuses the
// first, and rebuild and eviction leave every non-unit file alone.
func TestReadCacheNeverTouchesVolumeState(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "vol-a")
	wal := filepath.Join(stateDir, "wal", "chunks", "wal.00000001.bin")
	require.NoError(t, os.MkdirAll(filepath.Dir(wal), 0o700))
	require.NoError(t, os.WriteFile(wal, []byte("unsealed"), 0o600))
	_, err := newReadCache(stateDir, 64<<20)
	require.Error(t, err, "a directory that is not empty and has no marker is not a cache")
	require.NoFileExists(t, filepath.Join(stateDir, ReadCacheMarker))

	link := filepath.Join(t.TempDir(), "link")
	require.NoError(t, os.Symlink(stateDir, link))
	_, err = newReadCache(link, 64<<20)
	require.Error(t, err, "a symbolic link is not a cache")

	markerLink := t.TempDir()
	require.NoError(t, os.Symlink(wal, filepath.Join(markerLink, ReadCacheMarker)))
	_, err = newReadCache(markerLink, 64<<20)
	require.Error(t, err, "a marker that is a link is refused")
	b, err := os.ReadFile(wal)
	require.NoError(t, err)
	require.Equal(t, "unsealed", string(b))

	// A real cache that also holds foreign files in a hash directory.
	c := newTestReadCache(t, 2*readCacheUnit)
	foreign := filepath.Join(c.dir, "ab", "wal.00000001.bin")
	require.NoError(t, os.MkdirAll(filepath.Dir(foreign), 0o700))
	require.NoError(t, os.WriteFile(foreign, []byte("x"), 0o600))
	require.NoError(t, os.WriteFile(foreign+".tmp", []byte("x"), 0o600))
	startReady(t, c)
	obj := randBytes(t, readCacheUnit)
	for _, k := range []string{"a", "b", "c", "d"} {
		fillAll(t, c, k, obj, 0, readCacheUnit)
	}
	require.Positive(t, c.evicts.Load())
	require.FileExists(t, foreign)
	require.FileExists(t, foreign+".tmp")
}

func TestReadCacheFillsOnlyAfterVerifyAndOnlyMatchingBytes(t *testing.T) {
	payload := randBytes(t, 6*DefaultBlockSize)
	vb := encryptedCachedVB(t, "vol-rc-verify", payload)
	vb.BlocksToObject.mu.RLock()
	bl, ok := vb.BlocksToObject.lookup.find(0)
	vb.BlocksToObject.mu.RUnlock()
	require.True(t, ok)
	ref := bl.chunkRef()
	reject := func([]byte) error { return ErrIntegrity }
	for range 3 {
		require.ErrorIs(t, vb.readChunkVerified(t.Context(), vb.VolumeName, ref, 0, 4096, reject), ErrIntegrity)
	}
	require.Eventually(t, func() bool {
		vb.readCache.mu.Lock()
		defer vb.readCache.mu.Unlock()
		return len(vb.readCache.filling) == 0
	}, 5*time.Second, time.Millisecond)
	require.Zero(t, vb.readCache.fills.Load(), "a rejected read never fills")

	// A unit fetched after the object changed does not match the verified bytes.
	c := newTestReadCache(t, 64<<20)
	startReady(t, c)
	verified := append([]byte("VBCE"), randBytes(t, 8188)...)
	changed := append([]byte("VBCE"), randBytes(t, readCacheUnit-4)...)
	check := func(unitStart uint32, unit []byte) bool {
		return bytes.Equal(unit[:len(verified)], verified)
	}
	fetch := func(context.Context, uint32) ([]byte, error) { return changed, nil }
	c.missed("k", 0, 8192, fetch, check)
	c.missed("k", 0, 8192, fetch, check)
	require.Eventually(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return len(c.filling) == 0
	}, 5*time.Second, time.Millisecond)
	_, ok = c.read("k", 0, 10)
	require.False(t, ok)
}

func TestReadCacheFillRechecksFreeSpaceAfterTheFetch(t *testing.T) {
	c := newTestReadCache(t, 64<<20)
	var free atomic.Uint64
	free.Store(900 << 30)
	c.statfs = func(string) (uint64, uint64, error) { return free.Load(), 1000 << 30, nil }
	startReady(t, c)
	gate := make(chan struct{})
	fetch := func(context.Context, uint32) ([]byte, error) {
		<-gate
		return make([]byte, readCacheUnit), nil
	}
	c.missed("k", 0, 10, fetch, nil)
	c.missed("k", 0, 10, fetch, nil)
	free.Store(100 << 30) // another writer takes the space while the fetch waits
	close(gate)
	require.Eventually(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return len(c.filling) == 0
	}, 5*time.Second, time.Millisecond)
	_, ok := c.read("k", 0, 10)
	require.False(t, ok)
	require.Zero(t, dirBytes(t, c.dir))
}

func TestReadCacheDiskUseStaysAtTheCap(t *testing.T) {
	c := newTestReadCache(t, 4*readCacheUnit)
	startReady(t, c)
	obj := randBytes(t, readCacheUnit)
	for i := range 12 {
		fillAll(t, c, "k"+strconv.Itoa(i), obj, 0, readCacheUnit)
		require.LessOrEqual(t, dirBytes(t, c.dir), c.capBytes)
	}
}

func TestReadCacheFailedMarkWriteAllocatesNothing(t *testing.T) {
	c := newTestReadCache(t, 64<<20)
	require.NoError(t, os.Mkdir(filepath.Join(c.dir, ReadCacheUsage+".tmp"), 0o700))
	startReady(t, c)
	fillAll(t, c, "k", randBytes(t, readCacheUnit), 0, readCacheUnit)
	_, ok := c.read("k", 0, 10)
	require.False(t, ok)
	require.Zero(t, dirBytes(t, c.dir))
	c.mu.Lock()
	require.Zero(t, c.used)
	c.mu.Unlock()
}

func TestReadCacheCloseDoesNotWaitForARebuild(t *testing.T) {
	c := newTestReadCache(t, 64<<20)
	require.NoError(t, writeUsageFile(c, 5<<30))
	block := make(chan struct{})
	t.Cleanup(func() { close(block) })
	c.rebuildFn = func() { <-block }
	c.start()
	begin := time.Now()
	report := c.close()
	require.Less(t, time.Since(begin), readCacheCloseWait+time.Second)
	require.Contains(t, report, "finished=false")
	require.Equal(t, int64(5<<30), ReadCacheUsageBytes(c.dir), "the conservative mark stays")
}

func writeUsageFile(c *readCache, n int64) error {
	c.markMu.Lock()
	defer c.markMu.Unlock()
	if err := c.writeUsage(n); err != nil {
		return err
	}
	c.mark = n
	return nil
}

// TestReadCacheS3MatchesReadsWithoutCache compares every read with the cache
// on against the same read with it off, on the S3 backend, across overwrites.
func TestReadCacheS3MatchesReadsWithoutCache(t *testing.T) {
	name := fmt.Sprintf("vol-rc-s3-%d", time.Now().UnixNano())
	vb, err := New(&VB{
		VolumeName: name, VolumeSize: volumeSize, BaseDir: t.TempDir(), WALSyncInterval: -1,
		MasterKey: testKey(t, 0x42), EncryptionEnabled: true, Cache: Cache{Config: CacheConfig{Size: 0}},
	}, S3Backend, s3.S3Config{
		VolumeName: name, VolumeSize: volumeSize, Region: "ap-southeast-2", Bucket: sharedBucket,
		AccessKey: AccessKey, SecretKey: SecretKey, Host: fmt.Sprintf("https://%s", sharedServerHost), HTTPClient: testHTTPClient,
	})
	require.NoError(t, err)
	require.NoError(t, vb.Backend.Init())
	vb.BlockSize = DefaultBlockSize
	vb.ObjBlockSize = 16 * DefaultBlockSize
	require.NoError(t, vb.SaveState())
	openWALsForReadTest(t, vb)

	n := uint64(48 * DefaultBlockSize)
	require.NoError(t, vb.WriteAt(0, randBytes(t, int(n))))
	require.NoError(t, vb.Flush())
	require.NoError(t, vb.WriteWALToChunk(true))
	require.NoError(t, vb.EnableReadCache(filepath.Join(t.TempDir(), "rc"), 64<<20))
	vb.readCache.statfs = func(string) (uint64, uint64, error) { return 900 << 30, 1000 << 30, nil }
	require.Eventually(t, vb.readCache.ready.Load, 5*time.Second, time.Millisecond)
	t.Cleanup(func() { vb.readCache.close() })

	compare := func() {
		cache := vb.readCache
		vb.readCache = nil
		want, err := vb.ReadAt(0, n)
		vb.readCache = cache
		require.NoError(t, err)
		for range 3 {
			got, err := vb.ReadAt(0, n)
			require.NoError(t, err)
			require.Equal(t, want, got)
			require.Eventually(t, func() bool {
				cache.mu.Lock()
				defer cache.mu.Unlock()
				return len(cache.filling) == 0
			}, 5*time.Second, time.Millisecond)
		}
	}
	compare()
	require.Positive(t, vb.readCache.hits.Load())
	for _, at := range []uint64{3, 17, 40} {
		require.NoError(t, vb.WriteAt(at*uint64(DefaultBlockSize), randBytes(t, 5*DefaultBlockSize)))
		require.NoError(t, vb.Flush())
		require.NoError(t, vb.WriteWALToChunk(true))
		compare()
	}
}

// TestReadCacheCloneReopenAndReplacedSource reopens a clone engine with its
// kept cache, then replaces the inherited epoch-zero source object under its
// key: reads give the live map's data or the existing error, never other data.
func TestReadCacheCloneReopenAndReplacedSource(t *testing.T) {
	ctx := context.Background()
	mv := newMapVolume(t, volumeSize, testKey(t, 0x42))
	src, _ := mv.create(t, 5)
	legacyBytes := randomBlockData(2)
	writeDrain(t, src, 0, legacyBytes)
	otherBytes := randomBlockData(2)
	writeDrain(t, src, 8, otherBytes)
	_, err := src.CreateSnapshot("snap")
	require.NoError(t, err)

	cloneName := "clone-rc-reopen"
	cache := filepath.Join(t.TempDir(), "rc")
	openClone := func(fromSnapshot bool) *VB {
		c, err := New(&VB{
			VolumeName: cloneName, VolumeSize: src.VolumeSize, BaseDir: src.BaseDir, WALSyncInterval: -1,
			Cache: Cache{Config: CacheConfig{Size: 0}}, MasterKey: mv.key, EncryptionEnabled: true,
		}, src.Backend.GetBackendType(), cloneBackendConfigFor(src, cloneName))
		require.NoError(t, err)
		if fromSnapshot {
			openCloneBackend(t, c)
			require.NoError(t, c.OpenFromSnapshot("snap"))
		} else {
			require.NoError(t, c.Backend.Init())
			require.NoError(t, c.LoadState())
			require.NoError(t, c.LoadLiveCheckpoint())
			require.NoError(t, c.RecoverLocalWALs())
			openMapWALs(t, c)
		}
		require.NoError(t, c.EnableReadCache(cache, 64<<20))
		c.readCache.statfs = func(string) (uint64, uint64, error) { return 900 << 30, 1000 << 30, nil }
		require.Eventually(t, c.readCache.ready.Load, 5*time.Second, time.Millisecond)
		return c
	}
	settle := func(c *VB) {
		require.Eventually(t, func() bool {
			c.readCache.mu.Lock()
			defer c.readCache.mu.Unlock()
			return len(c.readCache.filling) == 0
		}, 5*time.Second, time.Millisecond)
	}

	clone := openClone(true)
	ownBytes := randomBlockData(1)
	require.NoError(t, clone.Write(4, ownBytes))
	require.NoError(t, clone.DrainToBackendCtx(ctx))
	for range 3 {
		require.Equal(t, legacyBytes, readBlocks(t, clone, 0, 2))
		require.Equal(t, ownBytes, readBlocks(t, clone, 4, 1))
		settle(clone)
	}
	require.Positive(t, clone.readCache.hits.Load())
	clone.readCache.close()
	require.NoError(t, clone.SaveState())
	require.NoError(t, clone.SaveLiveCheckpoint())
	clone.Detach()

	reopened := openClone(false)
	t.Cleanup(func() { reopened.readCache.close() })
	require.Equal(t, legacyBytes, readBlocks(t, reopened, 0, 2))
	require.Equal(t, ownBytes, readBlocks(t, reopened, 4, 1))
	require.Positive(t, reopened.readCache.hits.Load(), "the kept cache serves the reopened clone")

	// Replace the inherited source object under its key with the other chunk.
	src.BlocksToObject.mu.RLock()
	first, ok1 := src.BlocksToObject.lookup.find(0)
	second, ok2 := src.BlocksToObject.lookup.find(8)
	src.BlocksToObject.mu.RUnlock()
	require.True(t, ok1 && ok2)
	require.Zero(t, first.ChunkEpoch, "the source chunk uses an epoch-zero key")
	path := func(id uint64) string {
		return filepath.Join(mv.root, types.GetFilePath(types.FileTypeChunk, id, src.VolumeName))
	}
	b, err := os.ReadFile(path(second.ObjectID))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path(first.ObjectID), b, 0o600))

	got, err := reopened.ReadAt(0, 2*uint64(reopened.BlockSize))
	require.NoError(t, err, "the retained units still authenticate for the live map")
	require.Equal(t, legacyBytes, got)
	reopened.readCache.drop(first.chunkRef().Key(src.VolumeName), 0, 1<<20)
	for range 3 {
		got, err := reopened.ReadAt(0, 2*uint64(reopened.BlockSize))
		if err == nil {
			require.Equal(t, legacyBytes, got, "never other data")
		} else {
			require.ErrorIs(t, err, ErrIntegrity)
		}
		settle(reopened)
	}
}

// TestReadCacheFailedUnlinkKeepsTheFillOut fills a cache at its cap whose
// oldest unit cannot be removed: the new unit is not written.
func TestReadCacheFailedUnlinkKeepsTheFillOut(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	c := newTestReadCache(t, 2*readCacheUnit)
	startReady(t, c)
	obj := randBytes(t, readCacheUnit)
	fillAll(t, c, "a", obj, 0, readCacheUnit)
	fillAll(t, c, "b", obj, 0, readCacheUnit)
	c.mu.Lock()
	var dirs []string
	for _, e := range c.ents {
		dirs = append(dirs, filepath.Join(c.dir, filepath.Dir(e.path)))
	}
	c.mu.Unlock()
	for _, d := range dirs {
		require.NoError(t, os.Chmod(d, 0o500))
		t.Cleanup(func() { _ = os.Chmod(d, 0o700) })
	}
	fillAll(t, c, "c", obj, 0, readCacheUnit)
	_, ok := c.read("c", 0, 10)
	require.False(t, ok, "no room while the evicted file is still on disk")
	require.LessOrEqual(t, dirBytes(t, c.dir), c.capBytes)

	// Close leaves the failed unlinks charged and does not retry them: the
	// debts are the same objects after close, so no removal was attempted.
	c.mu.Lock()
	before := slices.Clone(c.debts)
	c.mu.Unlock()
	require.NotEmpty(t, before)
	var removals atomic.Int64
	c.removeFn = func(string) { removals.Add(1) }
	begin := time.Now()
	c.close()
	require.Less(t, time.Since(begin), time.Second)
	require.Zero(t, removals.Load(), "close must not retry a failed unlink")
	c.mu.Lock()
	require.Equal(t, before, c.debts)
	c.mu.Unlock()
	require.GreaterOrEqual(t, ReadCacheUsageBytes(c.dir), dirBytes(t, c.dir))
}

// TestCloseWithUnlinkDebtReachesTheFlush closes a volume whose read cache has
// failed unlinks pending: close makes no unlink attempt, the final flush and
// drain complete, and the write reads back after a reopen.
func TestCloseWithUnlinkDebtReachesTheFlush(t *testing.T) {
	root := t.TempDir()
	const vol = "vol-rc-close-debt"
	vb, backendConfig := newCloseCtxTestVB(t, root, vol)
	c, err := newReadCache(filepath.Join(t.TempDir(), "rc"), 64<<20)
	require.NoError(t, err)
	c.statfs = func(string) (uint64, uint64, error) { return 900 << 30, 1000 << 30, nil }
	c.start()
	require.Eventually(t, c.ready.Load, 5*time.Second, time.Millisecond)
	c.debts = []unlinkDebt{{path: "ab/6b23302d-262144", size: readCacheUnit}, {path: "cd/6b23312d-262144", size: readCacheUnit}}
	var removals atomic.Int64
	c.removeFn = func(string) { removals.Add(1) }
	vb.readCache = c

	want := bytes.Repeat([]byte{0x5A}, int(vb.BlockSize))
	require.NoError(t, vb.WriteAt(0, bytes.Clone(want)))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, vb.CloseCtx(ctx))
	require.Zero(t, removals.Load(), "close must not retry the failed unlinks")

	reopened, err := New(&VB{
		VolumeName: vol, VolumeSize: 64 * 1024 * 1024, BaseDir: vb.BaseDir, WALSyncInterval: -1,
		Cache: Cache{Config: CacheConfig{Size: 0}},
	}, FileBackend, backendConfig)
	require.NoError(t, err)
	require.NoError(t, reopened.Backend.Init())
	require.NoError(t, reopened.LoadState())
	require.NoError(t, reopened.LoadLiveCheckpoint())
	require.NoError(t, reopened.RecoverLocalWALs())
	openWALsForReadTest(t, reopened)
	got, err := reopened.ReadAt(0, uint64(vb.BlockSize))
	require.NoError(t, err)
	require.Equal(t, want, got, "the flush before close reached the backend")
}

// TestReadCacheCloseKeepsTheMarkWhenTheRebuildDidNotFinish cancels a rebuild
// before it indexes anything: close must not lower the usage mark to zero.
func TestReadCacheCloseKeepsTheMarkWhenTheRebuildDidNotFinish(t *testing.T) {
	c := newTestReadCache(t, 64<<20)
	require.NoError(t, writeUsageFile(c, 3<<30))
	c.rebuildFn = func() {} // returns at once; the rebuild then sees the cancel
	c.cancel()
	c.start()
	require.Eventually(t, func() bool { return c.ctx.Err() != nil }, time.Second, time.Millisecond)
	c.close()
	require.Equal(t, int64(3<<30), ReadCacheUsageBytes(c.dir))
}

// TestReadCacheCloseBoundsTheMarkWrite holds the usage write past the close
// budget: close returns and leaves the earlier mark.
func TestReadCacheCloseBoundsTheMarkWrite(t *testing.T) {
	c := newTestReadCache(t, 64<<20)
	startReady(t, c)
	require.NoError(t, writeUsageFile(c, 3<<30))
	c.markMu.Lock() // the write cannot start until this is released
	t.Cleanup(func() {
		// Let the held write finish before the directory is removed.
		c.markMu.Unlock()
		require.Eventually(t, func() bool {
			c.markMu.Lock()
			defer c.markMu.Unlock()
			return c.mark == 0
		}, 5*time.Second, time.Millisecond)
	})
	begin := time.Now()
	report := c.close()
	require.Less(t, time.Since(begin), readCacheCloseWait+time.Second)
	require.Contains(t, report, "finished=false")
	require.Equal(t, int64(3<<30), ReadCacheUsageBytes(c.dir))
}

// TestReadCacheFailedTempCleanupStaysCharged fails a unit write and the
// removal of its temporary file: the bytes stay charged as a debt.
func TestReadCacheFailedTempCleanupStaysCharged(t *testing.T) {
	c := newTestReadCache(t, 64<<20)
	startReady(t, c)
	ukey := "k#0"
	final := unitPath(ukey, readCacheUnit)
	// A non-empty directory at the temporary name: the open for write fails, and so does the remove.
	require.NoError(t, os.MkdirAll(filepath.Join(c.dir, final+".tmp"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(c.dir, final+".tmp", "x"), nil, 0o600))
	require.Error(t, c.put(ukey, make([]byte, readCacheUnit)))
	c.mu.Lock()
	defer c.mu.Unlock()
	require.Equal(t, padded(readCacheUnit), c.used)
	require.Len(t, c.debts, 1)
}

// TestReadCacheRebuildChargesPartialUnitsItCannotRemove leaves a partial unit
// that cannot be removed: the rebuild charges it as a debt.
func TestReadCacheRebuildChargesPartialUnitsItCannotRemove(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	c := newTestReadCache(t, 64<<20)
	sub := filepath.Join(c.dir, "ab")
	require.NoError(t, os.MkdirAll(sub, 0o700))
	name := hex.EncodeToString([]byte("k#0")) + "-262144.tmp"
	require.NoError(t, os.WriteFile(filepath.Join(sub, name), make([]byte, readCacheUnit), 0o600))
	require.NoError(t, os.Chmod(sub, 0o500))
	t.Cleanup(func() { _ = os.Chmod(sub, 0o700) })
	startReady(t, c)
	c.mu.Lock()
	defer c.mu.Unlock()
	require.Equal(t, padded(readCacheUnit), c.used)
	require.Len(t, c.debts, 1)
}

// TestReadCacheCloseAfterTimeoutDoesNotWaitForTheIndexLock holds the index
// lock past the close budget: close still returns.
func TestReadCacheCloseAfterTimeoutDoesNotWaitForTheIndexLock(t *testing.T) {
	c := newTestReadCache(t, 64<<20)
	block := make(chan struct{})
	c.rebuildFn = func() { <-block }
	c.start()
	c.mu.Lock()
	t.Cleanup(func() { c.mu.Unlock(); close(block) })
	begin := time.Now()
	report := c.close()
	require.Less(t, time.Since(begin), readCacheCloseWait+time.Second)
	require.Contains(t, report, "finished=false")
}

// TestReadCacheRebuildStaysOffWhenADirectoryCannotBeRead makes one hash
// directory unreadable: the cache stays off and keeps the earlier mark.
func TestReadCacheRebuildStaysOffWhenADirectoryCannotBeRead(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	c := newTestReadCache(t, 64<<20)
	require.NoError(t, writeUsageFile(c, 3<<30))
	sub := filepath.Join(c.dir, "ab")
	require.NoError(t, os.MkdirAll(sub, 0o700))
	require.NoError(t, os.Chmod(sub, 0))
	t.Cleanup(func() { _ = os.Chmod(sub, 0o700) })
	c.start()
	require.Never(t, c.ready.Load, 200*time.Millisecond, 10*time.Millisecond)
	c.close()
	require.Equal(t, int64(3<<30), ReadCacheUsageBytes(c.dir))
}

// TestReadCacheTruncatedUnitIsDroppedAndRefilled truncates a cached unit: the
// read misses, the unit leaves the index, and the next misses refill it.
func TestReadCacheTruncatedUnitIsDroppedAndRefilled(t *testing.T) {
	c := newTestReadCache(t, 64<<20)
	startReady(t, c)
	obj := randBytes(t, readCacheUnit)
	fillAll(t, c, "k", obj, 0, readCacheUnit)
	c.mu.Lock()
	path := filepath.Join(c.dir, c.ents["k#0"].path)
	c.mu.Unlock()
	require.NoError(t, os.Truncate(path, 4096))
	_, ok := c.read("k", 8192, 100)
	require.False(t, ok)
	c.mu.Lock()
	_, indexed := c.ents["k#0"]
	c.mu.Unlock()
	require.False(t, indexed)
	fillAll(t, c, "k", obj, 0, readCacheUnit)
	got, ok := c.read("k", 8192, 100)
	require.True(t, ok)
	require.Equal(t, obj[8192:8292], got)
}
