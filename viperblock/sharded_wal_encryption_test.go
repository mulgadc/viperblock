package viperblock

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mulgadc/bluebottle/pkg/masterkey"
	"github.com/mulgadc/viperblock/types"
	"github.com/mulgadc/viperblock/viperblock/backends/file"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// shardEnv is one volume on a file backend that tests open, "crash" by
// closing its files without a drain, and reopen the way the plugin does.
type shardEnv struct {
	root string
	name string
	key  *masterkey.Key
}

var sentinel = []byte("SHARDED-WAL-PLAINTEXT-SENTINEL--")

func sentinelBlock(n byte) []byte {
	b := bytes.Repeat(sentinel, int(DefaultBlockSize)/len(sentinel))
	b[0] = n
	return b
}

func newShardEnv(t *testing.T, key *masterkey.Key) (*shardEnv, *VB) {
	t.Helper()
	e := &shardEnv{root: t.TempDir(), name: "vol-shardenc", key: key}
	vb := e.newVB(t, false)
	vb.BlockSize = DefaultBlockSize
	vb.ObjBlockSize = 16 * DefaultBlockSize
	require.NoError(t, vb.SaveState())
	e.openWALs(t, vb, true)
	return e, vb
}

func (e *shardEnv) newVB(t *testing.T, sharded bool) *VB {
	t.Helper()
	vb, err := New(&VB{
		VolumeName:        e.name,
		VolumeSize:        64 << 20,
		BaseDir:           filepath.Join(e.root, "viperblock"),
		MasterKey:         e.key,
		EncryptionEnabled: e.key != nil,
		WALSyncInterval:   -1,
		UseShardedWAL:     sharded,
		Cache:             Cache{Config: CacheConfig{Size: 0}},
	}, FileBackend, file.FileConfig{VolumeName: e.name, VolumeSize: 64 << 20, BaseDir: e.root})
	require.NoError(t, err)
	require.NoError(t, vb.Backend.Init())
	return vb
}

func (e *shardEnv) openWALs(t *testing.T, vb *VB, sharded bool) {
	t.Helper()
	vb.UseShardedWAL = sharded
	if sharded {
		vb.ShardedWAL = NewShardedWAL(vb.WAL.BaseDir, vb.WAL.WALMagic)
		vb.ShardedWAL.WallNum.Store(vb.WAL.WallNum.Load())
		require.NoError(t, vb.OpenShardedWAL())
	} else {
		require.NoError(t, vb.OpenWAL(&vb.WAL, filepath.Join(vb.WAL.BaseDir,
			types.GetFilePath(types.FileTypeWALChunk, vb.WAL.WallNum.Load(), vb.GetVolume()))))
	}
	require.NoError(t, vb.OpenWAL(&vb.BlockToObjectWAL, filepath.Join(vb.BlockToObjectWAL.BaseDir,
		types.GetFilePath(types.FileTypeWALBlock, vb.BlockToObjectWAL.WallNum.Load(), vb.GetVolume()))))
}

// reopen starts a fresh VB on the same files, as the plugin's Open does:
// load state, recover local WALs, advance the WAL number, open the WAL.
func (e *shardEnv) reopen(t *testing.T, sharded bool) *VB {
	t.Helper()
	vb := e.newVB(t, false)
	require.NoError(t, vb.LoadState())
	require.NoError(t, vb.LoadLiveCheckpoint())
	require.NoError(t, vb.RecoverLocalWALs())
	vb.WAL.WallNum.Add(1)
	e.openWALs(t, vb, sharded || vb.UseShardedWAL)
	return vb
}

// crash closes every open WAL file without a drain or a state write.
func crash(vb *VB) {
	if vb.ShardedWAL != nil {
		for _, s := range vb.ShardedWAL.Shards {
			s.mu.Lock()
			if s.DB != nil {
				_ = s.DB.Close()
				s.DB = nil
			}
			s.mu.Unlock()
		}
	}
	for _, w := range []*WAL{&vb.WAL, &vb.BlockToObjectWAL} {
		w.mu.Lock()
		for _, f := range w.DB {
			_ = f.Close()
		}
		w.DB = nil
		w.mu.Unlock()
	}
}

func writeBlock(t *testing.T, vb *VB, block uint64, data []byte) {
	t.Helper()
	require.NoError(t, vb.WriteAt(block*uint64(vb.BlockSize), data))
}

func requireBlock(t *testing.T, vb *VB, block uint64, want []byte) {
	t.Helper()
	got, err := vb.ReadAt(block*uint64(vb.BlockSize), uint64(len(want)))
	require.NoError(t, err, "block %d", block)
	require.True(t, bytes.Equal(want, got), "block %d content", block)
}

func keyCases(t *testing.T) map[string]*masterkey.Key {
	return map[string]*masterkey.Key{"plain": nil, "encrypted": testKey(t, 0x5a)}
}

// TestNew_HonoursUseShardedWAL: New keeps the caller's sharded WAL choice, on
// an encrypted volume too.
func TestNew_HonoursUseShardedWAL(t *testing.T) {
	for name, key := range keyCases(t) {
		t.Run(name, func(t *testing.T) {
			e := &shardEnv{root: t.TempDir(), name: "vol-new", key: key}
			vb := e.newVB(t, true)
			assert.True(t, vb.UseShardedWAL)
			assert.Equal(t, vb.WAL.WALMagic, vb.ShardedWAL.WALMagic)
		})
	}
}

// shortOnce makes the next shard append write half its record and fail.
func shortOnce(sw *ShardedWAL) *atomic.Bool {
	armed := &atomic.Bool{}
	armed.Store(true)
	sw.appendFile = func(f *os.File, b []byte) (int, error) {
		if armed.CompareAndSwap(true, false) {
			n, _ := f.Write(b[:len(b)/2])
			return n, io.ErrShortWrite
		}
		return f.Write(b)
	}
	return armed
}

// TestShardedWAL_ShortWriteRollsBack: a short shard append is truncated
// away, so the records after it in that shard, which Flush acknowledged,
// survive both a drain and a crash replay.
func TestShardedWAL_ShortWriteRollsBack(t *testing.T) {
	for name, key := range keyCases(t) {
		for _, path := range []string{"drain", "replay"} {
			t.Run(name+"/"+path, func(t *testing.T) {
				e, vb := newShardEnv(t, key)
				writeBlock(t, vb, 0, sentinelBlock(0))
				require.NoError(t, vb.Flush())

				shortOnce(vb.ShardedWAL)
				writeBlock(t, vb, 16, sentinelBlock(16)) // shard 0, as block 0
				require.Error(t, vb.Flush(), "the short append must fail the flush")
				require.NoError(t, vb.Flush(), "the retried record must land after the rollback")
				writeBlock(t, vb, 32, sentinelBlock(32))
				require.NoError(t, vb.Flush())

				if path == "drain" {
					require.NoError(t, vb.WriteShardedWALToChunk(true))
				} else {
					crash(vb)
					vb = e.reopen(t, true)
				}
				for _, b := range []uint64{0, 16, 32} {
					requireBlock(t, vb, b, sentinelBlock(byte(b)))
				}
			})
		}
	}
}

// TestShardedWAL_FailedRollbackFailsFlush: when the truncate after a short
// append fails too, the shard is poisoned and every later flush fails.
func TestShardedWAL_FailedRollbackFailsFlush(t *testing.T) {
	_, vb := newShardEnv(t, nil)
	shortOnce(vb.ShardedWAL)
	vb.ShardedWAL.truncateFile = func(*os.File, int64) error { return errors.New("injected truncate failure") }

	writeBlock(t, vb, 0, sentinelBlock(0))
	require.Error(t, vb.Flush())
	vb.ShardedWAL.truncateFile = nil
	require.Error(t, vb.Flush(), "a failed rollback must keep failing flushes")
	writeBlock(t, vb, 16, sentinelBlock(16))
	require.Error(t, vb.Flush(), "appends to the poisoned shard must fail")
}

// TestShardedWAL_RotationKeepsGenerationOnFailure: a rotation that cannot
// sync the old generation or complete the new one keeps the old generation
// installed, so every acknowledged write survives a retry, a drain and a
// crash.
func TestShardedWAL_RotationKeepsGenerationOnFailure(t *testing.T) {
	inject := map[string]func(sw *ShardedWAL, hdr int, armed *atomic.Bool){
		"sync": func(sw *ShardedWAL, _ int, armed *atomic.Bool) {
			sw.syncFile = func(f *os.File) error {
				if armed.Load() {
					return errors.New("injected sync failure")
				}
				return f.Sync()
			}
		},
		"open": func(sw *ShardedWAL, _ int, armed *atomic.Bool) {
			target := fmt.Sprintf("wal.%08d.shard_03.bin", sw.WallNum.Load()+1)
			sw.createFile = func(name string) (*os.File, error) {
				if armed.Load() && filepath.Base(name) == target {
					return nil, errors.New("injected open failure")
				}
				return os.OpenFile(name, os.O_CREATE|os.O_APPEND|os.O_RDWR, 0600)
			}
		},
		"header": func(sw *ShardedWAL, hdr int, armed *atomic.Bool) {
			sw.appendFile = func(f *os.File, b []byte) (int, error) {
				if armed.Load() && len(b) == hdr {
					return 0, errors.New("injected header write failure")
				}
				return f.Write(b)
			}
		},
	}
	for fault, arm := range inject {
		for name, key := range keyCases(t) {
			t.Run(fault+"/"+name, func(t *testing.T) {
				e, vb := newShardEnv(t, key)
				writeBlock(t, vb, 0, sentinelBlock(0))
				require.NoError(t, vb.Flush())

				armed := &atomic.Bool{}
				arm(vb.ShardedWAL, vb.WALHeaderSize(), armed)
				armed.Store(true)
				before := vb.ShardedWAL.WallNum.Load()
				require.Error(t, vb.WriteShardedWALToChunk(true), "rotation must report the fault")
				assert.Equal(t, before, vb.ShardedWAL.WallNum.Load(), "a failed rotation must not advance the generation")

				// A flush while the fault holds: a failing sync must fail it; the
				// other faults leave the old generation installed and syncable.
				writeBlock(t, vb, 1, sentinelBlock(1))
				if fault == "sync" {
					require.Error(t, vb.Flush(), "a flush must not succeed while its shard cannot sync")
				} else {
					require.NoError(t, vb.Flush(), "the old generation must still take writes")
				}
				armed.Store(false)
				require.NoError(t, vb.Flush())
				require.NoError(t, vb.WriteShardedWALToChunk(true), "the retry must drain")
				writeBlock(t, vb, 2, sentinelBlock(2))
				require.NoError(t, vb.Flush())

				for _, stop := range []string{"close", "crash"} {
					if stop == "close" {
						require.NoError(t, vb.Close(), "a clean close must keep every acknowledged block")
					} else {
						crash(vb)
					}
					vb = e.reopen(t, true)
					for b := range uint64(3) {
						requireBlock(t, vb, b, sentinelBlock(byte(b)))
					}
				}
			})
		}
	}
}

// TestShardedWAL_DirSyncCoversThePathToTheWALBase: every directory from a
// shard's own up to the WAL base, and the base's parent, is synced, on a WAL
// base apart from the volume's, and a retry after a failed ancestor sync
// syncs the whole path again.
func TestShardedWAL_DirSyncCoversThePathToTheWALBase(t *testing.T) {
	_, vb := newShardEnv(t, nil)
	existing := t.TempDir()
	walBase := filepath.Join(existing, "mnt", "wal-device", "wal")
	vb.ShardedWAL = NewShardedWAL(walBase, vb.WAL.WALMagic)
	var synced []string
	failAt := filepath.Clean(walBase)
	vb.ShardedWAL.syncDir = func(d string) error {
		synced = append(synced, d)
		if d == failAt {
			return errors.New("injected ancestor sync failure")
		}
		return nil
	}
	require.Error(t, vb.OpenShardedWAL(), "a failed ancestor sync must fail the open")

	failAt, synced = "", nil
	require.NoError(t, vb.OpenShardedWAL())
	chunks := filepath.Dir(filepath.Join(walBase, types.GetShardedWALPath(vb.GetVolume(), 0, 0)))
	for d := chunks; ; d = filepath.Dir(d) {
		assert.Contains(t, synced, d)
		if d == walBase {
			break
		}
	}
	assert.Contains(t, synced, filepath.Dir(walBase), "the WAL base's own entry must be synced")
	assert.Contains(t, synced, filepath.Join(existing, "mnt"), "every created ancestor's entry must be synced")
	assert.Contains(t, synced, existing, "the first existing directory above the created ones must be synced")
}

// TestShardedWAL_RotationRefusesALeftoverShardWithRecords: an empty or
// header-only shard left by an earlier attempt is replaced; one that holds
// records fails the rotation and keeps the current generation.
func TestShardedWAL_RotationRefusesALeftoverShardWithRecords(t *testing.T) {
	for _, records := range []bool{false, true} {
		t.Run(fmt.Sprintf("records=%v", records), func(t *testing.T) {
			e, vb := newShardEnv(t, nil)
			writeBlock(t, vb, 0, sentinelBlock(0))
			require.NoError(t, vb.Flush())

			next := vb.ShardedWAL.WallNum.Load() + 1
			leftover := filepath.Join(vb.ShardedWAL.BaseDir, types.GetShardedWALPath(vb.GetVolume(), next, 5))
			content := vb.WALHeader()
			if records {
				content = append(content, sentinelBlock(9)[:100]...)
			}
			require.NoError(t, os.WriteFile(leftover, content, 0o600))

			before := vb.ShardedWAL.WallNum.Load()
			err := vb.WriteShardedWALToChunk(true)
			if !records {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Equal(t, before, vb.ShardedWAL.WallNum.Load())
			writeBlock(t, vb, 1, sentinelBlock(1))
			require.NoError(t, vb.Flush(), "the current generation must still take writes")
			crash(vb)
			require.NoError(t, os.Remove(leftover))
			vb = e.reopen(t, true)
			requireBlock(t, vb, 0, sentinelBlock(0))
			requireBlock(t, vb, 1, sentinelBlock(1))
		})
	}
}

// TestShardedWAL_DirSyncFailureFailsRotation: a new generation's names must
// be durable before a flush can cover it.
func TestShardedWAL_DirSyncFailureFailsRotation(t *testing.T) {
	_, vb := newShardEnv(t, nil)
	writeBlock(t, vb, 0, sentinelBlock(0))
	require.NoError(t, vb.Flush())

	calls := 0
	vb.ShardedWAL.syncDir = func(string) error {
		calls++
		return errors.New("injected directory sync failure")
	}
	before := vb.ShardedWAL.WallNum.Load()
	require.Error(t, vb.WriteShardedWALToChunk(true))
	assert.Positive(t, calls, "rotation must sync the WAL directory")
	assert.Equal(t, before, vb.ShardedWAL.WallNum.Load())

	vb.ShardedWAL.WallNum.Add(1)
	err := vb.OpenShardedWAL()
	require.Error(t, err, "open must sync the WAL directory and report its failure")
}

// TestShardedWAL_RotationWaitsForTheFlushHandoff: rotation must not drain a
// generation between a flush's shard appends and its handoff of those blocks
// to PendingBackendWrites, or the blocks stay charged against backpressure.
func TestShardedWAL_RotationWaitsForTheFlushHandoff(t *testing.T) {
	_, vb := newShardEnv(t, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	var once atomic.Bool
	vb.beforeShardRetire = func() {
		if once.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
	}

	writeBlock(t, vb, 0, sentinelBlock(0))
	flushed := make(chan error, 1)
	go func() { flushed <- vb.Flush() }()
	<-entered

	rotated := make(chan error, 1)
	go func() { rotated <- vb.WriteShardedWALToChunk(true) }()
	select {
	case err := <-rotated:
		close(release)
		<-flushed
		t.Fatalf("rotation finished during a flush's handoff (err=%v)", err)
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	require.NoError(t, <-flushed)
	require.NoError(t, <-rotated)
	require.NoError(t, vb.WriteShardedWALToChunk(true))

	vb.PendingBackendWrites.mu.Lock()
	pending := len(vb.PendingBackendWrites.Blocks)
	vb.PendingBackendWrites.mu.Unlock()
	assert.Zero(t, pending, "no block may stay pending after its generation drained")
	assert.Zero(t, vb.pendingBytes.Load())
}

// TestEncryptedShardedWAL_NeverPersistedAndDowngrades: an encrypted volume
// never records the sharded WAL in its state, so a build that predates sealed
// shards opens it with the single-file WAL, replays the sealed shards, and
// writes no plaintext.
func TestEncryptedShardedWAL_NeverPersistedAndDowngrades(t *testing.T) {
	e, vb := newShardEnv(t, testKey(t, 0x5a))
	for b := range uint64(4) {
		writeBlock(t, vb, b, sentinelBlock(byte(b)))
	}
	require.NoError(t, vb.Flush())
	require.NoError(t, vb.SaveState())
	assertNoPlaintext(t, e.root)
	crash(vb)

	old := e.newVB(t, false)
	require.NoError(t, old.LoadState())
	assert.False(t, old.UseShardedWAL, "an encrypted volume must not persist the sharded WAL")

	vb = e.reopen(t, false)
	assert.False(t, vb.UseShardedWAL)
	writeBlock(t, vb, 4, sentinelBlock(4))
	require.NoError(t, vb.Flush())
	assertNoPlaintext(t, e.root)
	crash(vb)

	vb = e.reopen(t, false)
	for b := range uint64(5) {
		requireBlock(t, vb, b, sentinelBlock(byte(b)))
	}
}

func assertNoPlaintext(t *testing.T, root string) {
	t.Helper()
	require.NoError(t, filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		assert.False(t, bytes.Contains(raw, sentinel), "plaintext guest data in %s", path)
		return nil
	}))
}

// TestEncryptedShardedWAL_RoundTrip: sealed shard records drain into chunks
// that read back, and no file holds the plaintext.
func TestEncryptedShardedWAL_RoundTrip(t *testing.T) {
	e, vb := newShardEnv(t, testKey(t, 0x5a))
	for b := range uint64(40) {
		writeBlock(t, vb, b, sentinelBlock(byte(b)))
	}
	require.NoError(t, vb.Flush())
	assertNoPlaintext(t, e.root)
	require.NoError(t, vb.WriteShardedWALToChunk(true))
	for b := range uint64(40) {
		requireBlock(t, vb, b, sentinelBlock(byte(b)))
	}
	assertNoPlaintext(t, e.root)

	crash(vb)
	vb = e.reopen(t, true)
	for b := range uint64(40) {
		requireBlock(t, vb, b, sentinelBlock(byte(b)))
	}
}

// TestEncryptedShardedWAL_TamperFailsClosed: one flipped ciphertext byte in a
// shard fails the drain and the replay with ErrIntegrity, and the file stays.
func TestEncryptedShardedWAL_TamperFailsClosed(t *testing.T) {
	e, vb := newShardEnv(t, testKey(t, 0x5a))
	writeBlock(t, vb, 0, sentinelBlock(0))
	writeBlock(t, vb, 16, sentinelBlock(16))
	require.NoError(t, vb.Flush())

	path := filepath.Join(vb.ShardedWAL.BaseDir, types.GetShardedWALPath(vb.GetVolume(), vb.ShardedWAL.WallNum.Load(), 0))
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	raw[vb.WALHeaderSize()+40+int(vb.BlockSize)+24+10] ^= 0x01 // second record's ciphertext
	require.NoError(t, os.WriteFile(path, raw, 0o600))

	_, _, err = vb.readWALFileForRecovery(path)
	require.ErrorIs(t, err, ErrIntegrity)
	require.ErrorIs(t, vb.WriteShardedWALToChunk(true), ErrIntegrity)
	crash(vb)

	fresh := e.newVB(t, false)
	require.NoError(t, fresh.LoadState())
	require.NoError(t, fresh.LoadLiveCheckpoint())
	require.ErrorIs(t, fresh.RecoverLocalWALs(), ErrIntegrity)
	_, err = os.Stat(path)
	require.NoError(t, err, "a shard that fails integrity must be kept")
}

// TestEncryptedShardedWAL_NoncesUnique: concurrent writers through WriteAt
// spread over every shard never seal two records under one nonce.
func TestEncryptedShardedWAL_NoncesUnique(t *testing.T) {
	_, vb := newShardEnv(t, testKey(t, 0x5a))
	done := make(chan error, 16)
	for w := range 16 {
		go func() {
			var err error
			for i := range 32 {
				block := uint64(w*32 + i)
				if err = vb.WriteAt(block*uint64(vb.BlockSize), sentinelBlock(byte(block))); err != nil {
					break
				}
				if i%8 == 7 {
					if err = vb.Flush(); err != nil {
						break
					}
				}
			}
			done <- err
		}()
	}
	for range 16 {
		require.NoError(t, <-done)
	}
	require.NoError(t, vb.Flush())

	seen := map[[12]byte]string{}
	walNum := vb.ShardedWAL.WallNum.Load()
	for shard := range NumShards {
		path := filepath.Join(vb.ShardedWAL.BaseDir, types.GetShardedWALPath(vb.GetVolume(), walNum, shard))
		blocks, _, err := vb.readWALFileForRecovery(path)
		require.NoError(t, err)
		for _, b := range blocks {
			n := makeNonce(b.SeqNum, vb.VolumeUUID, DomainWAL)
			at := fmt.Sprintf("shard %d block %d", shard, b.Block)
			require.NotContains(t, seen, n, "nonce reused by %s and %s", seen[n], at)
			seen[n] = at
		}
	}
	require.Len(t, seen, 16*32)
}

// TestEncryptedShardedWAL_SwitchModes: live WAL data from one mode replays
// when the volume reopens in the other.
func TestEncryptedShardedWAL_SwitchModes(t *testing.T) {
	for _, from := range []bool{true, false} {
		t.Run(fmt.Sprintf("from_sharded=%v", from), func(t *testing.T) {
			e, vb := newShardEnv(t, testKey(t, 0x5a))
			if !from {
				crash(vb)
				vb = e.reopen(t, false)
			}
			for b := range uint64(20) {
				writeBlock(t, vb, b, sentinelBlock(byte(b)))
			}
			require.NoError(t, vb.Flush())
			crash(vb)

			vb = e.reopen(t, !from)
			assert.Equal(t, !from, vb.UseShardedWAL)
			writeBlock(t, vb, 20, sentinelBlock(20))
			require.NoError(t, vb.Flush())
			crash(vb)

			vb = e.reopen(t, from)
			for b := range uint64(21) {
				requireBlock(t, vb, b, sentinelBlock(byte(b)))
			}
		})
	}
}

// TestShardedWAL_FlushFailsWhenTheCoveringSyncFails: the plugin answers a guest
// FLUSH and a FUA write with Flush, so Flush must fail when the shard holding
// the write cannot be synced, and succeed once it can.
func TestShardedWAL_FlushFailsWhenTheCoveringSyncFails(t *testing.T) {
	for name, key := range keyCases(t) {
		t.Run(name, func(t *testing.T) {
			_, vb := newShardEnv(t, key)
			var fail atomic.Bool
			fail.Store(true)
			vb.ShardedWAL.syncFile = func(f *os.File) error {
				if fail.Load() {
					return errors.New("injected sync failure")
				}
				return f.Sync()
			}
			writeBlock(t, vb, 3, sentinelBlock(3))
			require.Error(t, vb.Flush())
			fail.Store(false)
			require.NoError(t, vb.Flush())
		})
	}
}

// TestEncryptedShardedWAL_PersistedTrueIsCleared: a sealed state that says
// ShardedWAL=true on an encrypted volume is ignored on load, and the next save
// writes false.
func TestEncryptedShardedWAL_PersistedTrueIsCleared(t *testing.T) {
	e, vb := newShardEnv(t, testKey(t, 0x5a))
	st, err := vb.ReadState()
	require.NoError(t, err)
	st.ShardedWAL = true
	st.StateSeqNum = vb.nextStateSeqNum.Add(1)
	js, err := json.Marshal(st)
	require.NoError(t, err)
	nonce := makeNonce(st.StateSeqNum, vb.VolumeUUID, DomainVBStateMeta)
	sealed := sealMeta(vb.aead, js, makeMetaAAD(vb.volumeNameHash, "vbstate", st.StateSeqNum), nonce)
	require.NoError(t, writeFileAtomic(filepath.Join(vb.BaseDir, types.GetFilePath(types.FileTypeConfig, 0, vb.GetVolume())), sealed, 0o600))
	require.NoError(t, vb.pushStateToBackend(t.Context(), sealed))
	crash(vb)

	old := e.newVB(t, false)
	require.NoError(t, old.LoadState())
	assert.False(t, old.UseShardedWAL, "a persisted sharded flag must not reach an encrypted volume")
	require.NoError(t, old.SaveState())

	st, err = old.ReadState()
	require.NoError(t, err)
	assert.False(t, st.ShardedWAL, "the next save must clear the flag")
}
