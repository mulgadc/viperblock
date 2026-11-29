package viperblock

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/mulgadc/viperblock/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// syncLog records, in order, each file ("file:<path>") and directory
// ("dir:<path>") sync of a WAL. failDir, if set, fails a directory sync.
type syncLog struct {
	mu      sync.Mutex
	events  []string
	headers map[string]int64
	failDir func(dir string) error
}

func recordSyncs(wal *WAL) *syncLog {
	l := &syncLog{headers: map[string]int64{}}
	wal.syncFile = func(f *os.File) error {
		l.mu.Lock()
		l.events = append(l.events, "file:"+f.Name())
		l.mu.Unlock()
		return f.Sync()
	}
	wal.syncDir = func(dir string) error {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.events = append(l.events, "dir:"+dir)
		entries, _ := os.ReadDir(dir)
		for _, e := range entries {
			if info, err := e.Info(); err == nil && !e.IsDir() {
				l.headers[filepath.Join(dir, e.Name())] = info.Size()
			}
		}
		if l.failDir != nil {
			return l.failDir(dir)
		}
		return nil
	}
	return l
}

func (l *syncLog) list() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

func indexOf(events []string, want string) int {
	for i, e := range events {
		if e == want {
			return i
		}
	}
	return -1
}

func chunkWALPath(vb *VB, num uint64) string {
	return filepath.Join(vb.WAL.BaseDir, types.GetFilePath(types.FileTypeWALChunk, num, vb.GetVolume()))
}

// A rotation syncs the next generation's file, then its directory, so a name
// that survives a power loss always has a durable header.
func TestRotationSyncsTheNewFileThenItsDirectory(t *testing.T) {
	vb, _ := newEnospcTestVB(t)
	syncs := recordSyncs(&vb.WAL)

	next := chunkWALPath(vb, vb.WAL.WallNum.Load()+1)
	require.NoError(t, vb.WriteAt(0, bytes.Repeat([]byte{0x31}, int(vb.BlockSize))))
	require.NoError(t, vb.WriteWALToChunk(true))

	events := syncs.list()
	fileAt := indexOf(events, "file:"+next)
	dirAt := indexOf(events, "dir:"+filepath.Dir(next))
	require.GreaterOrEqual(t, fileAt, 0, "the new file was not synced: %v", events)
	require.Greater(t, dirAt, fileAt, "the directory must be synced after the file: %v", events)
	syncs.mu.Lock()
	size := syncs.headers[next]
	syncs.mu.Unlock()
	assert.Equal(t, int64(vb.WALHeaderSize()), size, "the full header must exist at the directory sync")
	for _, e := range events {
		assert.False(t, strings.HasPrefix(e, "dir:") && e != "dir:"+filepath.Dir(next), "rotation synced an ancestor: %s", e)
	}
}

// Opening a WAL in a directory that does not exist yet syncs the new file,
// then its directory, and every ancestor of that directory.
func TestOpenWALSyncsANewDirectoryAndItsParents(t *testing.T) {
	vb, _ := newEnospcTestVB(t)
	base := t.TempDir()
	wal := &WAL{BaseDir: base, WALMagic: vb.WAL.WALMagic}
	syncs := recordSyncs(wal)

	path := filepath.Join(base, "a", "b", "wal.bin")
	require.NoError(t, vb.OpenWAL(wal, path))
	t.Cleanup(func() {
		for _, f := range wal.DB {
			_ = f.Close()
		}
	})

	events := syncs.list()
	for dir := filepath.Join(base, "a"); ; dir = filepath.Dir(dir) {
		assert.Contains(t, events, "dir:"+dir)
		if filepath.Dir(dir) == dir {
			break
		}
	}
	fileAt := indexOf(events, "file:"+path)
	require.GreaterOrEqual(t, fileAt, 0, "the new file was not synced: %v", events)
	assert.Contains(t, events[fileAt+1:], "dir:"+filepath.Dir(path), "the directory must be synced after the file")
}

// A WAL base reached through a symlink has two chains: the link's ancestors
// keep the base reachable, and the target's ancestors hold the file.
func TestOpenWALThroughASymlinkSyncsBothChains(t *testing.T) {
	vb, _ := newEnospcTestVB(t)
	root := t.TempDir()
	target := filepath.Join(root, "real", "wal")
	require.NoError(t, os.MkdirAll(target, 0o750))
	linkParent := filepath.Join(root, "links")
	require.NoError(t, os.MkdirAll(linkParent, 0o750))
	link := filepath.Join(linkParent, "wal")
	require.NoError(t, os.Symlink(target, link))

	wal := &WAL{BaseDir: link, WALMagic: vb.WAL.WALMagic}
	syncs := recordSyncs(wal)
	require.NoError(t, vb.OpenWAL(wal, filepath.Join(link, "wal.bin")))
	t.Cleanup(func() {
		for _, f := range wal.DB {
			_ = f.Close()
		}
	})

	events := syncs.list()
	assert.Contains(t, events, "dir:"+linkParent, "the link's parent")
	assert.Contains(t, events, "dir:"+filepath.Join(root, "real"), "the target's parent")
}

// A failed sync of the new directory entry fails the rotation and leaves the
// current generation active, with no file for the next one.
func TestRotationFailsWhenTheNewDirectoryEntrySyncFails(t *testing.T) {
	vb, _ := newEnospcTestVB(t)
	num := vb.WAL.WallNum.Load()
	active := vb.WAL.DB[len(vb.WAL.DB)-1]
	next := chunkWALPath(vb, num+1)
	syncs := recordSyncs(&vb.WAL)
	failed := false
	syncs.failDir = func(dir string) error {
		if _, err := os.Stat(next); err == nil && dir == filepath.Dir(next) {
			failed = true
			return syscall.EIO
		}
		return nil
	}
	payload := bytes.Repeat([]byte{0x47}, int(vb.BlockSize))
	require.NoError(t, vb.WriteAt(0, payload))

	err := vb.WriteWALToChunk(true)
	require.True(t, failed, "the directory sync after the create was not reached")
	require.ErrorIs(t, err, syscall.EIO)
	assert.Equal(t, num, vb.WAL.WallNum.Load(), "the generation must not advance")
	assert.Same(t, active, vb.WAL.DB[len(vb.WAL.DB)-1], "the current file must stay active")
	assert.NoFileExists(t, next, "the failed rotation must remove the file it created")

	syncs.mu.Lock()
	syncs.failDir = nil
	syncs.mu.Unlock()
	require.NoError(t, vb.WriteWALToChunk(true))
	assert.Equal(t, num+1, vb.WAL.WallNum.Load())
	got, err := vb.ReadAt(0, uint64(len(payload)))
	require.NoError(t, err)
	assert.True(t, bytes.Equal(payload, got), "block 0 after the retried rotation")
}

// A failed directory sync on the first open removes a file the open created,
// so a retry succeeds. A file that existed before is not this attempt's to
// remove: it keeps its header and a direct retry is refused, as for any WAL
// file with content; recovery handles it on the next start.
func TestOpenWALAfterADirectorySyncFailure(t *testing.T) {
	for _, preexisting := range []bool{false, true} {
		t.Run(map[bool]string{false: "created", true: "preexisting-empty"}[preexisting], func(t *testing.T) {
			vb, _ := newEnospcTestVB(t)
			base := t.TempDir()
			wal := &WAL{BaseDir: base, WALMagic: vb.WAL.WALMagic}
			path := filepath.Join(base, "wal.bin")
			if preexisting {
				require.NoError(t, os.WriteFile(path, nil, 0o600))
			}
			syncs := recordSyncs(wal)
			syncs.failDir = func(dir string) error {
				if info, err := os.Stat(path); err == nil && info.Size() > 0 && dir == base {
					return syscall.EIO
				}
				return nil
			}

			require.ErrorIs(t, vb.OpenWAL(wal, path), syscall.EIO)
			assert.Empty(t, wal.DB)
			syncs.mu.Lock()
			syncs.failDir = nil
			syncs.mu.Unlock()
			if preexisting {
				info, err := os.Stat(path)
				require.NoError(t, err)
				assert.Equal(t, int64(vb.WALHeaderSize()), info.Size(), "a file that existed before the open keeps its header")
				require.ErrorIs(t, vb.OpenWAL(wal, path), ErrWALAlreadyOpen)
				return
			}
			assert.NoFileExists(t, path, "a file the failed open created must be removed")
			require.NoError(t, vb.OpenWAL(wal, path))
			t.Cleanup(func() {
				for _, f := range wal.DB {
					_ = f.Close()
				}
			})
			require.Len(t, wal.DB, 1)
		})
	}
}

// The block-to-object WAL is never synced by a guest flush, so its open
// syncs no directory.
func TestBlockToObjectWALOpenSyncsNoDirectory(t *testing.T) {
	vb, _ := newEnospcTestVB(t)
	wal := &WAL{BaseDir: t.TempDir(), WALMagic: vb.BlockToObjectWAL.WALMagic}
	syncs := recordSyncs(wal)
	require.NoError(t, vb.OpenWAL(wal, filepath.Join(wal.BaseDir, "blocks.bin")))
	t.Cleanup(func() {
		for _, f := range wal.DB {
			_ = f.Close()
		}
	})
	assert.Empty(t, syncs.list())
}

// A crash after a rotation and before any flush into the new generation
// leaves a header-only file; recovery accepts it and keeps every flushed block.
func TestRecoveryAcceptsAGenerationCrashedBeforeItsFirstFlush(t *testing.T) {
	vb := openEncryptedVBInDir(t, t.TempDir(), "crash-before-first-flush", nil)
	vb.StopChunkUploader()
	t.Cleanup(func() { vb.StopWALSyncer() })

	payload := bytes.Repeat([]byte{0x5a}, int(vb.BlockSize))
	require.NoError(t, vb.WriteAt(0, payload))
	require.NoError(t, vb.Flush())
	next := chunkWALPath(vb, vb.WAL.WallNum.Load()+1)
	require.NoError(t, vb.WriteWALToChunk(true))
	info, err := os.Stat(next)
	require.NoError(t, err)
	require.Equal(t, int64(vb.WALHeaderSize()), info.Size(), "the new generation must hold only its header")

	reopened := reopenAfterCrash(t, vb)
	got, err := reopened.ReadAt(0, uint64(len(payload)))
	require.NoError(t, err)
	assert.True(t, bytes.Equal(payload, got), "block 0 after the crash")
}
