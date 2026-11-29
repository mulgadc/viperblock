package viperblock

import (
	"bytes"
	"path/filepath"
	"sync"
	"syscall"
	"testing"

	"github.com/mulgadc/viperblock/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dirSyncs records each directory the WAL syncs.
type dirSyncs struct {
	mu   sync.Mutex
	dirs []string
	err  error
}

func recordDirSyncs(wal *WAL) *dirSyncs {
	d := &dirSyncs{}
	wal.syncDir = func(dir string) error {
		d.mu.Lock()
		defer d.mu.Unlock()
		d.dirs = append(d.dirs, dir)
		return d.err
	}
	return d
}

func (d *dirSyncs) list() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.dirs...)
}

func chunkWALPath(vb *VB, num uint64) string {
	return filepath.Join(vb.WAL.BaseDir, types.GetFilePath(types.FileTypeWALChunk, num, vb.GetVolume()))
}

// A rotation syncs the WAL directory after it creates the next generation, so
// records that a later Flush acknowledges in that file survive a power loss.
func TestRotationSyncsTheWALDirectory(t *testing.T) {
	vb, _ := newEnospcTestVB(t)
	syncs := recordDirSyncs(&vb.WAL)

	next := chunkWALPath(vb, vb.WAL.WallNum.Load()+1)
	require.NoError(t, vb.WriteAt(0, bytes.Repeat([]byte{0x31}, int(vb.BlockSize))))
	require.NoError(t, vb.WriteWALToChunk(true))

	require.FileExists(t, next)
	assert.Contains(t, syncs.list(), filepath.Dir(next))
}

// Opening a WAL in a directory that does not exist yet syncs the directory and
// each parent, so the new directory entries are durable too.
func TestOpenWALSyncsANewDirectoryAndItsParents(t *testing.T) {
	vb, _ := newEnospcTestVB(t)
	wal := &WAL{BaseDir: t.TempDir(), WALMagic: vb.WAL.WALMagic}
	syncs := recordDirSyncs(wal)

	path := filepath.Join(wal.BaseDir, "a", "b", "wal.bin")
	require.NoError(t, vb.OpenWAL(wal, path))
	t.Cleanup(func() {
		for _, f := range wal.DB {
			_ = f.Close()
		}
	})

	got := syncs.list()
	for _, dir := range []string{filepath.Join(wal.BaseDir, "a", "b"), filepath.Join(wal.BaseDir, "a"), wal.BaseDir} {
		assert.Contains(t, got, dir)
	}
}

// A failed directory sync fails the rotation and leaves the current generation
// active, with no orphan file for the next one. A later rotation succeeds.
func TestRotationFailsWhenTheWALDirectorySyncFails(t *testing.T) {
	vb, _ := newEnospcTestVB(t)
	syncs := recordDirSyncs(&vb.WAL)
	syncs.err = syscall.EIO

	num := vb.WAL.WallNum.Load()
	active := vb.WAL.DB[len(vb.WAL.DB)-1]
	next := chunkWALPath(vb, num+1)
	payload := bytes.Repeat([]byte{0x47}, int(vb.BlockSize))
	require.NoError(t, vb.WriteAt(0, payload))

	err := vb.WriteWALToChunk(true)
	require.ErrorIs(t, err, syscall.EIO)
	assert.Equal(t, num, vb.WAL.WallNum.Load(), "the generation must not advance")
	assert.Same(t, active, vb.WAL.DB[len(vb.WAL.DB)-1], "the current file must stay active")
	assert.NoFileExists(t, next, "the failed rotation must remove the file it created")

	syncs.mu.Lock()
	syncs.err = nil
	syncs.mu.Unlock()
	require.NoError(t, vb.WriteWALToChunk(true))
	assert.Equal(t, num+1, vb.WAL.WallNum.Load())
	got, err := vb.ReadAt(0, uint64(len(payload)))
	require.NoError(t, err)
	assert.True(t, bytes.Equal(payload, got), "block 0 after the retried rotation")
}
