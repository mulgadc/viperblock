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
// ("dir:<path>") sync of a WAL, with what was on disk at that moment.
type syncLog struct {
	mu        sync.Mutex
	events    []string
	fileSizes []int64          // size of the synced file, per file event
	finalSeen []bool           // whether final existed, per file event
	dirSizes  map[string]int64 // size of final at its directory's sync
	final     string
	failDir   func(dir string) error
	onFile    func()
}

func recordSyncs(wal *WAL, final string) *syncLog {
	l := &syncLog{dirSizes: map[string]int64{}, final: final}
	wal.syncFile = func(f *os.File) error {
		l.mu.Lock()
		l.events = append(l.events, "file:"+f.Name())
		info, err := f.Stat()
		size := int64(-1)
		if err == nil {
			size = info.Size()
		}
		_, statErr := os.Lstat(l.final)
		l.fileSizes = append(l.fileSizes, size)
		l.finalSeen = append(l.finalSeen, statErr == nil)
		onFile := l.onFile
		l.mu.Unlock()
		if onFile != nil {
			onFile()
		}
		return f.Sync()
	}
	wal.syncDir = func(dir string) error {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.events = append(l.events, "dir:"+dir)
		if info, err := os.Stat(l.final); err == nil && dir == filepath.Dir(l.final) {
			l.dirSizes[dir] = info.Size()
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

func (l *syncLog) setFailDir(f func(string) error) {
	l.mu.Lock()
	l.failDir = f
	l.mu.Unlock()
}

func chunkWALPath(vb *VB, num uint64) string {
	return filepath.Join(vb.WAL.BaseDir, types.GetFilePath(types.FileTypeWALChunk, num, vb.GetVolume()))
}

func closeWALFiles(t *testing.T, wal *WAL) {
	t.Cleanup(func() {
		for _, f := range wal.DB {
			_ = f.Close()
		}
	})
}

func newDirSyncVB(t *testing.T) *VB {
	t.Helper()
	vb := openEncryptedVBInDir(t, t.TempDir(), "wal-dir-sync", nil)
	vb.StopChunkUploader()
	t.Cleanup(func() { vb.StopWALSyncer() })
	return vb
}

func stagedFiles(t *testing.T, walFile string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(filepath.Dir(walFile), walStagingDir))
	if os.IsNotExist(err) {
		return nil
	}
	require.NoError(t, err)
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// A rotation syncs the full header in a staged file before the final name
// exists, then syncs the WAL directory once the name is published.
func TestRotationPublishesASyncedHeaderThenSyncsTheDirectory(t *testing.T) {
	vb := newDirSyncVB(t)
	next := chunkWALPath(vb, vb.WAL.WallNum.Load()+1)
	syncs := recordSyncs(&vb.WAL, next)

	require.NoError(t, vb.WriteAt(0, bytes.Repeat([]byte{0x31}, int(vb.BlockSize))))
	require.NoError(t, vb.Flush())
	require.NoError(t, vb.WriteWALToChunk(true))

	events := syncs.list()
	fileAt := -1
	for i, e := range events {
		if strings.HasPrefix(e, "file:"+filepath.Join(filepath.Dir(next), walStagingDir)) {
			fileAt = i
		}
	}
	require.GreaterOrEqual(t, fileAt, 0, "the staged file was not synced: %v", events)
	syncs.mu.Lock()
	sizes, seen := syncs.fileSizes, syncs.finalSeen
	dirSize := syncs.dirSizes[filepath.Dir(next)]
	syncs.mu.Unlock()
	last := len(sizes) - 1
	assert.Equal(t, int64(vb.WALHeaderSize()), sizes[last], "the full header must be in the file when it is synced")
	assert.False(t, seen[last], "the final name must not exist before the header is synced")
	staging := filepath.Join(filepath.Dir(next), walStagingDir)
	require.Equal(t, []string{"dir:" + staging, "dir:" + filepath.Dir(next)}, events[fileAt+1:],
		"rotation syncs the staging directory after the unlink, then only the WAL directory")
	assert.Equal(t, int64(vb.WALHeaderSize()), dirSize, "the published file must hold its header at the directory sync")
	assert.Empty(t, stagedFiles(t, next))
}

// A volume's first open syncs every directory on the path to the WAL, for an
// absolute and for a relative path.
func TestOpenWALSyncsEveryDirectoryOnThePath(t *testing.T) {
	vb := newDirSyncVB(t)
	for _, relative := range []bool{false, true} {
		t.Run(map[bool]string{false: "absolute", true: "relative"}[relative], func(t *testing.T) {
			base, err := filepath.EvalSymlinks(t.TempDir())
			require.NoError(t, err)
			path := filepath.Join(base, "a", "b", "wal.bin")
			open := path
			if relative {
				t.Chdir(base)
				open = filepath.Join("a", "b", "wal.bin")
			}
			wal := &WAL{BaseDir: base, WALMagic: vb.WAL.WALMagic}
			syncs := recordSyncs(wal, path)
			require.NoError(t, vb.OpenWAL(wal, open))
			closeWALFiles(t, wal)

			events := syncs.list()
			require.True(t, strings.HasPrefix(events[0], "file:"), "the file is synced before any directory: %v", events)
			for dir := filepath.Join(base, "a", "b"); ; dir = filepath.Dir(dir) {
				assert.Contains(t, events, "dir:"+dir)
				if filepath.Dir(dir) == dir {
					break
				}
			}
		})
	}
}

// A WAL base reached through symlinks syncs the directory that holds each
// link and each real component, with ".." taken after a link is followed.
func TestOpenWALThroughSymlinksSyncsTheRealParents(t *testing.T) {
	vb := newDirSyncVB(t)
	root, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	mkdir := func(p ...string) {
		require.NoError(t, os.MkdirAll(filepath.Join(append([]string{root}, p...)...), 0o750))
	}
	mkdir("a")
	mkdir("b", "sub")
	mkdir("b", "data")
	require.NoError(t, os.Symlink(filepath.Join(root, "b", "sub"), filepath.Join(root, "a", "jump")))
	mkdir("real", "wal")
	mkdir("hop1")
	mkdir("hop2")
	require.NoError(t, os.Symlink(filepath.Join(root, "real", "wal"), filepath.Join(root, "hop2", "l2")))
	require.NoError(t, os.Symlink(filepath.Join(root, "hop2", "l2"), filepath.Join(root, "hop1", "l1")))

	// The kernel follows "jump" before "..", so the file lands in b/data, and
	// the directories synced are those on that path.
	dotdot := root + "/a/jump/../data"
	dwal := &WAL{BaseDir: dotdot, WALMagic: vb.WAL.WALMagic}
	dsyncs := recordSyncs(dwal, filepath.Join(root, "b", "data", "wal.bin"))
	require.NoError(t, vb.OpenWAL(dwal, dotdot+"/wal.bin"))
	closeWALFiles(t, dwal)
	assert.FileExists(t, filepath.Join(root, "b", "data", "wal.bin"))
	assert.NoFileExists(t, filepath.Join(root, "a", "data", "wal.bin"))
	devents := dsyncs.list()
	for _, d := range []string{filepath.Join(root, "a"), filepath.Join(root, "b"), filepath.Join(root, "b", "data")} {
		assert.Contains(t, devents, "dir:"+d)
	}
	assert.NotContains(t, devents, "dir:"+filepath.Join(root, "a", "data"))

	// Through OpenWAL, every ancestor of the file's real directory is synced,
	// and so is the directory that holds each link.
	base := filepath.Join(root, "hop1", "l1")
	wal := &WAL{BaseDir: base, WALMagic: vb.WAL.WALMagic}
	syncs := recordSyncs(wal, filepath.Join(base, "wal.bin"))
	require.NoError(t, vb.OpenWAL(wal, filepath.Join(base, "wal.bin")))
	closeWALFiles(t, wal)
	events := syncs.list()
	for _, d := range []string{filepath.Join(root, "hop1"), filepath.Join(root, "hop2")} {
		assert.Contains(t, events, "dir:"+d, "the directory holding a link")
	}
	for d := filepath.Join(root, "real", "wal"); ; d = filepath.Dir(d) {
		assert.Contains(t, events, "dir:"+d)
		if filepath.Dir(d) == d {
			break
		}
	}
}

// A failed sync of the published name fails the rotation, removes the name and
// keeps the current generation; a retried rotation succeeds, and the flushed
// block survives a restart.
func TestRotationFailsWhenTheNewDirectoryEntrySyncFails(t *testing.T) {
	vb := newDirSyncVB(t)
	num := vb.WAL.WallNum.Load()
	active := vb.WAL.DB[len(vb.WAL.DB)-1]
	next := chunkWALPath(vb, num+1)
	syncs := recordSyncs(&vb.WAL, next)
	failed := false
	syncs.setFailDir(func(dir string) error {
		if _, err := os.Stat(next); err == nil && dir == filepath.Dir(next) {
			failed = true
			return syscall.EIO
		}
		return nil
	})
	payload := bytes.Repeat([]byte{0x47}, int(vb.BlockSize))
	require.NoError(t, vb.WriteAt(0, payload))
	require.NoError(t, vb.Flush())

	err := vb.WriteWALToChunk(true)
	require.True(t, failed, "the directory sync after the link was not reached")
	require.ErrorIs(t, err, syscall.EIO)
	assert.Equal(t, num, vb.WAL.WallNum.Load(), "the generation must not advance")
	assert.Same(t, active, vb.WAL.DB[len(vb.WAL.DB)-1], "the current file must stay active")
	assert.NoFileExists(t, next, "the failed rotation must remove the name it published")
	assert.Empty(t, stagedFiles(t, next))

	syncs.setFailDir(nil)
	require.NoError(t, vb.WriteWALToChunk(true))
	assert.Equal(t, num+1, vb.WAL.WallNum.Load())

	reopened := reopenAfterCrash(t, vb)
	got, err := reopened.ReadAt(0, uint64(len(payload)))
	require.NoError(t, err)
	assert.True(t, bytes.Equal(payload, got), "block 0 after the retried rotation and a restart")
}

// A failed first open removes the names it made, so a retry succeeds. An
// existing final name, even an empty one, is refused and left as it is.
func TestOpenWALAfterADirectorySyncFailure(t *testing.T) {
	vb := newDirSyncVB(t)
	t.Run("created", func(t *testing.T) {
		base := t.TempDir()
		path := filepath.Join(base, "wal.bin")
		wal := &WAL{BaseDir: base, WALMagic: vb.WAL.WALMagic}
		syncs := recordSyncs(wal, path)
		syncs.setFailDir(func(dir string) error {
			if _, err := os.Stat(path); err == nil && dir == base {
				return syscall.EIO
			}
			return nil
		})
		require.ErrorIs(t, vb.OpenWAL(wal, path), syscall.EIO)
		assert.Empty(t, wal.DB)
		assert.NoFileExists(t, path, "a failed open must remove the name it published")
		assert.Empty(t, stagedFiles(t, path))

		syncs.setFailDir(nil)
		require.NoError(t, vb.OpenWAL(wal, path))
		closeWALFiles(t, wal)
		require.Len(t, wal.DB, 1)
	})
	t.Run("existing-empty", func(t *testing.T) {
		base := t.TempDir()
		path := filepath.Join(base, "wal.bin")
		require.NoError(t, os.WriteFile(path, nil, 0o600))
		wal := &WAL{BaseDir: base, WALMagic: vb.WAL.WALMagic}
		syncs := recordSyncs(wal, path)
		require.ErrorIs(t, vb.OpenWAL(wal, path), ErrWALAlreadyOpen)
		info, err := os.Stat(path)
		require.NoError(t, err)
		assert.Zero(t, info.Size(), "a refused open must not touch the file")
		assert.Empty(t, syncs.list())
	})
}

// If the directory sync fails and removing the published name fails too, the
// current generation stays active, later rotations are refused, and a restart
// recovers every flushed block.
func TestFailedCleanupKeepsTheGenerationAndRecoversAfterRestart(t *testing.T) {
	vb := newDirSyncVB(t)
	num := vb.WAL.WallNum.Load()
	next := chunkWALPath(vb, num+1)
	syncs := recordSyncs(&vb.WAL, next)
	syncs.setFailDir(func(string) error {
		if _, err := os.Stat(next); err == nil {
			return syscall.EIO
		}
		return nil
	})
	vb.WAL.removeFile = func(name string) error {
		if name == next {
			return syscall.EPERM
		}
		return os.Remove(name)
	}
	first := bytes.Repeat([]byte{0x61}, int(vb.BlockSize))
	require.NoError(t, vb.WriteAt(0, first))
	require.NoError(t, vb.Flush())

	err := vb.WriteWALToChunk(true)
	require.ErrorIs(t, err, syscall.EIO)
	require.ErrorIs(t, err, syscall.EPERM)
	assert.Equal(t, num, vb.WAL.WallNum.Load())
	assert.FileExists(t, next, "the leftover name stays until a restart")

	second := bytes.Repeat([]byte{0x62}, int(vb.BlockSize))
	require.NoError(t, vb.WriteAt(uint64(vb.BlockSize), second))
	require.NoError(t, vb.Flush(), "the current generation must still accept flushes")
	require.ErrorIs(t, vb.WriteWALToChunk(true), ErrWALAlreadyOpen)

	vb.WAL.removeFile = nil
	syncs.setFailDir(nil)
	reopened := reopenAfterCrash(t, vb)
	for i, want := range [][]byte{first, second} {
		got, err := reopened.ReadAt(uint64(i)*uint64(vb.BlockSize), uint64(len(want)))
		require.NoError(t, err)
		assert.True(t, bytes.Equal(want, got), "block %d after the restart", i)
	}
}

// An opener paused after its absence check loses to a rotation that publishes
// the same name and flushes into it; the rotation's records stay recoverable.
func TestOpenWALLosesToAPublisherAfterItsAbsenceCheck(t *testing.T) {
	vb := newDirSyncVB(t)
	next := chunkWALPath(vb, vb.WAL.WallNum.Load()+1)
	paused, release := make(chan struct{}), make(chan struct{})
	loser := &WAL{BaseDir: vb.WAL.BaseDir, WALMagic: vb.WAL.WALMagic}
	syncs := recordSyncs(loser, next)
	var once sync.Once
	syncs.onFile = func() { once.Do(func() { close(paused); <-release }) }
	result := make(chan error, 1)
	go func() { result <- vb.OpenWAL(loser, next) }()
	<-paused

	require.NoError(t, vb.WriteAt(0, bytes.Repeat([]byte{0x70}, int(vb.BlockSize))))
	require.NoError(t, vb.Flush())
	require.NoError(t, vb.WriteWALToChunk(true))
	payload := bytes.Repeat([]byte{0x71}, int(vb.BlockSize))
	require.NoError(t, vb.WriteAt(uint64(vb.BlockSize), payload))
	require.NoError(t, vb.Flush())

	close(release)
	require.ErrorIs(t, <-result, ErrWALAlreadyOpen)
	assert.Empty(t, loser.DB)
	records, _, err := vb.readWALFileForRecovery(next)
	require.NoError(t, err)
	require.Len(t, records, 1)
	assert.Equal(t, uint64(1), records[0].Block)

	reopened := reopenAfterCrash(t, vb)
	got, err := reopened.ReadAt(uint64(vb.BlockSize), uint64(len(payload)))
	require.NoError(t, err)
	assert.True(t, bytes.Equal(payload, got), "the winner's flushed block after a restart")
}

// A staged file torn before its sync, with a full-length invalid header, is
// never read by recovery, so earlier flushed blocks still recover.
func TestRecoveryIgnoresATornStagedFile(t *testing.T) {
	vb := newDirSyncVB(t)
	payload := bytes.Repeat([]byte{0x5b}, int(vb.BlockSize))
	require.NoError(t, vb.WriteAt(0, payload))
	require.NoError(t, vb.Flush())
	current := chunkWALPath(vb, vb.WAL.WallNum.Load())
	staging := filepath.Join(filepath.Dir(current), walStagingDir)
	require.NoError(t, os.MkdirAll(staging, 0o750))
	torn := bytes.Repeat([]byte{0xee}, vb.WALHeaderSize()+64)
	require.NoError(t, os.WriteFile(filepath.Join(staging, "wal.00000001.bin.4242"), torn, 0o600))

	reopened := reopenAfterCrash(t, vb)
	got, err := reopened.ReadAt(0, uint64(len(payload)))
	require.NoError(t, err)
	assert.True(t, bytes.Equal(payload, got), "block 0 after a restart with a torn staged file")
	assert.Empty(t, stagedFiles(t, current), "the first open clears stale staged files")
}

// The block-to-object WAL is never synced by a guest flush, so its open
// syncs nothing and stages nothing.
func TestBlockToObjectWALOpenSyncsNoDirectory(t *testing.T) {
	vb := newDirSyncVB(t)
	wal := &WAL{BaseDir: t.TempDir(), WALMagic: vb.BlockToObjectWAL.WALMagic}
	path := filepath.Join(wal.BaseDir, "blocks.bin")
	syncs := recordSyncs(wal, path)
	require.NoError(t, vb.OpenWAL(wal, path))
	closeWALFiles(t, wal)
	assert.Empty(t, syncs.list())
	assert.NoDirExists(t, filepath.Join(wal.BaseDir, walStagingDir))
}

// A crash after a rotation and before any flush into the new generation
// leaves a header-only file; recovery accepts it and keeps every flushed block.
func TestRecoveryAcceptsAGenerationCrashedBeforeItsFirstFlush(t *testing.T) {
	vb := newDirSyncVB(t)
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

// pauseRotation blocks vb's next rotation once its staged file is synced and
// before it links the file. It returns the rotation's result channel and a
// release function.
func pauseRotation(t *testing.T, vb *VB, next string) (<-chan error, func()) {
	t.Helper()
	paused, release := make(chan struct{}), make(chan struct{})
	syncs := recordSyncs(&vb.WAL, next)
	var once sync.Once
	syncs.onFile = func() { once.Do(func() { close(paused); <-release }) }
	result := make(chan error, 1)
	go func() { result <- vb.WriteWALToChunk(true) }()
	<-paused
	var released sync.Once
	free := func() { released.Do(func() { close(release) }) }
	t.Cleanup(free)
	return result, free
}

// A first open while a rotation is staging its file does not remove that
// file: the rotation still publishes.
func TestFirstOpenDoesNotClearALivePublishersStagedFile(t *testing.T) {
	vb := newDirSyncVB(t)
	require.NoError(t, vb.WriteAt(0, bytes.Repeat([]byte{0x81}, int(vb.BlockSize))))
	require.NoError(t, vb.Flush())
	next := chunkWALPath(vb, vb.WAL.WallNum.Load()+1)
	result, release := pauseRotation(t, vb, next)
	require.Len(t, stagedFiles(t, next), 1)

	other := &WAL{BaseDir: vb.WAL.BaseDir, WALMagic: vb.WAL.WALMagic}
	require.NoError(t, vb.OpenWAL(other, chunkWALPath(vb, vb.WAL.WallNum.Load()+5)))
	closeWALFiles(t, other)
	require.Len(t, stagedFiles(t, next), 1, "the first open removed a live publisher's staged file")

	release()
	require.NoError(t, <-result)
	assert.FileExists(t, next)
}

// A crash after the staged file is synced and before it is linked leaves no
// final name, and recovery returns every flushed block.
func TestRecoveryAfterACrashBeforeTheLink(t *testing.T) {
	vb := newDirSyncVB(t)
	payload := bytes.Repeat([]byte{0x82}, int(vb.BlockSize))
	require.NoError(t, vb.WriteAt(0, payload))
	require.NoError(t, vb.Flush())
	next := chunkWALPath(vb, vb.WAL.WallNum.Load()+1)
	result, release := pauseRotation(t, vb, next)
	assert.NoFileExists(t, next, "the name must not exist before the link")

	reopened := reopenAfterCrash(t, vb)
	got, err := reopened.ReadAt(0, uint64(len(payload)))
	require.NoError(t, err)
	assert.True(t, bytes.Equal(payload, got), "block 0 after a crash before the link")
	release()
	<-result
}

// A staging path that is a symlink is refused, so a sweep can never follow
// it into the WAL directory and remove live generations.
func TestOpenWALRefusesASymlinkedStagingDirectory(t *testing.T) {
	vb := newDirSyncVB(t)
	payload := bytes.Repeat([]byte{0x83}, int(vb.BlockSize))
	require.NoError(t, vb.WriteAt(0, payload))
	require.NoError(t, vb.Flush())
	current := chunkWALPath(vb, vb.WAL.WallNum.Load())
	walDir := filepath.Dir(current)
	staging := filepath.Join(walDir, walStagingDir)
	require.NoError(t, os.RemoveAll(staging))
	require.NoError(t, os.Symlink(walDir, staging))

	other := &WAL{BaseDir: vb.WAL.BaseDir, WALMagic: vb.WAL.WALMagic}
	err := vb.OpenWAL(other, chunkWALPath(vb, vb.WAL.WallNum.Load()+5))
	require.ErrorContains(t, err, "is not a directory")
	require.FileExists(t, current)
	records, _, err := vb.readWALFileForRecovery(current)
	require.NoError(t, err)
	require.Len(t, records, 1)
}

// A staged name that cannot be removed fails the rotation before the new file
// is used, so no second name keeps the generation's data after reclaim.
func TestRotationFailsWhenTheStagedNameCannotBeRemoved(t *testing.T) {
	vb := newDirSyncVB(t)
	num := vb.WAL.WallNum.Load()
	active := vb.WAL.DB[len(vb.WAL.DB)-1]
	next := chunkWALPath(vb, num+1)
	vb.WAL.removeFile = func(name string) error {
		if strings.Contains(name, string(filepath.Separator)+walStagingDir+string(filepath.Separator)) {
			return syscall.EPERM
		}
		return os.Remove(name)
	}
	require.NoError(t, vb.WriteAt(0, bytes.Repeat([]byte{0x84}, int(vb.BlockSize))))
	require.NoError(t, vb.Flush())

	require.ErrorIs(t, vb.WriteWALToChunk(true), syscall.EPERM)
	assert.Equal(t, num, vb.WAL.WallNum.Load())
	assert.Same(t, active, vb.WAL.DB[len(vb.WAL.DB)-1])
	assert.NoFileExists(t, next, "the published name must be removed")
}

// A symlink whose target climbs back out ("sub/child/../..") resolves to the
// parent of sub; the file is published there, where recovery looks for it.
func TestOpenWALThroughAClimbingSymlinkPublishesInTheResolvedDirectory(t *testing.T) {
	vb := newDirSyncVB(t)
	root, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(root, "p", "sub", "child"), 0o750))
	link := filepath.Join(root, "p", "sub", "up")
	require.NoError(t, os.Symlink(filepath.Join(root, "p", "sub", "child", "..", ".."), link))

	dirs, resolved, err := walkedDirs(link)
	require.NoError(t, err)
	require.Equal(t, filepath.Join(root, "p"), resolved)
	assert.Contains(t, dirs, filepath.Join(root, "p", "sub"))

	wal := &WAL{BaseDir: link, WALMagic: vb.WAL.WALMagic}
	require.NoError(t, vb.OpenWAL(wal, link+"/wal.bin"))
	closeWALFiles(t, wal)
	assert.FileExists(t, filepath.Join(root, "p", "wal.bin"))
	assert.NoFileExists(t, filepath.Join(root, "p", "sub", "wal.bin"))
}

// A failed sync of the staging directory after the unlink fails the rotation
// and removes the published name, so no restored link can outlive reclaim.
func TestRotationFailsWhenTheStagingDirectorySyncFails(t *testing.T) {
	vb := newDirSyncVB(t)
	num := vb.WAL.WallNum.Load()
	next := chunkWALPath(vb, num+1)
	staging := filepath.Join(filepath.Dir(next), walStagingDir)
	syncs := recordSyncs(&vb.WAL, next)
	syncs.setFailDir(func(dir string) error {
		if dir == staging {
			return syscall.EIO
		}
		return nil
	})
	require.NoError(t, vb.WriteAt(0, bytes.Repeat([]byte{0x85}, int(vb.BlockSize))))
	require.NoError(t, vb.Flush())

	require.ErrorIs(t, vb.WriteWALToChunk(true), syscall.EIO)
	assert.Equal(t, num, vb.WAL.WallNum.Load())
	assert.NoFileExists(t, next)
}
