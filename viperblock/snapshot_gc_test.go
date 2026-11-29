package viperblock

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mulgadc/viperblock/types"
	"github.com/mulgadc/viperblock/viperblock/backends/file"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// configGateBackend holds a snapshot's config.json write until release is
// closed, so a test can act while that snapshot is in progress.
type configGateBackend struct {
	*file.Backend

	snapshotID string
	reached    chan struct{}
	release    chan struct{}
	once       sync.Once
}

var _ types.Backend = (*configGateBackend)(nil)

func (b *configGateBackend) WriteTo(volumeName string, fileType types.FileType, objectId uint64, headers *[]byte, data *[]byte) error {
	if fileType == types.FileTypeConfig && volumeName == b.snapshotID {
		b.once.Do(func() {
			close(b.reached)
			<-b.release
		})
	}
	return b.Backend.WriteTo(volumeName, fileType, objectId, headers, data)
}

// snapshotter opens the volume the way the daemon does to snapshot a volume
// another process serves: same backend, no WAL, map loaded from the backend.
func (mv *mapVolume) snapshotter(t *testing.T) *VB {
	t.Helper()
	return mv.snapshotterTB(t)
}

func (mv *mapVolume) snapshotterTB(t testing.TB) *VB {
	t.Helper()
	vb, err := New(&VB{
		VolumeName:      mv.name,
		VolumeSize:      mv.size,
		BaseDir:         filepath.Join(t.TempDir(), "viperblock"),
		WALSyncInterval: -1,
		GCInterval:      -1,
		Cache:           Cache{Config: CacheConfig{Size: 0}},
	}, FileBackend, file.FileConfig{VolumeName: mv.name, VolumeSize: mv.size, BaseDir: mv.root})
	require.NoError(t, err)
	require.NoError(t, vb.Backend.Init())
	require.NoError(t, vb.LoadState())
	require.NoError(t, vb.LoadLiveCheckpoint())
	return vb
}

// gatedSnapshot starts CreateSnapshot in the background and returns once it
// is blocked before its config.json write. Closing the returned channel lets
// it finish; the error channel reports its result.
func (mv *mapVolume) gatedSnapshot(t *testing.T, snapshotID string) (release chan struct{}, done chan error) {
	t.Helper()
	release, done, _ = mv.gatedSnapshotOn(t, mv.snapshotter(t), snapshotID)
	return release, done
}

func (mv *mapVolume) gatedSnapshotOn(t *testing.T, snap *VB, snapshotID string) (release chan struct{}, done chan error, gated *VB) {
	t.Helper()
	fb, ok := snap.Backend.(*file.Backend)
	require.True(t, ok)
	gate := &configGateBackend{Backend: fb, snapshotID: snapshotID, reached: make(chan struct{}), release: make(chan struct{})}
	snap.Backend = gate
	done = make(chan error, 1)
	go func() {
		_, err := snap.CreateSnapshot(snapshotID)
		done <- err
	}()
	select {
	case <-gate.reached:
	case err := <-done:
		require.NoError(t, err)
		t.Fatal("snapshot finished without reaching its config write")
	}
	return gate.release, done, snap
}

// sweepPastDeferral runs a sweep, advances the clock past the delete
// deferral, and sweeps again, so a format-2 candidate is deleted.
func (mv *mapVolume) sweepPastDeferral(t *testing.T, vb *VB) {
	t.Helper()
	vb.runGCSweep(context.Background())
	mv.clock.advance(DefaultMapDeleteDeferral)
	vb.runGCSweep(context.Background())
}

func cloneReads(t *testing.T, mv *mapVolume, source *VB, snapshotID, cloneName string, want []byte) {
	t.Helper()
	clone := cloneGCTestVB(t, source, snapshotID, cloneName, false)
	got, err := clone.ReadAt(0, uint64(len(want)))
	require.NoError(t, err, "snapshot %s must restore", snapshotID)
	require.Equal(t, want, got, "snapshot %s must restore byte for byte", snapshotID)
}

func chunkIDsOf(t *testing.T, vb *VB) map[uint64]bool {
	t.Helper()
	out := map[uint64]bool{}
	vb.BlocksToObject.mu.RLock()
	vb.BlocksToObject.lookup.scan(func(b BlockLookup) bool {
		out[b.ObjectID] = true
		return true
	})
	vb.BlocksToObject.mu.RUnlock()
	return out
}

// markerReadHook runs fn on the nth read of the volume's snapshot marker.
type markerReadHook struct {
	types.Backend

	n, calls int
	fn       func()
}

func (b *markerReadHook) ReadCtx(ctx context.Context, fileType types.FileType, objectId uint64, offset, length uint32) ([]byte, error) {
	if fileType == types.FileTypeSnapshotMarker {
		b.calls++
		if b.calls == b.n && b.fn != nil {
			b.fn()
		}
	}
	return b.Backend.ReadCtx(ctx, fileType, objectId, offset, length)
}

func writeRaw(t *testing.T, mv *mapVolume, prefix, name string, data []byte) {
	t.Helper()
	writeRawTB(t, mv, prefix, name, data)
}

func writeRawTB(t testing.TB, mv *mapVolume, prefix, name string, data []byte) {
	t.Helper()
	dir := filepath.Join(mv.root, prefix)
	require.NoError(t, os.MkdirAll(dir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), data, 0o600))
}

// overwriteAndSweep writes block 0 twice, so the first write's chunks become
// garbage, sweeps past the deferral, and returns those chunks.
func overwriteAndSweep(t *testing.T, mv *mapVolume, vb *VB) map[uint64]bool {
	t.Helper()
	writeDrain(t, vb, 0, randomBlockData(4))
	garbage := chunkIDsOf(t, vb)
	writeDrain(t, vb, 0, randomBlockData(4))
	mv.sweepPastDeferral(t, vb)
	return garbage
}

func assertAllPresent(t *testing.T, vb *VB, name string, ids map[uint64]bool) {
	t.Helper()
	for id := range ids {
		assertChunkPresent(t, vb.Backend, name, id)
	}
}

func assertAllGone(t *testing.T, vb *VB, name string, ids map[uint64]bool) {
	t.Helper()
	for id := range ids {
		assertChunkGone(t, vb.Backend, name, id)
	}
}

// The first sweep of a process runs while another process has started a
// snapshot (marker written) but not committed it (no config.json). The
// snapshot must still restore after later overwrites and sweeps.
func TestSnapshotGC_InFlightSnapshotAtFirstSweep(t *testing.T) {
	for _, reclaim := range []bool{false, true} {
		t.Run(map[bool]string{false: "reclaim_off", true: "reclaim_on"}[reclaim], func(t *testing.T) {
			mv := newMapVolume(t, volumeSize, nil)
			vb, _ := mv.create(t, 5)
			vb.GCSnapshotReclaim = reclaim
			original := randomBlockData(4)
			writeDrain(t, vb, 0, original)
			frozen := chunkIDsOf(t, vb)

			release, done := mv.gatedSnapshot(t, "snap-inflight")
			vb.runGCSweep(context.Background())
			close(release)
			require.NoError(t, <-done)

			writeDrain(t, vb, 0, randomBlockData(4))
			mv.sweepPastDeferral(t, vb)

			assertAllPresent(t, vb, mv.name, frozen)
			cloneReads(t, mv, vb, "snap-inflight", "vol-inflight-clone", original)
		})
	}
}

// A volume with a snapshot reclaims the chunks that neither the snapshot nor
// the live map names, keeps the snapshot's chunks, and reads its latest data.
func TestSnapshotGC_SnapshottedVolumeReclaimsUnpinnedChunks(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, _ := mv.create(t, 5)
	vb.GCSnapshotReclaim = true
	original := randomBlockData(4)
	writeDrain(t, vb, 0, original)
	frozen := chunkIDsOf(t, vb)

	_, err := mv.snapshotter(t).CreateSnapshot("snap-reclaim")
	require.NoError(t, err)

	writeDrain(t, vb, 0, randomBlockData(4))
	middle := chunkIDsOf(t, vb)
	last := randomBlockData(4)
	writeDrain(t, vb, 0, last)
	mv.sweepPastDeferral(t, vb)

	for id := range middle {
		assertChunkGone(t, vb.Backend, mv.name, id)
	}
	for id := range frozen {
		assertChunkPresent(t, vb.Backend, mv.name, id)
	}
	cloneReads(t, mv, vb, "snap-reclaim", "vol-reclaim-clone", original)
	assert.Equal(t, last, readBlocks(t, vb, 0, 4))
}

// With reclaim off, a snapshot turns GC off for the process, as before.
func TestSnapshotGC_ReclaimOffLatchesAsBefore(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, _ := mv.create(t, 5)
	original := randomBlockData(4)
	writeDrain(t, vb, 0, original)
	_, err := mv.snapshotter(t).CreateSnapshot("snap-off")
	require.NoError(t, err)

	garbage := overwriteAndSweep(t, mv, vb)

	assert.True(t, vb.gcLatchedOff.Load())
	assertAllPresent(t, vb, mv.name, garbage)
	cloneReads(t, mv, vb, "snap-off", "vol-off-clone", original)
}

// Two snapshots of one volume: the first is still in progress when the
// second commits and moves the marker past it. Both must restore.
func TestSnapshotGC_ConcurrentSnapshotsOneInFlight(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, _ := mv.create(t, 5)
	vb.GCSnapshotReclaim = true
	first := randomBlockData(4)
	writeDrain(t, vb, 0, first)

	release, done := mv.gatedSnapshot(t, "snap-a")
	_, err := mv.snapshotter(t).CreateSnapshot("snap-b")
	require.NoError(t, err)

	garbage := overwriteAndSweep(t, mv, vb)
	assertAllPresent(t, vb, mv.name, garbage)

	close(release)
	require.NoError(t, <-done)
	mv.sweepPastDeferral(t, vb)
	assertAllGone(t, vb, mv.name, garbage)
	cloneReads(t, mv, vb, "snap-a", "vol-a-clone", first)
	cloneReads(t, mv, vb, "snap-b", "vol-b-clone", first)
}

// Two calls for one snapshot ID race: the second waits for the first and
// returns it, so the snapshot keeps the map that a sweep pins.
func TestSnapshotGC_SameIDConcurrentConverges(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, _ := mv.create(t, 5)
	vb.GCSnapshotReclaim = true
	original := randomBlockData(4)
	writeDrain(t, vb, 0, original)

	release, done, snap := mv.gatedSnapshotOn(t, mv.snapshotter(t), "snap-same")
	second := make(chan *SnapshotState, 1)
	go func() {
		state, err := snap.CreateSnapshot("snap-same")
		assert.NoError(t, err)
		second <- state
	}()
	writeDrain(t, vb, 0, randomBlockData(4))
	close(release)
	require.NoError(t, <-done)
	state := <-second
	require.NotNil(t, state)

	garbage := overwriteAndSweep(t, mv, vb)
	assertAllGone(t, vb, mv.name, garbage)
	cloneReads(t, mv, vb, "snap-same", "vol-same-clone", original)
}

// A snapshot taken between candidate choice and the last check stops that
// sweep; the next sweep pins it and reclaims the rest.
func TestSnapshotGC_MarkerMovesDuringSweep(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, _ := mv.create(t, 5)
	vb.GCSnapshotReclaim = true
	writeDrain(t, vb, 0, randomBlockData(4))
	garbage := chunkIDsOf(t, vb)
	last := randomBlockData(4)
	writeDrain(t, vb, 0, last)
	vb.runGCSweep(context.Background())
	mv.clock.advance(DefaultMapDeleteDeferral)

	hook := &markerReadHook{Backend: vb.Backend, n: 2, fn: func() {
		_, err := mv.snapshotter(t).CreateSnapshot("snap-mid")
		require.NoError(t, err)
	}}
	vb.Backend = hook
	vb.runGCSweep(context.Background())
	assertAllPresent(t, vb, mv.name, garbage)

	vb.runGCSweep(context.Background())
	assertAllGone(t, vb, mv.name, garbage)
	cloneReads(t, mv, vb, "snap-mid", "vol-mid-clone", last)
}

// A snapshot taken by the serving VB itself is pinned the same way.
func TestSnapshotGC_InProcessSnapshot(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, _ := mv.create(t, 5)
	vb.GCSnapshotReclaim = true
	original := randomBlockData(4)
	writeDrain(t, vb, 0, original)
	frozen := chunkIDsOf(t, vb)
	_, err := vb.CreateSnapshot("snap-self")
	require.NoError(t, err)

	garbage := overwriteAndSweep(t, mv, vb)
	assertAllGone(t, vb, mv.name, garbage)
	assertAllPresent(t, vb, mv.name, frozen)
	cloneReads(t, mv, vb, "snap-self", "vol-self-clone", original)
}

// Every state the sweep cannot read with certainty skips the sweep, and
// reclaim resumes once the state is cleared.
func TestSnapshotGC_FailsClosed(t *testing.T) {
	oldMarker, err := json.Marshal(snapshotMarker{SnapshotID: "snap-old", CreatedAt: time.Now()})
	require.NoError(t, err)
	cases := map[string]struct {
		set   func(t *testing.T, mv *mapVolume, vb *VB)
		clear func(t *testing.T, mv *mapVolume)
	}{
		"malformed config of another snapshot": {
			set: func(t *testing.T, mv *mapVolume, _ *VB) { writeRaw(t, mv, "snap-bad", "config.json", []byte("{")) },
			clear: func(t *testing.T, mv *mapVolume) {
				require.NoError(t, os.RemoveAll(filepath.Join(mv.root, "snap-bad")))
			},
		},
		"abandoned snapshot of this volume": {
			set: func(t *testing.T, mv *mapVolume, _ *VB) {
				intent, err := json.Marshal(snapshotMarker{SnapshotID: "snap-gone", SourceVolumeName: mv.name})
				require.NoError(t, err)
				writeRaw(t, mv, "snap-gone", "snapshots.marker", intent)
			},
			clear: func(t *testing.T, mv *mapVolume) {
				require.NoError(t, os.RemoveAll(filepath.Join(mv.root, "snap-gone")))
			},
		},
		"previous-release writer in progress": {
			set: func(t *testing.T, mv *mapVolume, _ *VB) { writeRaw(t, mv, mv.name, "snapshots.marker", oldMarker) },
			clear: func(t *testing.T, mv *mapVolume) {
				require.NoError(t, os.Remove(filepath.Join(mv.root, mv.name, "snapshots.marker")))
			},
		},
		"unreadable checkpoint of this volume's snapshot": {
			set: func(t *testing.T, mv *mapVolume, _ *VB) {
				_, err := mv.snapshotter(t).CreateSnapshot("snap-torn")
				require.NoError(t, err)
				require.NoError(t, os.RemoveAll(filepath.Join(mv.root, "snap-torn", "checkpoints")))
			},
			clear: func(t *testing.T, mv *mapVolume) {
				require.NoError(t, os.RemoveAll(filepath.Join(mv.root, "snap-torn")))
			},
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			mv := newMapVolume(t, volumeSize, nil)
			vb, _ := mv.create(t, 5)
			vb.GCSnapshotReclaim = true
			c.set(t, mv, vb)
			garbage := overwriteAndSweep(t, mv, vb)
			assertAllPresent(t, vb, mv.name, garbage)

			c.clear(t, mv)
			mv.sweepPastDeferral(t, vb)
			assertAllGone(t, vb, mv.name, garbage)
		})
	}
}

func benchWriteDrain(t testing.TB, vb *VB, block uint64, data []byte) {
	t.Helper()
	require.NoError(t, vb.Write(block, data))
	require.NoError(t, vb.DrainToBackendCtx(context.Background()))
}

// New keeps the reclaim setting, so the plugin's key reaches the engine.
func TestSnapshotGC_NewKeepsReclaimSetting(t *testing.T) {
	vb, err := New(&VB{VolumeName: "vol-new", VolumeSize: volumeSize, BaseDir: t.TempDir(), GCSnapshotReclaim: true},
		FileBackend, file.FileConfig{VolumeName: "vol-new", VolumeSize: volumeSize, BaseDir: t.TempDir()})
	require.NoError(t, err)
	assert.True(t, vb.GCSnapshotReclaim)
}

// A snapshot of a clone names the source volume's chunks through its flat
// section. After the clone and the snapshot it came from are deleted, and the
// source volume is reopened, those chunks stay.
func TestSnapshotGC_DescendantSnapshotAfterReopen(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, _ := mv.create(t, 5)
	vb.GCSnapshotReclaim = true
	original := randomBlockData(4)
	writeDrain(t, vb, 0, original)
	_, err := mv.snapshotter(t).CreateSnapshot("snap-s1")
	require.NoError(t, err)

	clone := cloneGCTestVB(t, vb, "snap-s1", "vol-desc-clone", false)
	_, err = clone.CreateSnapshot("snap-s2")
	require.NoError(t, err)
	require.NoError(t, os.RemoveAll(filepath.Join(mv.root, "vol-desc-clone")))
	require.NoError(t, os.RemoveAll(filepath.Join(mv.root, "snap-s1")))
	vb.Detach()

	re, _, err := mv.open(t, 6)
	require.NoError(t, err)
	re.GCSnapshotReclaim = true
	garbage := overwriteAndSweep(t, mv, re)
	assertAllGone(t, re, mv.name, garbage)
	cloneReads(t, mv, re, "snap-s2", "vol-desc-restore", original)
}

// failCheckpointWrite fails every snapshot checkpoint write.
type failCheckpointWrite struct{ *file.Backend }

func (b *failCheckpointWrite) WriteTo(volumeName string, fileType types.FileType, objectId uint64, headers *[]byte, data *[]byte) error {
	if fileType == types.FileTypeBlockCheckpoint {
		return errInjected
	}
	return b.Backend.WriteTo(volumeName, fileType, objectId, headers, data)
}

// A snapshot that fails after its intent record withdraws it, so the source
// volume's sweeps do not wait for a snapshot that will never commit.
func TestSnapshotGC_FailedSnapshotWithdrawsIntent(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, _ := mv.create(t, 5)
	vb.GCSnapshotReclaim = true
	writeDrain(t, vb, 0, randomBlockData(4))
	snap := mv.snapshotter(t)
	fb, ok := snap.Backend.(*file.Backend)
	require.True(t, ok)
	snap.Backend = &failCheckpointWrite{Backend: fb}
	_, err := snap.CreateSnapshot("snap-failed")
	require.Error(t, err)

	garbage := overwriteAndSweep(t, mv, vb)
	assertAllGone(t, vb, mv.name, garbage)
}

// loadGate holds the first listing of the map chain until release closes.
type loadGate struct {
	*file.Backend

	reached, release chan struct{}
	once             sync.Once
}

func (b *loadGate) ListObjectsCtx(ctx context.Context, prefix string) ([]string, error) {
	b.once.Do(func() {
		close(b.reached)
		<-b.release
	})
	return b.Backend.ListObjectsCtx(ctx, prefix)
}

// A live-map load that started before a snapshot's marker cannot install its
// map while that snapshot reloads and freezes: the snapshot waits for it.
func TestSnapshotGC_StaleLoadCannotInterleaveWithSnapshot(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, _ := mv.create(t, 5)
	writeDrain(t, vb, 0, randomBlockData(4))
	snap := mv.snapshotter(t)
	fb, ok := snap.Backend.(*file.Backend)
	require.True(t, ok)
	gate := &loadGate{Backend: fb, reached: make(chan struct{}), release: make(chan struct{})}
	snap.Backend = gate

	loaded := make(chan error, 1)
	go func() { loaded <- snap.LoadLiveCheckpoint() }()
	<-gate.reached
	created := make(chan error, 1)
	go func() {
		_, err := snap.CreateSnapshot("snap-wait")
		created <- err
	}()
	select {
	case err := <-created:
		t.Fatalf("snapshot finished during a live-map load: %v", err)
	default:
	}
	_, err := os.Stat(filepath.Join(mv.root, mv.name, "snapshots.marker"))
	assert.True(t, os.IsNotExist(err), "the snapshot must not publish its marker during the load")

	close(gate.release)
	require.NoError(t, <-loaded)
	require.NoError(t, <-created)
}

// A snapshot ID deleted and used again over new data is read again, so the
// new snapshot's chunks are pinned even after the marker names another one.
func TestSnapshotGC_ReusedSnapshotIDIsReadAgain(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, _ := mv.create(t, 5)
	vb.GCSnapshotReclaim = true
	writeDrain(t, vb, 0, randomBlockData(4))
	_, err := mv.snapshotter(t).CreateSnapshot("snap-reused")
	require.NoError(t, err)
	vb.runGCSweep(context.Background())

	require.NoError(t, os.RemoveAll(filepath.Join(mv.root, "snap-reused")))
	second := randomBlockData(4)
	writeDrain(t, vb, 0, second)
	_, err = mv.snapshotter(t).CreateSnapshot("snap-reused")
	require.NoError(t, err)
	writeDrain(t, vb, 0, randomBlockData(4))
	_, err = mv.snapshotter(t).CreateSnapshot("snap-later")
	require.NoError(t, err)

	overwriteAndSweep(t, mv, vb)
	cloneReads(t, mv, vb, "snap-reused", "vol-reused-clone", second)
}

// A snapshot whose volume-marker write fails withdraws its intent record.
func TestSnapshotGC_MarkerWriteFailureWithdrawsIntent(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, _ := mv.create(t, 5)
	vb.GCSnapshotReclaim = true
	writeDrain(t, vb, 0, randomBlockData(4))
	snap := mv.snapshotter(t)
	fb, ok := snap.Backend.(*file.Backend)
	require.True(t, ok)
	wrapped := &failingMarkerBackend{Backend: fb}
	wrapped.failMarkerWrite.Store(true)
	snap.Backend = wrapped
	_, err := snap.CreateSnapshot("snap-nomarker")
	require.Error(t, err)

	garbage := overwriteAndSweep(t, mv, vb)
	assertAllGone(t, vb, mv.name, garbage)
}

// A copy publishes its intent before it reads the source, and a copy that
// fails withdraws it; a copy that commits is pinned like any snapshot.
func TestSnapshotGC_CopySnapshot(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, _ := mv.create(t, 5)
	vb.GCSnapshotReclaim = true
	original := randomBlockData(4)
	writeDrain(t, vb, 0, original)
	snap := mv.snapshotter(t)
	_, err := snap.CreateSnapshot("snap-src")
	require.NoError(t, err)

	_, err = snap.CopySnapshotMeta("snap-missing", "snap-copy-failed")
	require.Error(t, err)
	_, err = snap.CopySnapshotMeta("snap-src", "snap-copy")
	require.NoError(t, err)
	require.NoError(t, os.RemoveAll(filepath.Join(mv.root, "snap-src")))

	overwriteAndSweep(t, mv, vb)
	cloneReads(t, mv, vb, "snap-copy", "vol-copy-clone", original)
	garbage := overwriteAndSweep(t, mv, vb)
	assertAllGone(t, vb, mv.name, garbage)
}
