package viperblock

import (
	"context"
	"path/filepath"
	"testing"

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
}

var _ types.Backend = (*configGateBackend)(nil)

func (b *configGateBackend) WriteTo(volumeName string, fileType types.FileType, objectId uint64, headers *[]byte, data *[]byte) error {
	if fileType == types.FileTypeConfig && volumeName == b.snapshotID {
		close(b.reached)
		<-b.release
	}
	return b.Backend.WriteTo(volumeName, fileType, objectId, headers, data)
}

// snapshotter opens the volume the way the daemon does to snapshot a volume
// another process serves: same backend, no WAL, map loaded from the backend.
func (mv *mapVolume) snapshotter(t *testing.T) *VB {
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
	snap := mv.snapshotter(t)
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
	return gate.release, done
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

// The first sweep of a process runs while another process has started a
// snapshot (marker written) but not committed it (no config.json). The
// snapshot must still restore after later overwrites and sweeps.
func TestSnapshotGC_InFlightSnapshotAtFirstSweep(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, _ := mv.create(t, 5)
	original := randomBlockData(4)
	writeDrain(t, vb, 0, original)
	frozen := chunkIDsOf(t, vb)

	release, done := mv.gatedSnapshot(t, "snap-inflight")
	vb.runGCSweep(context.Background())
	close(release)
	require.NoError(t, <-done)

	writeDrain(t, vb, 0, randomBlockData(4))
	mv.sweepPastDeferral(t, vb)

	for id := range frozen {
		assertChunkPresent(t, vb.Backend, mv.name, id)
	}
	cloneReads(t, mv, vb, "snap-inflight", "vol-inflight-clone", original)
}

// A volume with a snapshot reclaims the chunks that neither the snapshot nor
// the live map names, keeps the snapshot's chunks, and reads its latest data.
func TestSnapshotGC_SnapshottedVolumeReclaimsUnpinnedChunks(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, _ := mv.create(t, 5)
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

