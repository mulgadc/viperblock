package viperblock

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mulgadc/viperblock/types"
	"github.com/mulgadc/viperblock/viperblock/backends/s3"
	"github.com/stretchr/testify/require"
)

// TestCompactionOnPredastore: on the predastore cluster in the test
// process, a create-only chunk write is refused for a key that exists, and
// compaction then sweeps reclaim chunks with every block reading back.
func TestCompactionOnPredastore(t *testing.T) {
	if sharedServerHost == "" {
		t.Skip("predastore test server not started")
	}
	name := fmt.Sprintf("vol-compact-%x", time.Now().UnixNano())
	clock := &mapTestClock{now: time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)}
	vb, err := New(&VB{
		VolumeName: name, VolumeSize: 64 << 20, BaseDir: filepath.Join(t.TempDir(), "vb"),
		WALSyncInterval: -1, ChunkUploadInterval: -1, GCInterval: -1, GCEnabled: true,
		LeaseEpoch: 5, CompactMaxBytesPerSec: 1 << 30,
	}, S3Backend, s3.S3Config{
		VolumeName: name, VolumeSize: 64 << 20, Region: "ap-southeast-2", Bucket: sharedBucket,
		AccessKey: AccessKey, SecretKey: SecretKey,
		Host: fmt.Sprintf("https://%s", sharedServerHost), HTTPClient: testHTTPClient,
	})
	require.NoError(t, err)
	t.Cleanup(vb.Detach)
	vb.mapClock = clock.get
	vb.compactWait = func(context.Context, time.Duration) error { return nil }
	require.NoError(t, vb.Backend.Init())
	require.NoError(t, vb.InitMapDeltaCtx(t.Context(), true))
	require.NoError(t, vb.SaveState())
	openMapWALs(t, vb)

	ctx := context.Background()
	rng := newTestRand(9)
	bs := int(vb.BlockSize)
	model := map[uint64][]byte{}
	put := func(start uint64, n int) {
		data := make([]byte, n*bs)
		rng.Read(data)
		require.NoError(t, vb.Write(start, data))
		for i := range n {
			model[start+uint64(i)] = data[i*bs : (i+1)*bs]
		}
	}
	put(0, rigBlocks)
	require.NoError(t, vb.DrainToBackendCtx(ctx))

	creator, ok := vb.Backend.(chunkCreator)
	require.True(t, ok, "the S3 backend must support create-only chunk writes")
	id, _, _, err := vb.LookupBlockToObject(0)
	require.NoError(t, err)
	headers := vb.ChunkHeader()
	stale := bytes.Repeat([]byte{0xee}, bs)
	require.ErrorIs(t, creator.CreateChunkCtx(ctx, id, &headers, &stale), types.ErrObjectExists)

	for range 8 {
		for range 1024 {
			put(uint64(rng.IntN(rigBlocks)), 1)
		}
		require.NoError(t, vb.DrainToBackendCtx(ctx))
	}
	before := referencedChunks(vb)
	sparse := sparseChunks(vb)
	moved := 0
	for range 4 {
		clock.advance(2 * time.Hour)
		first := vb.ObjectNum.Load()
		vb.runGCSweep(ctx)
		moved += int(vb.ObjectNum.Load() - first)
	}
	require.Positive(t, moved, "no pass compacted anything")
	require.Less(t, referencedChunks(vb), before)
	deleted := 0
	for _, ref := range sparse {
		if _, err := vb.Backend.ReadCtx(ctx, types.FileTypeChunk, ref.ID, 0, 1); errors.Is(err, os.ErrNotExist) {
			deleted++
		}
	}
	require.Positive(t, deleted, "no relocated source chunk was deleted from predastore")
	for b, want := range model {
		require.Equal(t, want, readBlocks(t, vb, b, 1), "block %d", b)
	}
	assertClosure(t, vb)
}
