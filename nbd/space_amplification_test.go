package main

import (
	"bytes"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mulgadc/viperblock/viperblock"
	"github.com/mulgadc/viperblock/viperblock/backends/file"
	"github.com/stretchr/testify/require"
)

// newGCVolume is a format-2 volume with GC on and a short delete deferral.
// The test starts the GC goroutine.
func newGCVolume(t *testing.T, root string, size uint64) *viperblock.VB {
	t.Helper()
	backendDir := filepath.Join(root, "backend")
	require.NoError(t, os.MkdirAll(backendDir, 0700))
	config := viperblock.VB{
		VolumeName: "vol-amplification", VolumeSize: size,
		BaseDir: filepath.Join(root, "local"), LeaseEpoch: 1,
		WALSyncInterval: -1, ChunkUploadInterval: -1,
		GCEnabled: true, GCInterval: -1,
		MapDeleteDeferral: time.Millisecond, CompactMaxBytesPerSec: 1 << 30,
	}
	vb, err := viperblock.New(&config, "file", file.FileConfig{
		VolumeName: config.VolumeName, VolumeSize: config.VolumeSize, BaseDir: backendDir,
	})
	require.NoError(t, err)
	require.NoError(t, vb.Backend.Init())
	openWriteBufferWAL(t, vb)
	t.Cleanup(func() {
		vb.StopChunkGC()
		detachWriteBufferVolume(vb)
	})
	return vb
}

// referencedChunkRatio is the bytes of the chunks the map still names,
// divided by the live bytes. GC can delete only the chunks it does not name.
func referencedChunkRatio(t *testing.T, vb *viperblock.VB, liveBlocks uint64) float64 {
	t.Helper()
	chunks := map[uint64]struct{}{}
	for b := range liveBlocks {
		id, _, _, err := vb.LookupBlockToObject(b)
		require.NoError(t, err)
		chunks[id] = struct{}{}
	}
	return float64(len(chunks)) * 1024 / float64(liveBlocks)
}

// TestNBDScatteredOverwritesLeaveFewPartlyLiveChunks: a guest that writes
// a data set once and then overwrites scattered 4 KiB pages through the
// plugin ends with the map naming at most twice the live data in chunks.
func TestNBDScatteredOverwritesLeaveFewPartlyLiveChunks(t *testing.T) {
	const bs = 4096
	const liveBlocks = 4096
	vb := newGCVolume(t, t.TempDir(), 256<<20)
	conn := &ViperBlockConnection{vb: vb}
	rng := rand.New(rand.NewSource(11))

	want := make([]byte, liveBlocks*bs)
	rng.Read(want)
	require.NoError(t, conn.PWrite(want, 0, 0))
	require.NoError(t, conn.Flush(0))
	require.NoError(t, vb.DrainToBackend())

	page := make([]byte, bs)
	for range 8 {
		for range liveBlocks {
			b := rng.Int63n(liveBlocks)
			rng.Read(page)
			require.NoError(t, conn.PWrite(page, uint64(b)*bs, 0))
			copy(want[b*bs:], page)
		}
		require.NoError(t, conn.Flush(0))
		require.NoError(t, vb.DrainToBackend())
	}
	// Started after the writes, as the plugin starts it after New: a chunk
	// written before the first pass is old enough to move, so the test
	// needs no hour of wall time.
	vb.GCInterval = 5 * time.Millisecond
	vb.StartChunkGC()

	var ratio float64
	ok := assertEventually(func() bool {
		ratio = referencedChunkRatio(t, vb, liveBlocks)
		return ratio <= 2.0
	}, 10*time.Second)
	got := make([]byte, len(want))
	require.NoError(t, conn.PRead(got, 0, 0))
	require.True(t, bytes.Equal(want, got), "data read back differs")
	require.True(t, ok, "chunks named by the map / live data = %.2f, want at most 2.0", ratio)
}

// assertEventually polls cond until it is true or the timeout passes.
func assertEventually(cond func() bool, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		<-time.After(50 * time.Millisecond)
	}
}

func TestGCAllowedOnlyOnAVolumeOpenedForWrite(t *testing.T) {
	for _, c := range []struct {
		volume   string
		readonly bool
		want     bool
	}{
		{"vol-422c01799d082bc8a", false, true},
		{"vol-422c01799d082bc8a-efi", false, true},
		{"vol-422c01799d082bc8a", true, false},
		{"ami-496ba7a4432bfab71", false, false},
		{"snap-0a1b2c3d4e5f60718", false, false},
	} {
		require.Equal(t, c.want, gcAllowed(c.volume, c.readonly), "%s readonly=%v", c.volume, c.readonly)
	}
}

func TestCompactMaxBytesPerSecParsed(t *testing.T) {
	saved := compact_max_bytes_per_sec
	t.Cleanup(func() { compact_max_bytes_per_sec = saved })

	p := &ViperBlockPlugin{}
	require.NoError(t, p.Config("compact_max_bytes_per_sec", "4194304"))
	require.Equal(t, int64(4<<20), compact_max_bytes_per_sec)
	require.Error(t, p.Config("compact_max_bytes_per_sec", "0"))
	require.Error(t, p.Config("compact_max_bytes_per_sec", "fast"))
	require.Equal(t, int64(4<<20), compact_max_bytes_per_sec, "a refused value leaves the setting")
}
