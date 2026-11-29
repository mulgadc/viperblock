package viperblock

import (
	"bytes"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/mulgadc/bluebottle/pkg/masterkey"
	"github.com/mulgadc/viperblock/types"
	"github.com/mulgadc/viperblock/viperblock/backends/file"
	"github.com/stretchr/testify/require"
)

// benchWALVB opens a volume with the chosen WAL format and encryption, with
// the syncer and uploader off, so a benchmark measures its own calls only.
func benchWALVB(b *testing.B, sharded, encrypted bool) *VB {
	b.Helper()
	root := b.TempDir()
	name := "bench-walfmt"
	var key *masterkey.Key
	if encrypted {
		raw := bytes.Repeat([]byte{0x5a}, masterkey.MasterKeySize)
		aead, err := masterkey.NewAEAD(raw)
		require.NoError(b, err)
		key = &masterkey.Key{AEAD: aead, Fingerprint: masterkey.Fingerprint(raw)}
	}
	vb, err := New(&VB{
		VolumeName:        name,
		VolumeSize:        volumeSize,
		BaseDir:           filepath.Join(root, "viperblock"),
		MasterKey:         key,
		EncryptionEnabled: encrypted,
		WALSyncInterval:   -1,
		// No backpressure drain: the cases time WAL appends and syncs only.
		MaxPendingBytes: 1 << 40,
		Cache:             Cache{Config: CacheConfig{Size: 0}},
	}, FileBackend, file.FileConfig{VolumeName: name, VolumeSize: volumeSize, BaseDir: root})
	require.NoError(b, err)
	require.NoError(b, vb.Backend.Init())
	require.NoError(b, vb.SaveState())
	vb.StopChunkUploader()
	vb.UseShardedWAL = sharded
	if sharded {
		vb.ShardedWAL = NewShardedWAL(vb.WAL.BaseDir, vb.WAL.WALMagic)
		require.NoError(b, vb.OpenShardedWAL())
	} else {
		require.NoError(b, vb.OpenWAL(&vb.WAL, filepath.Join(vb.WAL.BaseDir,
			types.GetFilePath(types.FileTypeWALChunk, vb.WAL.WallNum.Load(), vb.GetVolume()))))
	}
	require.NoError(b, vb.OpenWAL(&vb.BlockToObjectWAL, filepath.Join(vb.BlockToObjectWAL.BaseDir,
		types.GetFilePath(types.FileTypeWALBlock, vb.BlockToObjectWAL.WallNum.Load(), vb.GetVolume()))))
	return vb
}

// BenchmarkWALFormat compares the single-file and sharded WAL, plain and
// encrypted, through WriteAt and Flush as a guest drives them, and the drain.
func BenchmarkWALFormat(b *testing.B) {
	silenceVBLogs()
	data := bytes.Repeat([]byte{0x92}, 4096)
	for _, encrypted := range []bool{false, true} {
		for _, sharded := range []bool{false, true} {
			arm := fmt.Sprintf("enc=%v/sharded=%v/", encrypted, sharded)

			// One caller writes 64 blocks, then flushes.
			b.Run(arm+"write64-flush", func(b *testing.B) {
				vb := benchWALVB(b, sharded, encrypted)
				b.SetBytes(64 * 4096)
				for b.Loop() {
					for j := range uint64(64) {
						if err := vb.WriteAt(j*4096, data); err != nil {
							b.Fatal(err)
						}
					}
					if err := vb.Flush(); err != nil {
						b.Fatal(err)
					}
				}
			})

			// Sixteen callers each write 4 KiB and flush, as concurrent guest
			// FLUSH requests do.
			b.Run(arm+"write4k-flush-x16", func(b *testing.B) {
				vb := benchWALVB(b, sharded, encrypted)
				var next atomic.Uint64
				b.SetBytes(4096)
				b.SetParallelism(1)
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						block := next.Add(1) % (volumeSize / 4096)
						if err := vb.WriteAt(block*4096, data); err != nil {
							b.Error(err)
							return
						}
						if err := vb.Flush(); err != nil {
							b.Error(err)
							return
						}
					}
				})
			})

			// Sixteen callers each write 64 KiB, then flush.
			b.Run(arm+"write64k-flush-x16", func(b *testing.B) {
				vb := benchWALVB(b, sharded, encrypted)
				payload := bytes.Repeat([]byte{0x92}, 16*4096)
				b.SetBytes(16 * int64(len(payload)))
				for b.Loop() {
					var wg sync.WaitGroup
					for w := range 16 {
						wg.Go(func() {
							if err := vb.WriteAt(uint64(w*len(payload)), payload); err != nil {
								b.Error(err)
								return
							}
							if err := vb.Flush(); err != nil {
								b.Error(err)
							}
						})
					}
					wg.Wait()
				}
			})

			// Drain 4 MiB of flushed writes into chunks.
			b.Run(arm+"drain-4MiB", func(b *testing.B) {
				vb := benchWALVB(b, sharded, encrypted)
				b.SetBytes(1024 * 4096)
				for b.Loop() {
					b.StopTimer()
					for j := range uint64(1024) {
						if err := vb.WriteAt(j*4096, data); err != nil {
							b.Fatal(err)
						}
					}
					if err := vb.Flush(); err != nil {
						b.Fatal(err)
					}
					b.StartTimer()
					if err := vb.WriteWALToChunk(true); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
