package s3

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/mulgadc/viperblock/types"
)

// benchChunks bounds the fixture: writes cycle over this many chunk keys, so
// the fake store holds at most this many 4 MiB objects.
const benchChunks = 32

// BenchmarkGateFailoverOverhead compares concurrent 4 MiB chunk writes and
// 64 KiB ranged chunk reads through one live gate, with and without a
// fallback list.
func BenchmarkGateFailoverOverhead(b *testing.B) {
	for _, withFallback := range []bool{false, true} {
		b.Run(fmt.Sprintf("fallback=%t", withFallback), func(b *testing.B) {
			store := &objectStore{objects: map[string][]byte{}}
			local := newFakeGate(b, store)
			var fallbacks []string
			if withFallback {
				fallbacks = []string{newFakeGate(b, store).URL}
			}
			backend, err := New(S3Config{
				VolumeName: "vol-bench", Bucket: "bucket", Region: "us-east-1",
				AccessKey: "a", SecretKey: "s", Host: local.URL, FallbackHosts: fallbacks,
			})
			if err != nil {
				b.Fatal(err)
			}
			if err := backend.InitReadOnlyCtx(context.Background()); err != nil {
				b.Fatal(err)
			}
			body := make([]byte, 4<<20)
			for i := range benchChunks {
				if err := backend.WriteCtx(context.Background(), types.FileTypeChunk, uint64(i), nil, &body); err != nil {
					b.Fatal(err)
				}
			}
			var n atomic.Uint64
			b.SetBytes(int64(len(body)) + 64<<10)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					id := n.Add(1) % benchChunks
					if err := backend.WriteCtx(context.Background(), types.FileTypeChunk, id, nil, &body); err != nil {
						b.Error(err)
						return
					}
					if _, err := backend.ReadCtx(context.Background(), types.FileTypeChunk, id, 1<<20, 64<<10); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}
