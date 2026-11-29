package s3

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
)

// BenchmarkGateFailoverOverhead compares concurrent 4 MiB writes and reads
// through one live gate with and without a fallback list.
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
			var n atomic.Int64
			b.SetBytes(int64(2 * len(body)))
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					key := fmt.Sprintf("chunks/%d", n.Add(1))
					if err := backend.WriteKeyCtx(context.Background(), key, body); err != nil {
						b.Error(err)
						return
					}
					if _, err := backend.ReadKeyCtx(context.Background(), key); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}
