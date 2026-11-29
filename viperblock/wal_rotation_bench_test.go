package viperblock

import (
	"bytes"
	"sync"
	"sync/atomic"
	"testing"
)

// BenchmarkChunkWALRotation measures flushes that overlap opening the next
// WAL generation: serial write, flush and rotate, and eight flushers that
// each rotate every 64th flush.
func BenchmarkChunkWALRotation(b *testing.B) {
	silenceVBLogs()
	data := bytes.Repeat([]byte{0x5c}, 4096)
	b.Run("serial", func(b *testing.B) {
		vb := setupBenchVB(b, false)
		b.ResetTimer()
		for i := range b.N {
			if err := vb.WriteAt(uint64(i%64)*4096, data); err != nil {
				b.Fatal(err)
			}
			if err := vb.Flush(); err != nil {
				b.Fatal(err)
			}
			if _, _, err := vb.rotateChunkWAL(true); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("flushers=8", func(b *testing.B) {
		vb := setupBenchVB(b, false)
		var next atomic.Int64
		var wg sync.WaitGroup
		b.ResetTimer()
		for range 8 {
			wg.Go(func() {
				for {
					n := next.Add(1)
					if n > int64(b.N) {
						return
					}
					if err := vb.WriteAt(uint64(n%1024)*4096, data); err != nil {
						b.Error(err)
						return
					}
					if err := vb.Flush(); err != nil {
						b.Error(err)
						return
					}
					if n%64 == 0 {
						if _, _, err := vb.rotateChunkWAL(true); err != nil {
							b.Error(err)
							return
						}
					}
				}
			})
		}
		wg.Wait()
	})
}
