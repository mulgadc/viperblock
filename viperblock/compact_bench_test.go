package viperblock

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/mulgadc/viperblock/types"
	"github.com/stretchr/testify/require"
)

// BenchmarkInsertCoalescedAt4MExtents is the map install at the extent
// count of the busiest prod volume.
func BenchmarkInsertCoalescedAt4MExtents(b *testing.B) {
	const n = 4_000_000
	bt := buildBlockLookupFixture(n, benchRunLen)
	rng := rand.New(rand.NewPCG(5, 5))
	starts := make([]uint64, 1024)
	for i := range starts {
		starts[i] = uint64(rng.IntN(n)) * uint64(benchRunLen)
	}
	gcRefcount := make(map[types.ChunkRef]uint64)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		bt.mu.Lock()
		bt.insertCoalescedLocked(BlockLookup{
			StartBlock: starts[i%len(starts)],
			NumBlocks:  benchRunLen,
			SeqNums:    make([]uint64, benchRunLen),
		}, 4096, gcRefcount)
		bt.mu.Unlock()
	}
}

// BenchmarkMapVolumeIODuringGC is guest I/O on a format-2 volume full of
// sparse chunks while GC passes run back to back at the default settings.
func BenchmarkMapVolumeIODuringGC(b *testing.B) {
	for _, c := range []struct {
		name  string
		size  int
		write bool
	}{{"write4k", 4 << 10, true}, {"write1m", 1 << 20, true}, {"read4k", 4 << 10, false}} {
		for _, gc := range []bool{false, true} {
			b.Run(fmt.Sprintf("%s/gc=%v", c.name, gc), func(b *testing.B) {
				const blocks = 16384
				mv := newMapVolume(b, 256<<20, nil)
				vb, _ := mv.create(b, 5)
				rng := newTestRand(1)
				data := make([]byte, blocks*int(vb.BlockSize))
				rng.Read(data)
				require.NoError(b, vb.Write(0, data))
				require.NoError(b, vb.DrainToBackendCtx(context.Background()))
				page := make([]byte, vb.BlockSize)
				for range 8 {
					for range 2048 {
						require.NoError(b, vb.Write(uint64(rng.IntN(blocks)), page))
					}
					require.NoError(b, vb.DrainToBackendCtx(context.Background()))
				}

				ctx, cancel := context.WithCancel(context.Background())
				var wg sync.WaitGroup
				if gc {
					wg.Go(func() {
						for ctx.Err() == nil {
							mv.clock.advance(2 * time.Hour)
							vb.runGCSweep(ctx)
						}
					})
				}
				b.Cleanup(func() {
					cancel()
					wg.Wait()
				})

				buf := make([]byte, c.size)
				rng.Read(buf)
				span := blocks - c.size/int(vb.BlockSize)
				b.SetBytes(int64(c.size))
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					block := uint64(rng.IntN(span))
					if c.write {
						if err := vb.Write(block, buf); err != nil {
							b.Fatal(err)
						}
						if i%256 == 255 {
							if err := vb.DrainToBackendCtx(context.Background()); err != nil {
								b.Fatal(err)
							}
						}
						continue
					}
					if _, err := vb.ReadAt(block*uint64(vb.BlockSize), uint64(c.size)); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				cancel()
				wg.Wait()
			})
		}
	}
}
