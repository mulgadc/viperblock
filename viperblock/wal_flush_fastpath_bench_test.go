package viperblock

import (
	"bytes"
	"fmt"
	"testing"
)

// BenchmarkShardedSmallFlush is one writer that writes 1, 2 or 4 blocks in
// distinct shards and flushes, as a guest that fsyncs after each write does.
func BenchmarkShardedSmallFlush(b *testing.B) {
	silenceVBLogs()
	data := bytes.Repeat([]byte{0x92}, 4096)
	for _, encrypted := range []bool{false, true} {
		for _, sharded := range []bool{false, true} {
			for _, blocks := range []int{1, 2, 4} {
				b.Run(fmt.Sprintf("enc=%v/sharded=%v/blocks=%d", encrypted, sharded, blocks), func(b *testing.B) {
					vb := benchWALVB(b, sharded, encrypted)
					b.SetBytes(int64(blocks * len(data)))
					b.ReportAllocs()
					b.ResetTimer()
					for i := range b.N {
						for k := range blocks {
							block := uint64(i%64)*NumShards + uint64(k)
							if err := vb.WriteAt(block*uint64(vb.BlockSize), data); err != nil {
								b.Fatal(err)
							}
						}
						if err := vb.Flush(); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		}
	}
}
