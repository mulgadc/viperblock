package viperblock

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
)

// BenchmarkSnapshotGC_Sweep times one overwrite, drain and sweep on a
// format-2 volume with N snapshots of its own, reclaim on.
func BenchmarkSnapshotGC_Sweep(b *testing.B) {
	for _, own := range []int{0, 1, 10} {
		b.Run(fmt.Sprintf("own=%d", own), func(b *testing.B) {
			mv := newMapVolume(b, volumeSize, nil)
			vb, _ := mv.create(b, 5)
			vb.GCSnapshotReclaim = true
			ctx := context.Background()
			for i := range own {
				data := randomBlockData(4)
				benchWriteDrain(b, vb, uint64(i%8)*4, data)
				_, err := mv.snapshotterTB(b).CreateSnapshot(fmt.Sprintf("snap-bench-%d", i))
				if err != nil {
					b.Fatal(err)
				}
			}
			data := randomBlockData(1)
			vb.runGCSweep(ctx)
			b.ResetTimer()
			for b.Loop() {
				benchWriteDrain(b, vb, 0, data)
				vb.runGCSweep(ctx)
			}
		})
	}
}

// BenchmarkSnapshotGC_BuildPins times one rebuild of the snapshot view, with
// one snapshot of this volume and F snapshots of other volumes.
func BenchmarkSnapshotGC_BuildPins(b *testing.B) {
	for _, foreign := range []int{0, 1000} {
		b.Run(fmt.Sprintf("foreign=%d", foreign), func(b *testing.B) {
			mv := newMapVolume(b, volumeSize, nil)
			vb, _ := mv.create(b, 5)
			vb.GCSnapshotReclaim = true
			benchWriteDrain(b, vb, 0, randomBlockData(4))
			if _, err := mv.snapshotterTB(b).CreateSnapshot("snap-own"); err != nil {
				b.Fatal(err)
			}
			cfg, err := json.Marshal(SnapshotState{SourceVolumeName: "vol-other"})
			if err != nil {
				b.Fatal(err)
			}
			for i := range foreign {
				writeRawTB(b, mv, fmt.Sprintf("snap-other-%05d", i), "config.json", cfg)
			}
			ctx := context.Background()
			marker, err := vb.readSnapshotMarker(ctx)
			if err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for b.Loop() {
				if _, err := vb.buildGCPins(ctx, marker, gcPinSet{}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
