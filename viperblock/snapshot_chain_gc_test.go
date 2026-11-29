package viperblock

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// chainRegion is the size, in blocks, of each region a chain level writes.
const chainRegion = 4

// chainNode is one volume or snapshot of the chain A, S1, B, S2, C, S3.
type chainNode struct {
	name   string
	volume bool
	// refs are the nodes whose chunks this node's data uses.
	refs []string
	// base is the snapshot a clone was made from, or the volume a snapshot
	// was taken of.
	base string
}

var chainNodes = []chainNode{
	{name: "S1", base: "A", refs: []string{"A"}},
	{name: "B", volume: true, base: "S1", refs: []string{"A"}},
	{name: "S2", base: "B", refs: []string{"A", "B"}},
	{name: "C", volume: true, base: "S2", refs: []string{"A", "B"}},
	{name: "S3", base: "C", refs: []string{"A", "B", "C"}},
}

// chainDeleteSets returns every set of chain nodes whose deletion does not by
// itself remove chunks a survivor uses: a volume goes only with every node
// that uses its chunks. guarded reports whether Spinifex's delete guards
// allow the set: a volume with snapshots, and a snapshot with clones, stay.
func chainDeleteSets() (sets [][]string, guarded []bool) {
	n := len(chainNodes)
	for mask := range 1 << n {
		var set []string
		for i := range n {
			if mask&(1<<i) != 0 {
				set = append(set, chainNodes[i].name)
			}
		}
		valid, permitted := true, true
		for _, node := range chainNodes {
			if !slices.Contains(set, node.name) {
				continue
			}
			for _, other := range chainNodes {
				if slices.Contains(set, other.name) {
					continue
				}
				if node.volume && slices.Contains(other.refs, node.name) {
					valid = false
				}
				if other.base == node.name {
					permitted = false
				}
			}
		}
		if valid {
			sets = append(sets, set)
			guarded = append(guarded, permitted)
		}
	}
	return sets, guarded
}

// chain is a built A -> S1 -> B -> S2 -> C -> S3 chain and its expected data.
type chain struct {
	mv      *mapVolume
	vols    map[string]*VB
	names   map[string]string
	content map[string][]byte
}

func (c *chain) volumeOf(t *testing.T, node string, epoch uint64, from string) *VB {
	t.Helper()
	mv := &mapVolume{root: c.mv.root, name: c.names[node], size: c.mv.size, clock: c.mv.clock}
	vb, _ := mv.engine(t, epoch)
	if from != "" {
		require.NoError(t, vb.OpenFromSnapshot(c.names[from]))
	}
	require.NoError(t, vb.InitMapDeltaCtx(context.Background(), true))
	require.NoError(t, vb.SaveState())
	openMapWALs(t, vb)
	return vb
}

func (c *chain) write(t *testing.T, node string, region uint64) {
	t.Helper()
	data := randomBlockData(chainRegion)
	writeDrain(t, c.vols[node], region*chainRegion, data)
	copy(c.content[node][region*chainRegion*uint64(DefaultBlockSize):], data)
}

func (c *chain) snapshot(t *testing.T, node, of string) {
	t.Helper()
	mv := &mapVolume{root: c.mv.root, name: c.names[of], size: c.mv.size, clock: c.mv.clock}
	_, err := mv.snapshotter(t).CreateSnapshot(c.names[node])
	require.NoError(t, err)
	c.content[node] = bytes.Clone(c.content[of])
}

// newChain builds the chain. Each level writes its own regions and keeps the
// regions it inherits, so every snapshot names chunks of each ancestor.
func newChain(t *testing.T, reclaim bool) *chain {
	t.Helper()
	mv := newMapVolume(t, volumeSize, nil)
	c := &chain{mv: mv, vols: map[string]*VB{}, content: map[string][]byte{}, names: map[string]string{
		"A": mv.name, "S1": "snap-chain-s1", "B": "vol-chain-b", "S2": "snap-chain-s2", "C": "vol-chain-c", "S3": "snap-chain-s3",
	}}
	size := 4 * chainRegion * uint64(DefaultBlockSize)

	c.vols["A"] = c.volumeOf(t, "A", 2, "")
	c.content["A"] = make([]byte, size)
	c.write(t, "A", 0)
	c.write(t, "A", 1)
	c.snapshot(t, "S1", "A")

	c.vols["B"] = c.volumeOf(t, "B", 2, "S1")
	c.content["B"] = bytes.Clone(c.content["S1"])
	c.write(t, "B", 1)
	c.write(t, "B", 2)
	c.snapshot(t, "S2", "B")

	c.vols["C"] = c.volumeOf(t, "C", 2, "S2")
	c.content["C"] = bytes.Clone(c.content["S2"])
	c.write(t, "C", 2)
	c.write(t, "C", 3)
	c.snapshot(t, "S3", "C")

	for _, vb := range c.vols {
		vb.GCSnapshotReclaim = reclaim
	}
	return c
}

// runChainCase deletes set, makes every surviving volume overwrite the
// regions it wrote and sweep, then checks every survivor reads its data.
func runChainCase(t *testing.T, reclaim bool, set []string) (failures []string, reclaimed map[string]int) {
	t.Helper()
	c := newChain(t, reclaim)
	// Descendants go first, the order Spinifex's guards allow.
	for _, node := range slices.Backward(set) {
		require.NoError(t, os.RemoveAll(filepath.Join(c.mv.root, c.names[node])))
	}
	own := map[string][]uint64{"A": {0, 1}, "B": {1, 2}, "C": {2, 3}}
	reclaimed = map[string]int{}
	for _, vol := range []string{"A", "B", "C"} {
		if slices.Contains(set, vol) {
			continue
		}
		before := c.chunkFiles(t, vol)
		for _, region := range own[vol] {
			c.write(t, vol, region)
		}
		garbage := c.chunkFiles(t, vol)
		for _, region := range own[vol] {
			c.write(t, vol, region)
		}
		c.mv.sweepPastDeferral(t, c.vols[vol])
		after := c.chunkFiles(t, vol)
		for name := range garbage {
			if _, old := before[name]; !old {
				if _, kept := after[name]; !kept {
					reclaimed[vol]++
				}
			}
		}
	}

	size := uint64(len(c.content["A"]))
	for _, node := range []string{"A", "S1", "B", "S2", "C", "S3"} {
		if slices.Contains(set, node) {
			continue
		}
		var got []byte
		var err error
		if vb, ok := c.vols[node]; ok {
			got, err = vb.ReadAt(0, size)
		} else {
			clone := cloneGCTestVB(t, c.vols["A"], c.names[node], "vol-restore-"+strings.ToLower(node), false)
			got, err = clone.ReadAt(0, size)
		}
		switch {
		case err != nil && !errors.Is(err, ErrZeroBlock):
			failures = append(failures, fmt.Sprintf("%s: read failed: %v", node, err))
		case !bytes.Equal(got, c.content[node]):
			failures = append(failures, fmt.Sprintf("%s: data differs", node))
		}
	}
	return failures, reclaimed
}

func (c *chain) chunkFiles(t *testing.T, node string) map[string]struct{} {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(c.mv.root, c.names[node], "chunks"))
	require.NoError(t, err)
	out := map[string]struct{}{}
	for _, e := range entries {
		out[e.Name()] = struct{}{}
	}
	return out
}

// Verifies: ADR-0003:S7. Every delete set Spinifex's guards allow leaves each
// survivor of a three-deep chain readable after GC, with reclaim on or off.
func TestSnapshotChainGC_GuardedDeletesKeepEverySurvivor(t *testing.T) {
	sets, guarded := chainDeleteSets()
	for _, reclaim := range []bool{false, true} {
		for i, set := range sets {
			if !guarded[i] {
				continue
			}
			t.Run(fmt.Sprintf("reclaim=%v/delete=%v", reclaim, set), func(t *testing.T) {
				failures, reclaimed := runChainCase(t, reclaim, set)
				require.Empty(t, failures, "ADR-0003:S7: GC deleted data a survivor of the chain needs; check the snapshot view in snapshot_gc.go")
				ownSnapshot := map[string]string{"A": "S1", "B": "S2", "C": "S3"}
				for _, vol := range []string{"A", "B", "C"} {
					if slices.Contains(set, vol) {
						continue
					}
					if reclaim || slices.Contains(set, ownSnapshot[vol]) {
						require.Positive(t, reclaimed[vol], "volume %s must reclaim its overwritten chunks", vol)
					} else {
						require.Zero(t, reclaimed[vol], "volume %s has a snapshot, so with reclaim off GC stays latched", vol)
					}
				}
			})
		}
	}
}

// Delete sets the guards refuse. They record which survivors GC alone keeps,
// with no caller guard; skipped unless VIPERBLOCK_CHAIN_UNGUARDED=1.
func TestSnapshotChainGC_UnguardedDeletes(t *testing.T) {
	if os.Getenv("VIPERBLOCK_CHAIN_UNGUARDED") != "1" {
		t.Skip("characterisation only: set VIPERBLOCK_CHAIN_UNGUARDED=1")
	}
	sets, guarded := chainDeleteSets()
	for _, reclaim := range []bool{false, true} {
		for i, set := range sets {
			if guarded[i] {
				continue
			}
			failures, reclaimed := runChainCase(t, reclaim, set)
			t.Logf("reclaim=%v delete=%v reclaimed=%v failures=%v", reclaim, set, reclaimed, failures)
		}
	}
}

// Verifies: ADR-0003:S7. A snapshot of a clone in progress during the source
// volume's first sweep keeps its inherited chunks: the clone's base snapshot
// still names them.
func TestSnapshotChainGC_DescendantSnapshotInFlightDuringSourceSweep(t *testing.T) {
	for _, reclaim := range []bool{false, true} {
		t.Run(fmt.Sprintf("reclaim=%v", reclaim), func(t *testing.T) {
			mv := newMapVolume(t, volumeSize, nil)
			c := &chain{mv: mv, vols: map[string]*VB{}, content: map[string][]byte{}, names: map[string]string{
				"A": mv.name, "S1": "snap-race-s1", "B": "vol-race-b", "S2": "snap-race-s2",
			}}
			c.vols["A"] = c.volumeOf(t, "A", 2, "")
			c.vols["A"].GCSnapshotReclaim = reclaim
			c.content["A"] = make([]byte, 4*chainRegion*uint64(DefaultBlockSize))
			c.write(t, "A", 0)
			c.write(t, "A", 1)
			c.snapshot(t, "S1", "A")
			c.vols["B"] = c.volumeOf(t, "B", 2, "S1")
			c.content["B"] = bytes.Clone(c.content["S1"])
			c.write(t, "B", 1)
			want := bytes.Clone(c.content["B"])

			mvB := &mapVolume{root: mv.root, name: c.names["B"], size: mv.size, clock: mv.clock}
			release, done := mvB.gatedSnapshot(t, c.names["S2"])
			var releaseOnce sync.Once
			releaseS2 := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(releaseS2)
			before := c.chunkFiles(t, "A")
			c.write(t, "A", 0)
			c.write(t, "A", 1)
			garbage := c.chunkFiles(t, "A")
			c.write(t, "A", 0)
			c.write(t, "A", 1)
			mv.sweepPastDeferral(t, c.vols["A"])
			after := c.chunkFiles(t, "A")
			swept := 0
			for name := range garbage {
				_, old := before[name]
				if _, kept := after[name]; !old && !kept {
					swept++
				}
			}
			if reclaim {
				require.Positive(t, swept, "with reclaim on, A reclaims its own garbage while the clone's snapshot is in flight")
			}
			releaseS2()
			require.NoError(t, <-done)

			c.write(t, "A", 0)
			mv.sweepPastDeferral(t, c.vols["A"])
			restore := cloneGCTestVB(t, c.vols["A"], c.names["S2"], "vol-race-restore", false)
			got, err := restore.ReadAt(0, uint64(len(want)))
			if err != nil {
				require.ErrorIs(t, err, ErrZeroBlock)
			}
			require.Equal(t, want, got, "ADR-0003:S7: the snapshot of the clone must restore byte for byte")
		})
	}
}

// Verifies: ADR-0003:S7. With reclaim on, a chunk a snapshot pinned is kept
// while the snapshot exists, and reclaimed after the snapshot is deleted and
// the volume reopens.
func TestSnapshotChainGC_DeletedSnapshotPinReclaimedAfterReopen(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, _ := mv.create(t, 2)
	vb.GCSnapshotReclaim = true
	writeDrain(t, vb, 0, randomBlockData(chainRegion))
	pinned := chunkIDsOf(t, vb)
	_, err := mv.snapshotter(t).CreateSnapshot("snap-pin")
	require.NoError(t, err)

	writeDrain(t, vb, 0, randomBlockData(chainRegion))
	mv.sweepPastDeferral(t, vb)
	assertAllPresent(t, vb, mv.name, pinned)

	require.NoError(t, os.RemoveAll(filepath.Join(mv.root, "snap-pin")))
	vb.Detach()
	re, _, err := mv.open(t, 3)
	require.NoError(t, err)
	re.GCSnapshotReclaim = true
	writeDrain(t, re, 0, randomBlockData(chainRegion))
	mv.sweepPastDeferral(t, re)
	assertAllGone(t, re, mv.name, pinned)
}

// Verifies: ADR-0003:S7. With two snapshots, deleting one releases only the
// chunks it alone pinned: after a reopen they are reclaimed, and the chunks
// the surviving snapshot names stay, so it still restores.
func TestSnapshotChainGC_DeletingOneOfTwoSnapshotsReleasesOnlyItsChunks(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, _ := mv.create(t, 2)
	vb.GCSnapshotReclaim = true
	first := randomBlockData(chainRegion)
	writeDrain(t, vb, 0, first)
	keptByS1 := chunkIDsOf(t, vb)
	_, err := mv.snapshotter(t).CreateSnapshot("snap-keep")
	require.NoError(t, err)
	writeDrain(t, vb, 0, randomBlockData(chainRegion))
	onlyS2 := chunkIDsOf(t, vb)
	_, err = mv.snapshotter(t).CreateSnapshot("snap-drop")
	require.NoError(t, err)
	writeDrain(t, vb, 0, randomBlockData(chainRegion))
	mv.sweepPastDeferral(t, vb)
	assertAllPresent(t, vb, mv.name, keptByS1)
	assertAllPresent(t, vb, mv.name, onlyS2)

	require.NoError(t, os.RemoveAll(filepath.Join(mv.root, "snap-drop")))
	writeDrain(t, vb, 0, randomBlockData(chainRegion))
	mv.sweepPastDeferral(t, vb)
	assertAllPresent(t, vb, mv.name, onlyS2)
	vb.Detach()
	re, _, err := mv.open(t, 3)
	require.NoError(t, err)
	re.GCSnapshotReclaim = true
	writeDrain(t, re, 0, randomBlockData(chainRegion))
	mv.sweepPastDeferral(t, re)
	assertAllGone(t, re, mv.name, onlyS2)
	assertAllPresent(t, re, mv.name, keptByS1)
	cloneReads(t, mv, re, "snap-keep", "vol-keep-restore", first)
}
