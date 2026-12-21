package viperblock

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// readHeadSet reads the newest head of mv and its map objects with the
// exported functions, as a backup tool does.
func readHeadSet(t *testing.T, mv *mapVolume, reader *VB) (string, []byte, [][]byte) {
	t.Helper()
	key, head, err := reader.ReadNewestMapHead(t.Context())
	require.NoError(t, err)
	objKeys, err := MapHeadObjects(mv.name, key, head)
	require.NoError(t, err)
	objects := make([][]byte, 0, len(objKeys))
	for _, k := range objKeys {
		data, err := os.ReadFile(filepath.Join(mv.root, filepath.FromSlash(k)))
		require.NoError(t, err)
		objects = append(objects, data)
	}
	return key, head, objects
}

func loadedChunkKeys(t *testing.T, vb *VB) []string {
	t.Helper()
	vb.BlocksToObject.mu.RLock()
	defer vb.BlocksToObject.mu.RUnlock()
	var keys []string
	vb.BlocksToObject.lookup.scan(func(r BlockLookup) bool {
		keys = append(keys, r.chunkRef().Key(vb.VolumeName))
		return true
	})
	slices.Sort(keys)
	return slices.Compact(keys)
}

func backendFiles(t *testing.T, mv *mapVolume) []string {
	t.Helper()
	var out []string
	require.NoError(t, filepath.WalkDir(filepath.Join(mv.root, mv.name), func(path string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			out = append(out, path)
		}
		return err
	}))
	return out
}

func TestMapChunksMatchesTheOpenedMap(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, _ := mv.create(t, 5)
	bases := make(chan struct{}, 4)
	vb.mapChain.afterBase = func() { bases <- struct{}{} }

	writeDrain(t, vb, 0, randomBlockData(1))
	writeDrain(t, vb, 1, randomBlockData(1))
	mv.clock.advance(mapBaseMaxAge)
	writeDrain(t, vb, 2, randomBlockData(1))
	<-bases
	before := loadedChunkKeys(t, vb)
	writeDrain(t, vb, 0, randomBlockData(1))
	writeDrain(t, vb, 3, randomBlockData(1))
	vb.Detach()

	reader, _ := mv.engine(t, 0)
	key, head, objects := readHeadSet(t, mv, reader)
	objKeys, err := MapHeadObjects(mv.name, key, head)
	require.NoError(t, err)
	require.Len(t, objKeys, 3, "a base and the two deltas above it")
	assert.Contains(t, objKeys[0], "/"+mapBasePrefix)
	assert.Contains(t, objKeys[1], "/"+mapDeltaPrefix)
	got, err := MapChunks(mv.name, key, head, objects)
	require.NoError(t, err)
	before0 := before[0]

	re, _, err := mv.open(t, 6)
	require.NoError(t, err)
	assert.Equal(t, loadedChunkKeys(t, re), got)
	assert.NotContains(t, got, before0, "a chunk that a later delta replaces is not named")
	assert.Len(t, got, 4)
}

func TestReadNewestMapHeadCrossesAFailedHeadPut(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, fb := mv.create(t, 5)
	writeDrain(t, vb, 0, randomBlockData(1))
	require.NoError(t, vb.Write(1, randomBlockData(1)))
	fb.failHead.Store(true)
	require.Error(t, vb.DrainToBackendCtx(context.Background()))
	fb.failHead.Store(false)
	writeDrain(t, vb, 2, randomBlockData(1))
	vb.Detach()

	heads := mv.mapKeys(t, mapHeadPrefix)
	newest := heads[len(heads)-1]
	_, last, _ := parseMapObjectKey(newest, mapHeadPrefix)
	_, prev, _ := parseMapObjectKey(heads[len(heads)-2], mapHeadPrefix)
	require.Greater(t, last, prev+1, "the failed PUT used a head number")

	reader, _ := mv.engine(t, 0)
	reader.Backend = omitMapEpochFromList{Backend: reader.Backend}
	files := backendFiles(t, mv)
	key, _, err := reader.ReadNewestMapHead(t.Context())
	require.NoError(t, err)
	assert.Equal(t, mv.name+"/"+newest, key)
	assert.Equal(t, files, backendFiles(t, mv), "the read writes and deletes nothing")
}

func TestMapDecodersRejectDamagedObjects(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	vb, _ := mv.create(t, 5)
	writeDrain(t, vb, 0, randomBlockData(1))
	writeDrain(t, vb, 1, randomBlockData(1))
	vb.Detach()
	reader, _ := mv.engine(t, 0)
	key, head, objects := readHeadSet(t, mv, reader)

	flip := func(b []byte) []byte {
		out := slices.Clone(b)
		out[len(out)/2] ^= 0xFF
		return out
	}
	_, err := MapHeadObjects(mv.name, key, flip(head))
	require.ErrorIs(t, err, ErrMapObjectCorrupt, "changed head byte")
	_, err = MapHeadObjects("vol-other", strings.Replace(key, mv.name, "vol-other", 1), head)
	require.ErrorIs(t, err, ErrMapObjectCorrupt, "head of another volume")

	last := len(objects) - 1
	for name, damaged := range map[string][]byte{
		"changed byte": flip(objects[last]),
		"wrong size":   objects[last][:len(objects[last])-1],
	} {
		t.Run(name, func(t *testing.T) {
			objs := slices.Clone(objects)
			objs[last] = damaged
			_, err := MapChunks(mv.name, key, head, objs)
			require.ErrorIs(t, err, ErrMapObjectCorrupt)
		})
	}
}
