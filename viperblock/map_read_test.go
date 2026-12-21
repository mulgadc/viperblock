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
	base := loadedChunkKeys(t, vb)
	writeDrain(t, vb, 0, randomBlockData(1))
	first := slices.DeleteFunc(loadedChunkKeys(t, vb), func(k string) bool { return slices.Contains(base, k) })
	require.Len(t, first, 1)
	writeDrain(t, vb, 0, randomBlockData(1))
	vb.Detach()

	reader, _ := mv.engine(t, 0)
	key, head, objects := readHeadSet(t, mv, reader)
	objKeys, err := MapHeadObjects(mv.name, key, head)
	require.NoError(t, err)
	require.Len(t, objKeys, 3, "a base and the two deltas above it")
	assert.Contains(t, objKeys[0], "/"+mapBasePrefix)
	assert.Contains(t, objKeys[1], "/"+mapDeltaPrefix)
	assert.Contains(t, objKeys[2], "/"+mapDeltaPrefix)
	assert.Less(t, objKeys[1], objKeys[2], "the deltas are in commit order")
	got, err := MapChunks(mv.name, key, head, objects)
	require.NoError(t, err)

	re, _, err := mv.open(t, 6)
	require.NoError(t, err)
	assert.Equal(t, loadedChunkKeys(t, re), got)
	assert.NotContains(t, got, base[0], "a chunk that a delta replaces is not named")
	assert.NotContains(t, got, first[0], "a chunk that a later delta replaces is not named")
	assert.Len(t, got, 3)
}

func TestMapChunksNamesTheQualifiedChunkFiles(t *testing.T) {
	mv := newMapVolume(t, volumeSize, nil)
	seed, _ := mv.create(t, 5)
	seed.Detach()
	vb := claimQualified(t, mv, 6)
	writeDrain(t, vb, 0, randomBlockData(1))
	writeDrain(t, vb, 1, randomBlockData(1))
	vb.Detach()

	entries, err := os.ReadDir(filepath.Join(mv.root, mv.name, "chunks"))
	require.NoError(t, err)
	var files []string
	for _, e := range entries {
		files = append(files, mv.name+"/chunks/"+e.Name())
	}
	require.Len(t, files, 2, "one chunk file for each drain")
	reader, _ := mv.engine(t, 0)
	key, head, objects := readHeadSet(t, mv, reader)
	got, err := MapChunks(mv.name, key, head, objects)
	require.NoError(t, err)
	assert.Equal(t, files, got)
	for _, k := range got {
		assert.Regexp(t, `/chunks/chunk\.\d{20}\.\d{20}\.bin$`, k, "a qualified key holds the chunk epoch")
	}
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

	want, err := os.ReadFile(filepath.Join(mv.root, mv.name, filepath.FromSlash(newest)))
	require.NoError(t, err)
	reader, _ := mv.engine(t, 0)
	reader.Backend = hideKeyFromList{omitMapEpochFromList: omitMapEpochFromList{Backend: reader.Backend, epoch: ^uint64(0)}, key: mv.name + "/" + newest}
	files := backendFiles(t, mv)
	key, got, err := reader.ReadNewestMapHead(t.Context())
	require.NoError(t, err)
	assert.Equal(t, mv.name+"/"+newest, key, "only the authority lookup names the head after the gap")
	assert.Equal(t, want, got)
	assert.Equal(t, files, backendFiles(t, mv), "the read writes and deletes nothing")
}

// hideKeyFromList drops key from LIST, as a replica that ends before it does.
// The authority lookup and reads by key still find it.
type hideKeyFromList struct {
	omitMapEpochFromList

	key string
}

func (b hideKeyFromList) ListObjectsCtx(ctx context.Context, prefix string) ([]string, error) {
	keys, err := b.omitMapEpochFromList.ListObjectsCtx(ctx, prefix)
	return slices.DeleteFunc(keys, func(k string) bool { return k == b.key || strings.HasSuffix(b.key, "/"+k) }), err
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
