package viperblock

import (
	"context"
	"fmt"
	"hash/crc32"
	"slices"

	"github.com/mulgadc/bluebottle/pkg/safecast"
	"github.com/mulgadc/viperblock/types"
)

// ReadNewestMapHead returns the backend key and bytes of the newest head,
// found as the open finds it. It writes, deletes and claims nothing.
func (vb *VB) ReadNewestMapHead(ctx context.Context) (string, []byte, error) {
	head, data, err := vb.readLatestMapHead(ctx)
	if err != nil {
		return "", nil, err
	}
	return vb.VolumeName + "/" + mapObjectKey(mapHeadPrefix, head[0], head[1]), data, nil
}

// MapHeadObjects decodes a format-2 head and returns the backend keys of the
// base and deltas it names, base first.
func MapHeadObjects(volume, headKey string, head []byte) ([]string, error) {
	h, err := parseMapHeadObject(volume, headKey, head)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, 1+len(h.Deltas))
	keys = append(keys, volume+"/"+h.Base.key(mapBasePrefix))
	for _, d := range h.Deltas {
		keys = append(keys, volume+"/"+d.key(mapDeltaPrefix))
	}
	return keys, nil
}

// MapChunks checks each object, in the order MapHeadObjects returns, against
// the size and CRC the head records, applies them as the open does, and
// returns the sorted backend keys of the chunks the resulting map names.
func MapChunks(volume, headKey string, head []byte, objects [][]byte) ([]string, error) {
	h, err := parseMapHeadObject(volume, headKey, head)
	if err != nil {
		return nil, err
	}
	refs := append([]mapObjRef{h.Base}, h.Deltas...)
	if len(objects) != len(refs) {
		return nil, fmt.Errorf("map: %d objects for a head that names %d", len(objects), len(refs))
	}
	var m BlocksToObject
	for i, ref := range refs {
		kind, prefix := mapKindDelta, mapDeltaPrefix
		if i == 0 {
			kind, prefix = mapKindBase, mapBasePrefix
		}
		runs, err := decodeMapObject(volume, prefix, kind, ref, objects[i])
		if err != nil {
			return nil, err
		}
		for _, r := range runs {
			if i == 0 {
				m.lookup.set(r)
				continue
			}
			// The stride scales object offsets only; the chunk of each run is the same.
			m.insertCoalescedLocked(r, 1, nil)
		}
	}
	seen := make(map[types.ChunkRef]struct{})
	m.lookup.scan(func(r BlockLookup) bool {
		seen[r.chunkRef()] = struct{}{}
		return true
	})
	keys := make([]string, 0, len(seen))
	for ref := range seen {
		keys = append(keys, ref.Key(volume))
	}
	slices.Sort(keys)
	return keys, nil
}

func parseMapHeadObject(volume, headKey string, head []byte) (mapHead, error) {
	epoch, id, ok := parseMapObjectKey(headKey, mapHeadPrefix)
	if !ok || headKey != volume+"/"+mapObjectKey(mapHeadPrefix, epoch, id) {
		return mapHead{}, fmt.Errorf("%w: head key %q is not of volume %q", ErrMapObjectCorrupt, headKey, volume)
	}
	version, err := requiredMapObjectVersion(head)
	if err != nil {
		return mapHead{}, err
	}
	body, err := unframeMapObjectVersion(head, mapKindHead, version, volume, epoch, id)
	if err != nil {
		return mapHead{}, err
	}
	return decodeMapHead(body)
}

// decodeMapObject is readMapRuns on bytes the caller already holds.
func decodeMapObject(volume, prefix string, kind byte, ref mapObjRef, data []byte) ([]BlockLookup, error) {
	if safecast.IntToUint32(len(data)) != ref.Size || crc32.Checksum(data, crc32cTable) != ref.CRC {
		return nil, fmt.Errorf("%w: %s digest", ErrMapObjectCorrupt, ref.key(prefix))
	}
	version, err := requiredMapObjectVersion(data)
	if err != nil {
		return nil, err
	}
	body, err := unframeMapObjectVersion(data, kind, version, volume, ref.Epoch, ref.ID)
	if err != nil {
		return nil, err
	}
	return decodeMapRunsVersion(body, version)
}
