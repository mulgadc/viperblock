package viperblock

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"time"

	"github.com/mulgadc/viperblock/types"
)

// snapPrefix is the top-level key prefix every CreateSnapshot writes a
// snapshot's checkpoint and config.json under, and the same prefix
// spinifex's DescribeSnapshots scans with a bucket-wide ListObjectsV2.
const snapPrefix = "snap-"

// errSnapshotInProgress reports a snapshot of this volume that has not yet
// written its config.json. A sweep skips until it commits or is deleted.
var errSnapshotInProgress = errors.New("a snapshot of this volume is in progress")

// snapshotMarker is the payload of a volume's snapshots.marker object and of
// the intent record under a snapshot's own prefix. Readers of the volume
// marker compare its bytes; SourceVolumeName shows a writer that also writes
// the intent record.
type snapshotMarker struct {
	SnapshotID       string    `json:"SnapshotID"`
	SourceVolumeName string    `json:"SourceVolumeName,omitempty"`
	CreatedAt        time.Time `json:"CreatedAt"`
}

// gcPinSet is what a sweep knows about this volume's snapshots: the chunks
// they name, the volume marker it was built under, the creation time of each
// snapshot already read, and how many are snapshots of this volume. A built
// set is never changed, only replaced, so a sweep may keep using one it holds.
type gcPinSet struct {
	ready  bool
	marker []byte
	chunks map[types.ChunkRef]struct{}
	read   map[string]time.Time
	own    int
}

// writeSnapshotMarker publishes snapshotID as in progress and as this
// volume's most recent snapshot: first the intent record under the snapshot's
// prefix, then the volume marker. Callers write both BEFORE reading any state
// the snapshot freezes, so a sweep either sees the intent record in its
// listing or sees the marker move before it deletes.
func (vb *VB) writeSnapshotMarker(ctx context.Context, snapshotID string) error {
	payload, err := json.Marshal(snapshotMarker{SnapshotID: snapshotID, SourceVolumeName: vb.VolumeName, CreatedAt: time.Now()})
	if err != nil {
		return fmt.Errorf("marshal snapshot marker: %w", err)
	}

	headers := []byte{}
	if err := vb.Backend.WriteToCtx(ctx, snapshotID, types.FileTypeSnapshotMarker, 0, &headers, &payload); err != nil {
		return fmt.Errorf("write snapshot intent record: %w", err)
	}
	if err := vb.Backend.WriteCtx(ctx, types.FileTypeSnapshotMarker, 0, &headers, &payload); err != nil {
		vb.withdrawSnapshotIntent(snapshotID)
		return fmt.Errorf("write snapshot marker: %w", err)
	}
	return nil
}

// withdrawSnapshotIntent replaces a failed snapshot's intent record with one
// that names no volume, so sweeps of the source volume no longer wait for it.
// A crash before this leaves the record; deleting the snapshot prefix clears it.
func (vb *VB) withdrawSnapshotIntent(snapshotID string) {
	payload, err := json.Marshal(snapshotMarker{SnapshotID: snapshotID, CreatedAt: time.Now()})
	if err == nil {
		headers := []byte{}
		err = vb.Backend.WriteTo(snapshotID, types.FileTypeSnapshotMarker, 0, &headers, &payload)
	}
	if err != nil {
		vb.logger().Warn("snapshot: intent record not withdrawn; GC of this volume waits until the snapshot prefix is deleted", "snapshotID", snapshotID, "err", err)
	}
}

// readSnapshotMarker returns the volume's raw snapshot-marker bytes, or nil
// when no snapshot has ever been taken of it. Absence is a valid baseline
// that a first snapshot moves; only a genuine read failure is an error.
func (vb *VB) readSnapshotMarker(ctx context.Context) ([]byte, error) {
	data, err := vb.Backend.ReadCtx(ctx, types.FileTypeSnapshotMarker, 0, 0, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	return data, nil
}

// gcSnapshotPins returns the sweep's view of this volume's snapshots,
// rebuilding it when none exists, when this VB took a snapshot, or when the
// volume marker moved. ok=false means skip this sweep: a read failed or a
// snapshot of this volume is in progress. Nothing is cached on failure.
func (vb *VB) gcSnapshotPins(ctx context.Context) (gcPinSet, bool) {
	current, err := vb.readSnapshotMarker(ctx)
	if err != nil {
		vb.logger().Warn("chunk GC: snapshot-marker read failed, sweep skipped this round", "err", err)
		return gcPinSet{}, false
	}

	vb.gcPinsMu.Lock()
	defer vb.gcPinsMu.Unlock()

	stale := vb.gcPinsStale.Swap(false)
	if vb.gcPins.ready && !stale && bytes.Equal(current, vb.gcPins.marker) {
		return vb.gcPins, true
	}

	next, err := vb.buildGCPins(ctx, current, vb.gcPins)
	if err != nil {
		vb.gcPins.ready = false
		vb.logger().Warn("chunk GC: snapshot check failed, sweep skipped this round", "volume", vb.VolumeName, "err", err)
		return gcPinSet{}, false
	}
	vb.gcPins = next
	return next, true
}

// buildGCPins lists every snapshot and adds the chunks that the committed
// snapshots name for this volume to prev. Pins only grow within a process, so
// a deleted snapshot stops pinning at the next open, as before. Every
// config.json is read; a checkpoint only for a snapshot not yet read at its
// creation time, so a reused snapshot ID is read again.
func (vb *VB) buildGCPins(ctx context.Context, marker []byte, prev gcPinSet) (gcPinSet, error) {
	if len(marker) > 0 {
		var m snapshotMarker
		if err := json.Unmarshal(marker, &m); err != nil {
			return gcPinSet{}, fmt.Errorf("parse snapshot marker: %w", err)
		}
		named := m.SnapshotID
		// A writer with no intent record leaves no other trace of a snapshot
		// in progress than this marker.
		if m.SourceVolumeName == "" && named != "" {
			if _, err := vb.Backend.ReadFromCtx(ctx, named, types.FileTypeConfig, 0, 0, 0); err != nil {
				if errors.Is(err, os.ErrNotExist) {
					return gcPinSet{}, fmt.Errorf("snapshot %s: %w", named, errSnapshotInProgress)
				}
				return gcPinSet{}, fmt.Errorf("read %s/config.json: %w", named, err)
			}
		}
	}

	names, err := vb.Backend.ListPrefixesCtx(ctx, snapPrefix)
	if err != nil {
		return gcPinSet{}, fmt.Errorf("list snapshot prefixes: %w", err)
	}

	next := gcPinSet{ready: true, marker: marker, own: prev.own,
		chunks: maps.Clone(prev.chunks), read: maps.Clone(prev.read)}
	if next.chunks == nil {
		next.chunks = make(map[types.ChunkRef]struct{})
		next.read = make(map[string]time.Time)
	}
	for _, name := range names {
		refs, created, committed, mine, err := vb.snapshotChunks(ctx, name, next.read)
		if err != nil {
			return gcPinSet{}, err
		}
		if !committed {
			continue
		}
		if _, seen := next.read[name]; mine && !seen {
			next.own++
		}
		next.read[name] = created
		for _, ref := range refs {
			next.chunks[ref] = struct{}{}
		}
	}
	return next, nil
}

// snapshotChunks reads one snapshot prefix. committed is false for a prefix
// with no config.json, which is ignored unless its intent record names this
// volume (errSnapshotInProgress). With reclaim on, it returns the chunks of
// this volume that the snapshot names, in its own section or a flat layer.
func (vb *VB) snapshotChunks(ctx context.Context, name string, read map[string]time.Time) (refs []types.ChunkRef, created time.Time, committed, mine bool, err error) {
	configData, err := vb.Backend.ReadFromCtx(ctx, name, types.FileTypeConfig, 0, 0, 0)
	if errors.Is(err, os.ErrNotExist) {
		intent, ierr := vb.Backend.ReadFromCtx(ctx, name, types.FileTypeSnapshotMarker, 0, 0, 0)
		if errors.Is(ierr, os.ErrNotExist) {
			return nil, time.Time{}, false, false, nil
		}
		if ierr != nil {
			return nil, time.Time{}, false, false, fmt.Errorf("read %s intent record: %w", name, ierr)
		}
		var m snapshotMarker
		if jerr := json.Unmarshal(intent, &m); jerr != nil {
			return nil, time.Time{}, false, false, fmt.Errorf("parse %s intent record: %w", name, jerr)
		}
		if m.SourceVolumeName == vb.VolumeName {
			return nil, time.Time{}, false, false, fmt.Errorf("snapshot %s: %w", name, errSnapshotInProgress)
		}
		return nil, time.Time{}, false, false, nil
	}
	if err != nil {
		return nil, time.Time{}, false, false, fmt.Errorf("read %s/config.json: %w", name, err)
	}

	// Fail closed on metadata this reader does not understand.
	var snap SnapshotState
	if err := json.Unmarshal(StateBody(configData), &snap); err != nil {
		return nil, time.Time{}, false, false, fmt.Errorf("parse %s/config.json: %w", name, err)
	}
	mine = snap.SourceVolumeName == vb.VolumeName
	// With reclaim off, an own snapshot latches GC off and its map is not
	// needed. A snapshot of a clone can name this volume's chunks through its
	// flat section, so with reclaim on its checkpoint is read too.
	if prev, ok := read[name]; ok && prev.Equal(snap.CreatedAt) {
		return nil, snap.CreatedAt, true, mine, nil
	}
	if !vb.GCSnapshotReclaim || (!mine && !snap.HasFlatSection) {
		return nil, snap.CreatedAt, true, mine, nil
	}

	checkpoint, err := vb.Backend.ReadFromCtx(ctx, name, types.FileTypeBlockCheckpoint, 0, 0, 0)
	if err != nil {
		return nil, time.Time{}, false, false, fmt.Errorf("read %s checkpoint: %w", name, err)
	}
	own, layers, _, err := vb.parseSnapshotCheckpoint(&snap, checkpoint)
	if err != nil {
		return nil, time.Time{}, false, false, fmt.Errorf("snapshot %s: %w", name, err)
	}
	sources := []*BlocksToObject{}
	if mine {
		sources = append(sources, own)
	}
	for _, layer := range layers {
		if layer.SourceVolumeName == vb.VolumeName {
			sources = append(sources, layer.Blocks)
		}
	}
	seen := make(map[types.ChunkRef]struct{})
	for _, m := range sources {
		m.lookup.scan(func(b BlockLookup) bool {
			ref := b.chunkRef()
			if _, ok := seen[ref]; !ok {
				seen[ref] = struct{}{}
				refs = append(refs, ref)
			}
			return true
		})
	}
	return refs, snap.CreatedAt, true, mine, nil
}

// gcSnapshotMarkerMoved reports whether the volume marker differs from
// baseline, the marker the sweep's snapshot view was built under. With
// reclaim on, the next sweep rebuilds that view; with it off, GC latches off
// as for any snapshot. A read failure returns true, so the sweep is skipped.
func (vb *VB) gcSnapshotMarkerMoved(ctx context.Context, baseline []byte) bool {
	current, err := vb.readSnapshotMarker(ctx)
	if err != nil {
		vb.logger().Warn("chunk GC: snapshot-marker read failed, sweep skipped this round", "err", err)
		return true
	}
	if bytes.Equal(current, baseline) {
		return false
	}
	if vb.GCSnapshotReclaim {
		vb.gcPinsStale.Store(true)
	} else if vb.gcLatchedOff.CompareAndSwap(false, true) {
		vb.logger().Warn("chunk GC: disabled, this volume was snapshotted", "volume", vb.VolumeName)
	}
	return true
}
