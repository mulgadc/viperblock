// Package types defines the Backend interface every viperblock storage backend
// implements, with the object file types, paths and errors they share.
package types

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
)

// ErrNoSpace is returned by a Backend's Write/WriteCtx/WriteTo/WriteToCtx
// when the underlying storage is full, so callers can check for it uniformly
// via errors.Is regardless of backend. Lives here rather than in the
// viperblock package to avoid an import cycle (backends are imported by
// viperblock, so can't import it back).
var ErrNoSpace = errors.New("viperblock: backend out of space")

// ErrObjectExists is returned by a create-only write when an object already
// has the key, so nothing was written.
var ErrObjectExists = errors.New("viperblock: object already exists")

// ErrShortRead is returned when a backend answers a ranged read with fewer
// bytes than were requested without reporting an error of its own. S3-style
// backends clamp a range that runs past the end of an object into a short
// 206 with a matching Content-Length, so nothing upstream notices; callers
// would otherwise copy that short body into a zero-initialised buffer and
// cache the zero-filled tail as though it were real data.
var ErrShortRead = errors.New("viperblock: backend returned a short read")

// ErrBackendConfig is returned by a backend constructor when the config value
// it was handed is not the type that backend expects. The constructors take
// any, so a backend-type string that disagrees with its config value is only
// detectable at runtime; reporting it lets the caller fail one volume
// operation instead of taking the process down.
var ErrBackendConfig = errors.New("viperblock: backend config type mismatch")

// ErrBackendNonRetryable marks a deterministic backend failure that another
// attempt cannot fix, such as a rejected request or a missing DNS name.
var ErrBackendNonRetryable = errors.New("viperblock: non-retryable backend error")

// ChunkRef names a chunk within one volume. Epoch zero names the legacy key.
type ChunkRef struct {
	Epoch uint64
	ID    uint64
}

func (r ChunkRef) Key(volume string) string {
	if r.Epoch == 0 {
		return GetFilePath(FileTypeChunk, r.ID, volume)
	}
	return fmt.Sprintf("%s/chunks/chunk.%020d.%020d.bin", volume, r.Epoch, r.ID)
}

// MapHeadAuthority provides a confirmed lookup of the greatest map-head key.
type MapHeadAuthority interface {
	MapHeadAuthorityRequired() bool
	LatestMapHeadCtx(ctx context.Context, prefix string) (string, error)
}

type Backend interface {
	Init() error
	ReadChunkFromCtx(ctx context.Context, volume string, ref ChunkRef, offset, length uint32) ([]byte, error)
	WriteChunkCtx(ctx context.Context, ref ChunkRef, headers, data *[]byte) error
	DeleteChunkCtx(ctx context.Context, ref ChunkRef) error
	InitCtx(ctx context.Context) error
	Open(fname string) error
	Read(fileType FileType, objectId uint64, offset uint32, length uint32) (data []byte, err error)
	ReadCtx(ctx context.Context, fileType FileType, objectId uint64, offset uint32, length uint32) (data []byte, err error)
	Write(fileType FileType, objectId uint64, headers *[]byte, data *[]byte) (err error)
	WriteCtx(ctx context.Context, fileType FileType, objectId uint64, headers *[]byte, data *[]byte) (err error)
	ReadFrom(volumeName string, fileType FileType, objectId uint64, offset uint32, length uint32) (data []byte, err error)
	ReadFromCtx(ctx context.Context, volumeName string, fileType FileType, objectId uint64, offset uint32, length uint32) (data []byte, err error)
	WriteTo(volumeName string, fileType FileType, objectId uint64, headers *[]byte, data *[]byte) (err error)
	WriteToCtx(ctx context.Context, volumeName string, fileType FileType, objectId uint64, headers *[]byte, data *[]byte) (err error)
	// Delete removes an object from this backend's own volume. There is
	// deliberately no cross-volume DeleteTo/DeleteFrom: deleters (chunk GC)
	// only ever remove objects they minted themselves.
	Delete(fileType FileType, objectId uint64) (err error)
	DeleteCtx(ctx context.Context, fileType FileType, objectId uint64) (err error)
	// ListPrefixes returns the top-level names under prefix, one level deep
	// (delimiter "/"), scoped to the whole backend rather than one volume.
	ListPrefixes(prefix string) (names []string, err error)
	ListPrefixesCtx(ctx context.Context, prefix string) (names []string, err error)
	// ListObjects returns every object's full key under prefix, recursively
	// (no delimiter) — unlike ListPrefixes, these are leaf keys, not grouped
	// path segments. Used to reconcile a volume's chunks/ directory against
	// its in-memory state.
	ListObjects(prefix string) (keys []string, err error)
	ListObjectsCtx(ctx context.Context, prefix string) (keys []string, err error)
	// ReadKeyCtx, WriteKeyCtx and DeleteKeyCtx address an object of this
	// backend's own volume by a key relative to it, for objects whose names
	// carry more than one number. A missing object reads as os.ErrNotExist.
	ReadKeyCtx(ctx context.Context, key string) (data []byte, err error)
	WriteKeyCtx(ctx context.Context, key string, data []byte) (err error)
	DeleteKeyCtx(ctx context.Context, key string) (err error)
	Sync()
	GetBackendType() string
	GetHost() string
	// SetConfig replaces the backend's config. It takes any, so a value of
	// the wrong concrete type is only detectable at runtime and comes back
	// as ErrBackendConfig rather than taking the process down.
	SetConfig(config any) error
	// SetLogger installs the logger the backend uses for its own log lines.
	// Backends never call slog.SetDefault; the logger is scoped to the
	// instance so an embedding process's global logger is left untouched.
	SetLogger(logger *slog.Logger)
}

// FileType represents the type of file being written to S3.
type FileType int

const (
	FileTypeConfig FileType = iota
	FileTypeChunk
	FileTypeBlockCheckpoint
	FileTypeWALChunk
	FileTypeWALBlock
	FileTypeSSHAuthKey
	FileTypeWALChunkShard
	FileTypeBlockCheckpointLive
	FileTypeSnapshotMarker
)

// GetFilePath returns the appropriate S3 path based on file type and objectId.
func GetFilePath(fileType FileType, objectId uint64, volumeName string) string {
	switch fileType {
	case FileTypeConfig:
		return fmt.Sprintf("%s/config.json", volumeName)
	case FileTypeChunk:
		return fmt.Sprintf("%s/chunks/chunk.%08d.bin", volumeName, objectId)
	case FileTypeBlockCheckpoint:
		return fmt.Sprintf("%s/checkpoints/blocks.%08d.bin", volumeName, objectId)
	case FileTypeWALChunk:
		return fmt.Sprintf("%s/wal/chunks/wal.%08d.bin", volumeName, objectId)
	case FileTypeWALBlock:
		return fmt.Sprintf("%s/wal/blocks/blocks.%08d.bin", volumeName, objectId)
	case FileTypeWALChunkShard:
		// Shard ID is encoded in the low 8 bits of objectId, WAL number in the upper bits.
		// Use GetShardedWALPath for the explicit interface.
		shardID := objectId & 0xFF
		walNum := objectId >> 8
		return fmt.Sprintf("%s/wal/chunks/wal.%08d.shard_%02d.bin", volumeName, walNum, shardID)
	case FileTypeBlockCheckpointLive:
		return fmt.Sprintf("%s/checkpoints/blocks.live.bin", volumeName)
	// One fixed key per volume, so a reader locates the most recent snapshot
	// of a volume with a single GET rather than a listing.
	case FileTypeSnapshotMarker:
		return fmt.Sprintf("%s/snapshots.marker", volumeName)
	default:
		return fmt.Sprintf("%s/unknown.%08d.bin", volumeName, objectId)
	}
}

// GetShardedWALPath returns the file path for a sharded WAL file.
// Files live in the same wal/chunks/ directory as legacy WAL files
// so recovery can discover them alongside legacy files.
func GetShardedWALPath(volumeName string, walNum uint64, shardID int) string {
	return fmt.Sprintf("%s/wal/chunks/wal.%08d.shard_%02d.bin", volumeName, walNum, shardID)
}

// Example directory layout
// /vol-id/config.json
// /vol-id/chunks/
// /vol-id/checkpoints/
// /vol-id/wal/chunks
// /vol-id/wal/block2object/

// config.json
// {
//  "BlockSize": 4096,
//  "ObjBlockSize": 4194304,
//  "SeqNum": 87,
//  "ObjectNum": 24,
//  "WALNum": 32
// }
