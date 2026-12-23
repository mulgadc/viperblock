// Package viperblock implements WAL-backed block volumes: writes land in a local
// write-ahead log and are flushed into chunk objects on a pluggable backend,
// with a block cache, snapshots and encryption at rest.
package viperblock

import (
	"bytes"
	"context"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/mulgadc/bluebottle/pkg/masterkey"
	"github.com/mulgadc/bluebottle/pkg/otelsetup"
	"github.com/mulgadc/bluebottle/pkg/safecast"
	"github.com/mulgadc/viperblock/telemetry"
	"github.com/mulgadc/viperblock/types"
	"github.com/mulgadc/viperblock/viperblock/backends/file"
	"github.com/mulgadc/viperblock/viperblock/backends/s3"
)

const DefaultBlockSize uint32 = 4096
const DefaultObjBlockSize uint32 = 1024 * 1024 * 4
const DefaultFlushInterval time.Duration = 5 * time.Second
const DefaultFlushSize uint32 = 64 * 1024 * 1024
const DefaultWALSyncInterval time.Duration = 200 * time.Millisecond
const DefaultChunkUploadInterval time.Duration = 30 * time.Second

// DefaultGCInterval is how often the background chunk uploader also runs a
// chunk GC sweep, when GCEnabled and GCInterval is left at zero. Longer than
// DefaultChunkUploadInterval: a sweep's first run per VB lifetime does a
// bucket-wide scan (see refreshGCPins), and reclaiming is not urgent.
const DefaultGCInterval time.Duration = 5 * time.Minute

// DefaultGCDeletesPerSweep caps the deletes of one sweep, so a backlog is
// spread over sweeps. It must stay above what compaction empties between
// sweeps: at 500, a busy MongoDB volume grew a backlog of 77,000 chunks.
const DefaultGCDeletesPerSweep = 10000

// DefaultCacheBlocks is the plaintext block cache size, in blocks, that a
// caller gets if it asks for a cache without sizing one. 32768 x 4 KiB =
// 128 MiB per volume, so a host packed with volumes should size it down.
const DefaultCacheBlocks = 32768

// DefaultCheckpointRetryBackoff is the first sleep between SaveLiveCheckpointCtx's
// write attempts, doubling on each subsequent retry. Sized for a transient backend
// blip rather than a hard outage: three attempts spend ~3s total before giving up.
const DefaultCheckpointRetryBackoff time.Duration = time.Second

// DefaultBackendRecoveryProbeTimeout bounds probeBackendRecovery's drain, since
// the guest write path (WriteAt) has no deadline of its own. Long enough for a
// healthy round trip; short of a guest's own block-layer command timeout.
const DefaultBackendRecoveryProbeTimeout time.Duration = 3 * time.Second

// DefaultMaxPendingBytes bounds the combined size of Writes.Blocks and
// PendingBackendWrites.Blocks — the guest-write backpressure high-watermark.
// WriteAtCtx blocks the caller once this is crossed, draining synchronously
// until back under MaxPendingBytes/2, so a sustained guest write self-throttles
// to backend ingest rate instead of ballooning unbounded anonymous memory.
const DefaultMaxPendingBytes uint64 = 256 * 1024 * 1024

// nearFullPendingDivisor shrinks the backpressure high-watermark while the
// backend reports nearfull pressure. 8 takes the default 256MB window to 32MB,
// still well above the 4MB chunk size so drains stay chunk-sized.
const nearFullPendingDivisor uint64 = 8

// DefaultBackpressureStallTimeout bounds how long a volume tolerates a backend
// that will not drain before it fails the blocked write. A duration, not an
// attempt count: ten fast failures and ten slow ones mean different things.
//
// The value sits between multipath's common 30s and VMware's 140s all-paths-down
// declaration, and inside the 5 minutes EBS takes to raise volume status. It is
// far longer than any internal retry chain, so reaching it means the backend is
// genuinely gone rather than slow.
const DefaultBackpressureStallTimeout time.Duration = 150 * time.Second

// The backpressure budget is a bound on unflushed bytes, so it is meaningless
// above what the WAL device can actually hold. The budget is clamped to
// walFreeFraction of the free space, sampled at most once per
// walFreeSampleInterval so a statfs never lands on a per-write path, and never
// clamped below walMinPendingBytes -- at that point the drain is the only thing
// that can help and starving it of headroom does not.
const (
	walFreeFraction       uint64 = 2
	walMinPendingBytes    uint64 = 16 * 1024 * 1024
	walFreeSampleInterval        = 5 * time.Second
)

// backpressureLowFraction sets the release point as a fraction of the
// high-watermark. Releasing at half meant a writer that tripped backpressure
// waited for 128 MiB to drain before it could proceed; the gap only has to be
// wide enough to stop the writer re-tripping on its next write.
const backpressureLowFraction uint64 = 4 // release at 3/4 of high

// DefaultUploadWorkers bounds the parallel chunk-upload worker pool used by
// WriteWALToChunkCtx / WriteShardedWALToChunkCtx. 1 means fully serial.
const DefaultUploadWorkers int = 16

// seqNumReservation is the size of each SeqNum high-water reservation window.
// reserveSeqNum hands out values lock-free via atomic.Add until the persisted
// high-water is crossed; the slow path advances by seqNumReservation and
// fsyncs VBState before any of the newly reserved values are handed out. A
// kill -9 between the bump and the next persist can lose up to one window;
// the loaded SeqNum on restart starts from the persisted high-water, so no
// value handed out before the crash is reused. 1<<20 keeps the slow path off
// the per-write critical path (one fsync per million writes).
const seqNumReservation uint64 = 1 << 20

type VBState struct {
	VolumeName string `json:"VolumeName"`
	VolumeSize uint64 `json:"VolumeSize"`

	BlockSize    uint32 `json:"BlockSize"`
	ObjBlockSize uint32 `json:"ObjBlockSize"`

	SeqNum    uint64 `json:"SeqNum"`
	ObjectNum uint64 `json:"ObjectNum"`
	WALNum    uint64 `json:"WALNum"`

	BlockToObjectWALNum uint64 `json:"BlockToObjectWALNum"`

	Version uint16 `json:"Version"`

	VolumeConfig VolumeConfig `json:"VolumeConfig"`

	ShardedWAL bool `json:"ShardedWAL,omitempty"`

	SnapshotID       string `json:"SnapshotID,omitempty"`
	SourceVolumeName string `json:"SourceVolumeName,omitempty"`

	// Encryption-at-rest fields (populated when EncryptionEnabled is true).
	// EncryptionEnabled is the authoritative persistent flag. VolumeUUID seeds
	// the per-volume nonce subspace and is generated via crypto/rand on first
	// SaveState of an encrypted volume. SeqNumHighWater is the durable upper
	// bound on the next SeqNum the volume may hand out post-restart — crash-safe
	// nonce uniqueness. StateSeqNum is a monotonic SaveState generation counter
	// used by the metadata HMAC and to break ties in LoadState.
	// KeyFingerprint surfaces master-key mismatch at Open with a clear error
	// instead of silent decrypt failure.
	EncryptionEnabled bool    `json:"EncryptionEnabled,omitempty"`
	VolumeUUID        [4]byte `json:"VolumeUUID,omitempty"`
	SeqNumHighWater   uint64  `json:"SeqNumHighWater,omitempty"`
	StateSeqNum       uint64  `json:"StateSeqNum,omitempty"`
	KeyFingerprint    string  `json:"KeyFingerprint,omitempty"`

	// MapFormat is 2 for a volume whose map is a chain of heads, deltas and
	// bases; absent or 1 for the single checkpoint object.
	MapFormat uint8 `json:"MapFormat,omitempty"`
	// MapCommitted is set once a format-2 volume has a durable head. Without
	// it, a format-2 VBState is an incomplete creation.
	MapCommitted bool `json:"MapCommitted,omitempty"`
	// MapCreationEpoch is the epoch the volume was created under. Every head
	// carries it, and an open whose newest head carries another fails.
	MapCreationEpoch uint64 `json:"MapCreationEpoch,omitempty"`
}

// snapshotAncestor carries one level of the flattened read chain for a COW clone.
// Index 0 is the grandparent (parent's base), with deeper ancestors at higher indices.
type snapshotAncestor struct {
	blocks               *BlocksToObject
	sourceVolumeName     string
	sourceVolumeUUID     [4]byte
	sourceVolumeNameHash [32]byte
}

type VB struct {
	VolumeName string
	VolumeSize uint64

	BlockSize    uint32
	ObjBlockSize uint32

	FlushInterval time.Duration
	FlushSize     uint32

	// UploadWorkers bounds the parallel chunk-upload worker pool used when
	// draining WAL/ShardedWAL to backend chunks. 0 uses DefaultUploadWorkers;
	// 1 runs uploads serially. Negative values are clamped to 1 in New().
	UploadWorkers int

	// WALSyncInterval controls periodic fsync of WAL to disk (default 200ms)
	// Inspired by PostgreSQL's wal_writer_delay, BadgerDB's SyncWrites, MongoDB's journalCommitInterval
	WALSyncInterval time.Duration

	// bgMu serialises the start and stop of the background goroutines (the
	// WAL syncer, the chunk uploader, and the GC sweeper). Their control
	// fields below are otherwise a check-then-act that concurrent stoppers — a
	// SIGTERM sweep racing a NATS unmount, say — turn into a double close or a
	// nil-channel receive. Held across the wait for the goroutine to exit, so
	// "stop returned" means "stopped" for every caller, not just the first.
	bgMu sync.Mutex

	// WAL syncer control (background goroutine for periodic fsync)
	walSyncTicker *time.Ticker
	walSyncStop   chan struct{}
	walSyncDone   chan struct{}

	// ChunkUploadInterval controls how often the background goroutine flushes WAL
	// chunks and the live checkpoint to S3 (default 30s). <= 0 disables.
	ChunkUploadInterval time.Duration

	chunkUploadTicker *time.Ticker
	chunkUploadStop   chan struct{}
	chunkUploadDone   chan struct{}

	// Sequence number for the next block to be written
	SeqNum atomic.Uint64

	// Chunk number for the next chunk to be written
	ObjectNum atomic.Uint64

	// QualifiedChunks enables qualified payload keys on the next fresh map claim.
	// An already activated map preserves its format when this setting is false.
	QualifiedChunks bool
	// LaunchChunkIDs is shared by engines that resume the same launch epoch.
	// An engine with a fresh epoch can use its local cursor.
	LaunchChunkIDs *atomic.Uint64
	chunkIDs       atomic.Uint64

	// Object map, maps block IDs to block objects (e.g request block 1,000,000, stored as object 43 at offset 256)
	BlocksToObject BlocksToObject

	// Writes, incoming data stored in Blocks in main memory
	Writes Blocks

	// Pending writes to backend, when data flushed, WAL appended, and prior to backend upload completion (to avoid race conditions)
	PendingBackendWrites Blocks

	// MaxPendingBytes bounds outstanding buffered write bytes (Writes.Blocks +
	// PendingBackendWrites.Blocks). 0 uses DefaultMaxPendingBytes. WriteAtCtx
	// blocks once pendingBytes crosses this until a synchronous drain brings
	// it back under MaxPendingBytes/2 — see awaitBackpressure.
	MaxPendingBytes uint64

	// pendingBytes tracks outstanding buffered write bytes across
	// Writes.Blocks and PendingBackendWrites.Blocks. Incremented in
	// WriteAtCtx when writes land in Writes.Blocks, decremented in
	// createChunkFile when blocks are evicted from PendingBackendWrites
	// after a successful chunk upload. Atomic and read without the
	// Writes/PendingBackendWrites locks: an approximate watermark is fine,
	// exact linearizability with the slices is not required.
	pendingBytes atomic.Int64

	// drainInFlight bounds awaitBackpressure and probeBackendRecovery to one
	// active drain each at a time; other callers fail fast or poll instead of
	// launching redundant drains. drainMu below is the real exclusion guarantee.
	drainInFlight atomic.Bool

	// BackpressureStallTimeout bounds how long this volume waits on a backend
	// that will not drain. 0 uses DefaultBackpressureStallTimeout. Per-volume
	// because a read-only root is terminal where a read-only data mount is not.
	BackpressureStallTimeout time.Duration

	// drainStall is how long the backend has been failing to drain, held on the
	// volume rather than in each blocked writer. Only one writer at a time wins
	// the drainInFlight CAS, so a per-writer count divides the real tolerance by
	// the number of writers and never bounds anything.
	drainStall drainStall

	// chunkRunsFastPath and chunkRunsClassified count how createChunkFile
	// resolved each consecutive run: accepted whole on one range query, or
	// classified block by block. Tests and benchmarks read them to confirm
	// which path a workload takes; nothing in production does.
	chunkRunsFastPath   atomic.Uint64
	chunkRunsClassified atomic.Uint64

	// Last sampled free space on the WAL device, and when it was taken, so
	// maxPendingBytes can clamp without a statfs per call.
	walFreeBytes     atomic.Uint64
	walFreeSampledAt atomic.Int64

	// backendFull latches when a drain reports the backend out of space, so
	// WriteAtCtx can fail fast with ErrNoSpace up front. See
	// DrainToBackendCtx's deferred handler for where it is set and cleared.
	backendFull atomic.Bool

	// pendingWALChunks holds WAL generations that were rotated out but whose
	// chunk upload failed. Retried at the head of the next consolidation so
	// the data is not stranded in-process until the next restart.
	pendingWALChunks []uint64

	// consolidatedWALs holds generations whose blocks are durable as backend
	// chunks but are not yet named by a persisted checkpoint. Until one lands
	// the local WAL is the only record that maps them, so they stay on disk.
	consolidatedWALs []uint64
	pendingWALMu     sync.Mutex

	// drainMu serializes DrainToBackendCtx across all its triggers. Two
	// concurrent drains would rotate to different WAL segments and race in
	// createChunkFile, where an older segment landing last can clobber a
	// newer chunk's live pointer and let GC delete a still-referenced chunk.
	// createChunkFile's SeqNum guard is a secondary defense, not a substitute.
	drainMu ctxMutex

	// checkpointMu serialises SaveLiveCheckpointCtx. Every writer PUTs the
	// same key, so two of them can land out of order and leave the durable
	// checkpoint behind the map while the dirty flag says it is current.
	checkpointMu sync.Mutex

	// MapFormat is the volume's persisted map format, MapFormatDelta or not.
	MapFormat uint8
	// LeaseEpoch orders this launch's map heads above every earlier
	// launch's. A format-2 volume can be read without one, never committed.
	LeaseEpoch uint64

	// MapDeleteDeferral overrides DefaultMapDeleteDeferral; tests shorten it.
	MapDeleteDeferral time.Duration
	// CompactMaxBytesPerSec paces chunk compaction; zero means
	// DefaultCompactMaxBytesPerSec.
	CompactMaxBytesPerSec int64
	// ResumeEpoch lets an open continue a head this process wrote under the
	// same epoch on an earlier connection, instead of refusing it, starting
	// its counters no lower than ResumeHeadN and ResumeObjN.
	ResumeEpoch bool
	ResumeHeadN uint64
	ResumeObjN  uint64
	// MapCreationEpoch is the creation epoch VBState records.
	MapCreationEpoch uint64

	mapClock func() time.Time
	mapChain mapChainState

	// flushMu serialises flushWrites. Writes.mu used to do this implicitly by
	// being held across the whole WAL write, which also blocked every guest
	// write for its duration; this keeps flushes ordered without that.
	flushMu sync.Mutex

	// rmwLocks serialize each block's read-modify-write cycle in WriteAtCtx,
	// sharded by block number. See writeOneBlockLocked.
	rmwLocks [NumShards]sync.Mutex

	// rmwConflicts counts partial writes that found another write already
	// rebuilding the same block. Non-zero means guest I/O is producing
	// same-block write concurrency -- the precondition for the lost-update
	// class this locking removes.
	rmwConflicts atomic.Uint64

	// rmwHolders records which block owns each rmwLocks shard, as block+1 so
	// the zero value reads as "free". There are only NumShards locks for the
	// whole volume, so a failed TryLock is USUALLY two different blocks
	// colliding on one shard; counting those as conflicts would report
	// contention that has nothing to do with the lost-update class. Comparing
	// the holder against the incoming block separates the two.
	rmwHolders [NumShards]atomic.Uint64

	// rmwShardCollisions counts the other case: a failed TryLock where the
	// shard was held by a DIFFERENT block. Harmless to correctness, but a high
	// rate means NumShards is too small for the write concurrency in play.
	rmwShardCollisions atomic.Uint64

	// chunkUploadTrigger lets WriteAtCtx ask the background chunk uploader
	// to drain now instead of waiting for the next ChunkUploadInterval tick,
	// once pendingBytes crosses FlushSize. Buffered 1: a pending trigger
	// coalesces repeated sends. nil-safe to send on only after
	// StartChunkUploader has run.
	chunkUploadTrigger chan struct{}

	// Periodically writes (Blocks) are flushed to the WAL log (default 5s, or when 64MB written, or OS flushes)
	WAL WAL

	// ShardedWAL splits the WAL into NumShards parallel files for reduced lock contention.
	// When UseShardedWAL is true, writes route through ShardedWAL instead of WAL.
	ShardedWAL *ShardedWAL

	// Role labels which engine constructed this VB: "nbdkit" for the data-path
	// plugin, "daemon" for a control-plane import. Emitted with the
	// volume-open metric so a volume held by more than one engine is visible
	// as a metric rather than something to infer by correlating logs. Empty
	// is allowed and reported as unset.
	Role string

	// UseShardedWAL enables the sharded WAL for write operations.
	// When false, uses the legacy single-file WAL for backward compatibility.
	UseShardedWAL bool

	// BlockToObject WAL, stored on persistent storage for redundancy and periodic checkpointing
	BlockToObjectWAL WAL

	// In-memory cache of recently used blocks from read/write operations
	Cache Cache

	// UnifiedBlockStore provides O(1) block lookups with sharded locking
	// Replaces Writes, PendingBackendWrites, Cache, and BlocksToObject lookups
	// when UseBlockStore is true
	BlockStore *UnifiedBlockStore

	// UseBlockStore enables the unified block store for read/write operations
	// When false, uses legacy data structures for backward compatibility
	UseBlockStore bool

	Version uint16

	ChunkMagic [4]byte

	Backend types.Backend

	BaseDir string

	// WALBaseDir, when set, is where WAL, BlockToObjectWAL, and ShardedWAL
	// files live instead of BaseDir. A node-local deployment choice (e.g. a
	// separate fsync-friendly device), never persisted to config.json.
	WALBaseDir string

	VolumeConfig VolumeConfig

	// Logger, if set, is used for this instance's log lines instead of
	// slog.Default(). A library must never mutate its caller's global
	// logger, so New copies this (or slog.Default() when nil) into log
	// rather than calling slog.SetDefault.
	Logger *slog.Logger

	// log is the instance logger every VB method logs through. Set once by
	// New and only ever rebuilt in place by SetDebug.
	log *slog.Logger

	// BaseBlockMap is the frozen block-to-object map from a parent snapshot.
	// Used for copy-on-write clones: if a block isn't in our own BlocksToObject,
	// fall back to this map. Nil for non-cloned volumes.
	BaseBlockMap *BlocksToObject

	// SourceVolumeName is the volume whose chunk files the BaseBlockMap references.
	// Reads that hit BaseBlockMap fetch from this volume's chunks, not our own.
	SourceVolumeName string

	// SnapshotID is set when this volume was created from a snapshot.
	SnapshotID string

	// ancestors holds the flattened read chain beyond the immediate base,
	// populated from the inherited-layers section of the flat snapshot checkpoint
	// at OpenFromSnapshot time. Index 0 = grandparent, higher = deeper.
	ancestors             []snapshotAncestor
	baseSnapshotQualified bool

	// Encryption-at-rest. MasterKey is supplied by the caller (NBD plugin /
	// CLI) via masterkey.LoadShared; aead caches MasterKey.AEAD for the hot
	// path. EncryptionEnabled is the caller-supplied flag for this volume; it
	// must agree with VBState.EncryptionEnabled on LoadState or LoadState
	// refuses. volumeNameHash is SHA256(VolumeName) cached at New for AAD
	// construction. VolumeUUID is the per-volume nonce subspace, persisted in
	// VBState. SourceVolumeUUID / sourceVolumeNameHash carry the source
	// volume's identity when this is a snapshot clone, populated from
	// SnapshotState on OpenFromSnapshot and zero otherwise.
	MasterKey            *masterkey.Key
	EncryptionEnabled    bool
	aead                 cipher.AEAD
	volumeNameHash       [32]byte
	VolumeUUID           [4]byte
	SourceVolumeUUID     [4]byte
	sourceVolumeNameHash [32]byte

	// chunkMagicChecked memoises the per-(volume,objectID) result of the chunk
	// magic preflight in checkChunkMagic. The chunk-read fast path is hit once
	// per consecutive run; without this cache every coalesced run would issue
	// an extra 4-byte backend Read just to validate the header. Keyed by
	// "<volumeName>:<objectID>" so snapshot-clone reads against the source
	// volume's chunks don't collide with our own. Stores struct{} for
	// validated-OK; errors are not cached (transient backend failures must
	// re-try).
	chunkMagicChecked sync.Map

	// readCache keeps chunk units on local disk; nil when off.
	readCache *readCache

	// SeqNumHighWater is the in-memory mirror of VBState.SeqNumHighWater —
	// the largest SeqNum that may be handed out without persisting a new
	// VBState. reserveSeqNum hands out values lock-free via SeqNum.Add until
	// the high-water is crossed; the slow path takes seqNumHighWaterMu,
	// advances by seqNumReservation, and SaveStates before releasing.
	seqNumHighWater   atomic.Uint64
	seqNumHighWaterMu sync.Mutex

	// afterTakeConsolidatedWALs runs between the drain taking its batch and
	// writing the checkpoint that covers it. Set only by tests, which have no
	// other way to consolidate a generation inside that window and prove it is
	// not reclaimed. Per-VB rather than package-level so one test's hook is
	// not read by another's chunk uploader.
	afterTakeConsolidatedWALs func()
	beforeChunkMap            func()
	// beforeCompactInstall, when set, runs after a compaction chunk is
	// written and before its blocks are installed.
	beforeCompactInstall func()
	// compactWait replaces the pacing wait in tests.
	compactWait func(context.Context, time.Duration) error
	// Compaction state, touched only by the GC goroutine.
	compactCursor uint64
	compactAges   []compactAge
	// compactMoved counts the blocks compaction has installed.
	compactMoved atomic.Uint64
	// ownChunkCommitted is set once a committed head names a chunk this
	// engine minted after its claim. Compaction waits for it, so a later
	// claimant's keys start above every key this engine can still write.
	ownChunkCommitted atomic.Bool
	// claimFirstObject is the first chunk key after this engine's claim.
	claimFirstObject  atomic.Uint64
	beforeShardRetire func()

	// statePersistedSeqNum is the SeqNum carried by the last VBState that
	// reached both the local file and the backend. It lets the drain skip its
	// pre-reclaim state write when the counter has not moved, so an idle drain
	// rotating an empty generation costs nothing.
	statePersistedSeqNum atomic.Uint64

	// nextStateSeqNum is the monotonic SaveState generation counter mirrored
	// from VBState.StateSeqNum. Each SaveState increments it before marshal;
	// the value is bound into the VBState metadata HMAC and breaks ties when
	// LoadState picks between local and backend copies.
	nextStateSeqNum atomic.Uint64

	// saveStateMu serialises persistStateLocal so the StateSeqNum bump,
	// marshal, and atomic rename are observed in monotonic order on disk.
	// Without serialisation two concurrent SaveStates could mint StateSeqNum
	// N and N+1 then rename in either order, leaving the lower StateSeqNum
	// as the on-disk winner. Held only across the marshal+fsync path; not
	// shared with the read-path mutex so LookupBlockToObject and friends
	// stay uncontended.
	saveStateMu sync.Mutex
	// savedHighWater is the highest SeqNumHighWater any state save has
	// written, so a save that sampled an older one never lowers it.
	// Guarded by saveStateMu.
	savedHighWater uint64

	// checkpointRetryBackoff is the first inter-attempt sleep in
	// SaveLiveCheckpointCtx (0 uses DefaultCheckpointRetryBackoff). Only tests
	// set it, shrinking a retry storm from seconds of real sleeping to
	// microseconds.
	checkpointRetryBackoff time.Duration

	// backendRecoveryProbeTimeout bounds probeBackendRecovery's drain (0 uses
	// DefaultBackendRecoveryProbeTimeout). Only tests set it, so a hanging
	// fake backend times out in microseconds instead of the production bound.
	backendRecoveryProbeTimeout time.Duration

	// stateReadRetryBackoff is the first inter-attempt sleep in
	// LoadStateRequestCtx (0 uses stateReadInitialBackoff). Only tests set it,
	// so exhausting the retry budget costs microseconds, not the full 1.5s.
	stateReadRetryBackoff time.Duration

	// mapHeadRetryBackoff is the first wait between map-head lookups on open
	// (0 uses mapHeadRetryInitialBackoff). Only tests set it.
	mapHeadRetryBackoff time.Duration

	// GCEnabled turns on chunk garbage collection: deleting superseded chunk
	// objects that no live block and no snapshot of this volume references
	// (see refreshGCPins). Default false.
	GCEnabled bool

	// GCSnapshotReclaim lets GC reclaim chunks on a volume that has snapshots,
	// keeping every chunk a snapshot of it names. Off, any snapshot of the
	// volume turns GC off for the process. Turn on only when every snapshot
	// writer of the volume writes the snapshot intent record.
	GCSnapshotReclaim bool

	// GCInterval controls how often the GC sweeper goroutine runs a sweep
	// (default DefaultGCInterval). <= 0 disables the periodic sweep, but
	// Close/DrainToBackend still run one on the way out. Ignored when
	// GCEnabled is false.
	GCInterval time.Duration

	// GC sweeper control. The sweep runs on its own goroutine, NOT the chunk
	// uploader's, so a drain that blocks inside DrainToBackendCtx (a slow or
	// out-of-space backend retrying uploads) cannot starve the GC ticker —
	// which is exactly when reclaim is needed most. gcCancel ends the pass in
	// flight at its next request, so a stop never waits for reclaim work.
	gcCancel context.CancelFunc
	gcDone   chan struct{}
	// gcDeleteLimit caps the deletes of one sweep; zero means
	// DefaultGCDeletesPerSweep. The rest wait for later sweeps.
	gcDeleteLimit int

	// gcRefcount counts, per chunk, the live blocks the map names in it
	// (protected by BlocksToObject.mu). Zero marks a GC candidate, and the
	// count over the chunk's capacity is its live share; entries persist until actually deleted so sweepChunks can
	// find them. Only maintained when GCEnabled — rebuilt from the live map
	// alone at load, so reconcileChunksOnce must close the "swept" gap once.
	gcRefcount map[types.ChunkRef]uint64

	// gcReconciled marks whether reconcileChunksOnce has already run for
	// this VB instance. Set once, lazily, on the first sweep attempt.
	gcReconciled atomic.Bool

	// gcFloor and gcFloorReady cache the lowest chunk ObjectID chunk GC may
	// ever consider (see ensureGCFloor): below it, a chunk may still be
	// referenced by the current numbered checkpoint, read as a fallback if
	// the live checkpoint is unreadable. Cached for the process lifetime —
	// numbered checkpoints are only rewritten at Close/RecoverLocalWALs.
	gcFloor      atomic.Uint64
	gcFloorReady atomic.Bool

	// readAhead decides which reads are widened past what they asked for.
	readAhead readAheadTracker

	// readsInFlight counts reads currently being served, which is the guest's
	// queue depth as seen from here.
	readsInFlight atomic.Int64

	// gcPins holds the chunk references this volume's snapshots name, built
	// by refreshGCPins and guarded by gcPinsMu. A sweep never deletes a
	// pinned chunk.
	gcPinsMu sync.Mutex
	gcPins   gcPinSet

	// gcPinsStale makes the next sweep rebuild gcPins. Set when this VB takes
	// a snapshot and when a sweep sees the volume marker move.
	gcPinsStale atomic.Bool

	// snapshotMu serialises CreateSnapshot on this VB, so two calls for one
	// snapshot ID cannot freeze two different maps.
	snapshotMu sync.Mutex

	// gcLatchedOff is set permanently, never cleared, by Reset: it re-issues
	// ObjectID 0, which breaks the "chunk IDs are never reused" rule that
	// GC's refcount and floor depend on.
	gcLatchedOff atomic.Bool

	// engineHeld is set by New once it records the volume open, and cleared by
	// the close that reports the release. Only a VB that recorded an open may
	// report a close, so a hand-built VB that never went through New cannot
	// drive the engine count negative, and a second CloseCtx on an already
	// closed VB cannot decrement twice.
	engineHeld atomic.Bool
}

// CacheConfig holds configuration for the LRU cache.
type CacheConfig struct {
	// Size in number of blocks
	Size int
	// Whether to use system memory percentage
	UseSystemMemory bool
	// Percentage of system memory to use (0-100)
	SystemMemoryPercent int
}

// cachedBlock is a plaintext copy of a block, tagged with the sequence number
// it was read under. The tag is what lets the cache be safe without write-path
// invalidation: an overwritten block is re-persisted under a higher sequence
// number, so a stale entry fails the check at lookup and is treated as a miss
// rather than served.
type cachedBlock struct {
	seqNum uint64
	data   []byte
	origin *inheritedCacheOrigin
}

type inheritedCacheOrigin struct {
	volume     string
	uuid       [4]byte
	nameHash   [32]byte
	objectID   uint64
	chunkEpoch uint64
	offset     uint32
}

// Cache is a bounded plaintext block cache sitting beside the authoritative
// block index, not inside it. Eviction drops cached data only; the persisted
// location of a block always remains resolvable from the extent index.
type Cache struct {
	mu     sync.RWMutex
	lru    *shardedLRU
	Config CacheConfig
}

// get returns the cached plaintext for a block only if it was cached under the
// sequence number the caller resolved, so a superseded copy is never served.
func (c *Cache) get(block, seqNum uint64) ([]byte, bool) {
	return c.getFrom(block, seqNum, nil)
}

func (c *Cache) getFrom(block, seqNum uint64, origin *inheritedCacheOrigin) ([]byte, bool) {
	if c.Config.Size == 0 {
		return nil, false
	}
	cb, ok := c.lru.Get(block)
	if !ok || cb.seqNum != seqNum || (cb.origin == nil) != (origin == nil) {
		return nil, false
	}
	if origin != nil && *cb.origin != *origin {
		return nil, false
	}
	return cb.data, true
}

// purge drops every cached block. The authoritative index is untouched: every
// block stays resolvable from its persisted location.
func (c *Cache) purge() {
	if c.lru != nil {
		c.lru.Purge()
	}
}

// cacheFetched stores the plaintext of every block that was just fetched from a
// backend. It takes the per-block request records rather than caching from
// inside the fetch helpers, because those coalesce blocks into runs carrying a
// single SeqNum -- the wrong granularity to tag a cache entry with.
func (vb *VB) cacheFetched(data []byte, runs ...ConsecutiveBlocks) {
	if vb.Cache.Config.Size == 0 {
		return
	}
	for _, cbs := range runs {
		for _, cb := range cbs {
			vb.Cache.put(cb.StartBlock, cb.SeqNum, data[cb.OffsetStart:cb.OffsetEnd])
		}
	}
}

// put stores a copy of data. The caller's buffer is cloned because it is
// usually a window into a larger read buffer that it will keep writing to.
func (c *Cache) put(block, seqNum uint64, data []byte) {
	c.putFrom(block, seqNum, data, nil)
}

func (c *Cache) putFrom(block, seqNum uint64, data []byte, origin *inheritedCacheOrigin) {
	if c.Config.Size == 0 {
		return
	}
	c.lru.Add(block, cachedBlock{seqNum: seqNum, data: bytes.Clone(data), origin: origin})
}

type ObjectMap struct {
	Objects map[uint64]Block
}

type BlockCache struct {
	Data []byte
}

type Block struct {
	Data   []byte `json:"Data"`
	SeqNum uint64 `json:"SeqNum"`
	Block  uint64 `json:"Block"`
	Offset uint64 `json:"Offset"`
	Len    uint64 `json:"Len"`
}

type BlockOptimised struct {
	SeqNum uint64 `json:"SeqNum"`
	Index  int    `json:"Index"`
}

type Blocks struct {
	Blocks []Block `json:"Blocks"`
	mu     sync.RWMutex
}

type BlocksToObject struct {
	mu    sync.RWMutex
	dirty atomic.Bool

	lookup extentIndex[BlockLookup]

	// fractureScratch is reused across insertCoalescedLocked calls to hold the
	// overlapping entries, which must be collected before the index is mutated.
	fractureScratch []BlockLookup

	// trackChanges records each run createChunkFile installs into changes,
	// for a format-2 volume's next delta. replaced marks a wholesale
	// replacement of the map, which the next commit writes as a base.
	trackChanges bool
	changes      []BlockLookup
	replaced     bool
}

type BlockLookup struct {
	SeqNums []uint64

	StartBlock uint64
	ObjectID   uint64
	ChunkEpoch uint64

	// SeqNum is the chunk-write generation that produced this block's
	// ciphertext on the backend. Drives nonce + AAD reconstruction on the
	// decrypt path: the on-disk chunk carries no nonce, so the per-block
	// SeqNum here is the only source. Always populated from BlockEntry.SeqNum
	// in createChunkFile (zero for blocks written by pre-encryption code paths
	// — those volumes are unreadable post-cutover by design).
	//
	// For NumBlocks == 1 this is the block's own SeqNum. For NumBlocks > 1
	// it is StartBlock's SeqNum only, kept for wire-format compatibility;
	// SeqNums above carries every block's own value, since blocks in a run
	// are not guaranteed to share one.
	SeqNum uint64

	ObjectOffset uint32
	NumBlocks    uint16
}

// start returns the inclusive lower bound of the block range this entry
// covers.
func (bl BlockLookup) start() uint64 {
	return bl.StartBlock
}

// end returns the exclusive upper bound of the block range this entry
// covers.
func (bl BlockLookup) end() uint64 {
	return bl.StartBlock + uint64(bl.NumBlocks)
}

// seqNumAt returns the SeqNum for the block at zero-based position i within
// this entry's run, falling back to SeqNum when SeqNums wasn't populated
// (always correct for the common NumBlocks == 1 case).
func (bl BlockLookup) seqNumAt(i int) uint64 {
	if i >= 0 && i < len(bl.SeqNums) {
		return bl.SeqNums[i]
	}
	return bl.SeqNum
}

// offsetAt returns the on-disk object offset for the block at zero-based
// position i within this entry's run, given the chunk's per-block byte
// stride (BlockSize, or BlockSize+16 on encrypted volumes).
func (bl BlockLookup) offsetAt(i int, stride uint32) uint32 {
	return bl.ObjectOffset + safecast.IntToUint32(i)*stride
}

// sliceSeqNums returns the SeqNums for block positions [from, to) within
// bl's run, suitable for building a fractured head/tail entry. Falls back
// to a single-element slice derived from seqNumAt when bl.SeqNums wasn't
// populated, so a fractured single-block (NumBlocks == 1) entry never loses
// its SeqNum.
func (bl BlockLookup) sliceSeqNums(from, to int) []uint64 {
	if from >= to {
		return nil
	}
	out := make([]uint64, to-from)
	for i := from; i < to; i++ {
		out[i-from] = bl.seqNumAt(i)
	}
	return out
}

// expandBlockLookup returns bl as a slice of single-block (NumBlocks == 1)
// entries, one per block in its run. Used to preserve the on-disk
// WAL/checkpoint wire format (one fixed 34-byte record per physical block)
// exactly as before extent coalescing was introduced.
func expandBlockLookup(bl BlockLookup, stride uint32) []BlockLookup {
	out := make([]BlockLookup, bl.NumBlocks)
	for i := range out {
		out[i] = BlockLookup{
			StartBlock:   bl.StartBlock + uint64(i),
			NumBlocks:    1,
			ObjectID:     bl.ObjectID,
			ChunkEpoch:   bl.ChunkEpoch,
			ObjectOffset: bl.offsetAt(i, stride),
			SeqNum:       bl.seqNumAt(i),
		}
	}
	return out
}

func (bl BlockLookup) chunkRef() types.ChunkRef {
	return types.ChunkRef{Epoch: bl.ChunkEpoch, ID: bl.ObjectID}
}

type ConsecutiveBlock struct {
	BlockPosition uint64
	StartBlock    uint64
	NumBlocks     uint16
	OffsetStart   uint64
	OffsetEnd     uint64
	ObjectID      uint64
	ChunkEpoch    uint64
	ObjectOffset  uint32
	// SeqNum is the chunk-write generation that sealed this block's
	// ciphertext, used on pre-coalesce per-block entries (NumBlocks=1)
	// populated from BlockLookup.SeqNum or BlockEntry.SeqNum.
	// After coalescing, SeqNums holds the per-block SeqNums for the full
	// run and SeqNum is left zero — openChunkRun iterates SeqNums for nonce
	// + AAD reconstruction. Unused on unencrypted reads.
	SeqNum  uint64
	SeqNums []uint64
}

type ConsecutiveBlocks []ConsecutiveBlock

// resolveBlockLookup finds the coalesced entry covering block, if any,
// returning it together with block's zero-based position within that
// entry's run (0 for a direct StartBlock hit). Callers must hold
// BlocksToObject.mu for at least reading.
func (b *BlocksToObject) resolveBlockLookup(block uint64) (BlockLookup, int, bool) {
	bl, ok := b.lookup.find(block)
	if !ok {
		return BlockLookup{}, 0, false
	}
	return bl, safecast.Uint64ToInt(block - bl.StartBlock), true
}

// supersedesLocked reports whether candidate is strictly newer than whatever
// the block map already holds for that block, so it may repoint it.
//
// The comparison is against the covering entry's SeqNum for THAT block, via
// seqNumAt. A coalesced extent's own SeqNum is its first block's, and the rest
// of the run carries values that can be higher or lower, so comparing against
// the extent gets the answer wrong in both directions.
//
// Caller must hold BlocksToObject.mu.
func (vb *VB) supersedesLocked(candidate Block) bool {
	existing, index, found := vb.BlocksToObject.resolveBlockLookup(candidate.Block)
	return !found || existing.seqNumAt(index) < candidate.SeqNum
}

// classifyRun gives the same verdict as supersedesLocked for each candidate in
// run, reached by merging two ordered sequences rather than descending the tree
// once per block. Verdicts are appended to dst.
//
// run must be consecutive and ascending, and overlaps must be exactly the
// extents intersecting it, in ascending start order -- which is what
// collectOverlaps returns. Extents are disjoint but need not be contiguous: a
// candidate falling in a gap between two of them is mapped by neither.
func classifyRun(overlaps []BlockLookup, run []Block, dst []bool) []bool {
	ext := 0
	for _, candidate := range run {
		// Both inputs ascend, so the cursor only ever moves forward: the whole
		// run costs one pass over the overlaps rather than a descent per block.
		for ext < len(overlaps) && overlaps[ext].end() <= candidate.Block {
			ext++
		}
		if ext == len(overlaps) || overlaps[ext].StartBlock > candidate.Block {
			dst = append(dst, true) // nothing maps this block
			continue
		}
		existing := overlaps[ext]
		mapped := existing.seqNumAt(safecast.Uint64ToInt(candidate.Block - existing.StartBlock))
		dst = append(dst, mapped < candidate.SeqNum)
	}
	return dst
}

// insertCoalescedLocked inserts newEntry into BlockLookup, fracturing any
// overlapping existing entries into their surviving head/tail; stride
// recomputes the tail's ObjectOffset. Caller must hold BlocksToObject.mu.
//
// gcRefcount, if non-nil, counts live blocks per chunk and is updated per
// removed and added entry, since a fracture can leave zero, one or two
// survivors of the same chunk.
func (b *BlocksToObject) insertCoalescedLocked(newEntry BlockLookup, stride uint32, gcRefcount map[types.ChunkRef]uint64) {
	newStart := newEntry.StartBlock
	newEnd := newEntry.end()

	// Collect the overlapping entries before touching the index: fracturing
	// deletes and reinserts, which cannot be done during an ordered walk.
	b.fractureScratch = b.lookup.collectOverlaps(b.fractureScratch[:0], newStart, newEnd)

	for _, existing := range b.fractureScratch {
		exStart := existing.StartBlock
		exEnd := existing.end()

		b.lookup.remove(exStart)
		if gcRefcount != nil {
			ref := existing.chunkRef()
			gcRefcount[ref] -= min(gcRefcount[ref], uint64(existing.NumBlocks))
		}

		// Surviving head: [exStart, newStart)
		if exStart < newStart {
			headLen := safecast.Uint64ToInt(newStart - exStart)
			head := BlockLookup{
				StartBlock:   exStart,
				NumBlocks:    safecast.IntToUint16(headLen),
				ObjectID:     existing.ObjectID,
				ChunkEpoch:   existing.ChunkEpoch,
				ObjectOffset: existing.ObjectOffset,
				SeqNum:       existing.seqNumAt(0),
				SeqNums:      existing.sliceSeqNums(0, headLen),
			}
			b.lookup.set(head)
			if gcRefcount != nil {
				gcRefcount[head.chunkRef()] += uint64(head.NumBlocks)
			}
		}

		// Surviving tail: [newEnd, exEnd)
		if exEnd > newEnd {
			tailStart := newEnd
			tailOffset := safecast.Uint64ToInt(tailStart - exStart)
			tailLen := safecast.Uint64ToInt(exEnd - tailStart)
			tail := BlockLookup{
				StartBlock:   tailStart,
				NumBlocks:    safecast.IntToUint16(tailLen),
				ObjectID:     existing.ObjectID,
				ChunkEpoch:   existing.ChunkEpoch,
				ObjectOffset: existing.offsetAt(tailOffset, stride),
				SeqNum:       existing.seqNumAt(tailOffset),
				SeqNums:      existing.sliceSeqNums(tailOffset, tailOffset+tailLen),
			}
			b.lookup.set(tail)
			if gcRefcount != nil {
				gcRefcount[tail.chunkRef()] += uint64(tail.NumBlocks)
			}
		}
	}

	b.lookup.set(newEntry)
	if gcRefcount != nil {
		gcRefcount[newEntry.chunkRef()] += uint64(newEntry.NumBlocks)
	}
}

// coalesceBlockLookup merges a flat, one-entry-per-block map (as decoded
// from on-disk WAL/checkpoint records) into maximal coalesced runs keyed by
// StartBlock, using the same adjacency criteria as createChunkFile so a
// checkpoint round trip reproduces the same extents.
//
// The on-disk NumBlocks field is ignored for merge math — it's a legacy
// per-run countdown, not a run length, and trusting it would corrupt
// per-block AEAD nonces on reload. Runs are rebuilt from geometry alone.
func coalesceBlockLookup(flat map[uint64]BlockLookup, stride uint32) map[uint64]BlockLookup {
	out := make(map[uint64]BlockLookup, len(flat))
	if len(flat) == 0 {
		return out
	}

	keys := make([]uint64, 0, len(flat))
	for k := range flat {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	i := 0
	for i < len(keys) {
		first := flat[keys[i]]
		seqNums := []uint64{first.SeqNum}
		prev := first
		j := i + 1
		for j < len(keys) {
			cand := flat[keys[j]]
			// prev covers a single block, so the next block number is
			// prev.StartBlock+1 and its object offset is one stride further in.
			if cand.StartBlock == prev.StartBlock+1 &&
				cand.ObjectID == first.ObjectID && cand.ChunkEpoch == first.ChunkEpoch &&
				cand.ObjectOffset == prev.ObjectOffset+stride {
				seqNums = append(seqNums, cand.SeqNum)
				prev = cand
				j++
				continue
			}
			break
		}

		merged := BlockLookup{
			StartBlock:   first.StartBlock,
			NumBlocks:    safecast.IntToUint16(len(seqNums)),
			ObjectID:     first.ObjectID,
			ChunkEpoch:   first.ChunkEpoch,
			ObjectOffset: first.ObjectOffset,
			SeqNum:       first.SeqNum,
			SeqNums:      seqNums,
		}
		out[merged.StartBlock] = merged
		i = j
	}
	return out
}

type BlocksMap map[uint64]Block

type BlocksMapOptimised map[uint64]BlockOptimised

type WAL struct {
	DB       []*os.File
	WallNum  atomic.Uint64
	BaseDir  string
	WALMagic [4]byte

	// dirty tracks whether there are unflushed writes since last sync
	// Uses atomic for lock-free access from write path and sync goroutine
	dirty atomic.Bool

	// syncMu serialises the fsync. A caller arriving while one is in flight
	// must wait for it rather than read the cleared dirty flag and conclude
	// its own record is already durable.
	syncMu sync.Mutex

	rollbackErr  error // guarded by mu
	appendFile   func(*os.File, []byte) (int, error)
	truncateFile func(*os.File, int64) error
	syncFile     func(*os.File) error
	syncDir      func(string) error
	removeFile   func(string) error

	mu sync.RWMutex
}

// WALShard represents a single shard of a sharded WAL.
// Each shard has its own file and mutex, so writes to different shards
// have zero lock contention.
type WALShard struct {
	DB    *os.File
	dirty atomic.Bool

	// syncMu serialises this shard's fsync, for the same reason as WAL.syncMu.
	syncMu  sync.Mutex
	mu      sync.RWMutex
	shardID int
	owner   *ShardedWAL

	// size is the shard file's length at its last record boundary, guarded
	// by mu. rollbackErr is set once a torn append could not be truncated
	// away; the shard then refuses every append and sync.
	size        int64
	rollbackErr atomic.Pointer[error]
}

// ShardedWAL splits the WAL into NumShards parallel files.
// Blocks are routed to shards via blockNum & ShardMask.
// During consolidation, all shards are merged into unified 4MB chunks.
type ShardedWAL struct {
	Shards   [NumShards]*WALShard
	WallNum  atomic.Uint64
	BaseDir  string
	WALMagic [4]byte

	// Test hooks for the shard file calls; nil uses the os call.
	appendFile   func(*os.File, []byte) (int, error)
	truncateFile func(*os.File, int64) error
	syncFile     func(*os.File) error
	createFile   func(string) (*os.File, error)
	syncDir      func(string) error
}

func (sw *ShardedWAL) write(f *os.File, b []byte) (int, error) {
	if sw.appendFile != nil {
		return sw.appendFile(f, b)
	}
	return f.Write(b)
}

func (sw *ShardedWAL) sync(f *os.File) error {
	if sw.syncFile != nil {
		return sw.syncFile(f)
	}
	return f.Sync()
}

func (sw *ShardedWAL) create(name string) (*os.File, error) {
	if sw.createFile != nil {
		return sw.createFile(name)
	}
	return os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_APPEND|os.O_RDWR, 0600)
}

func (sw *ShardedWAL) truncate(f *os.File, size int64) error {
	if sw.truncateFile != nil {
		return sw.truncateFile(f, size)
	}
	return f.Truncate(size)
}

// mkdirDurable creates dir and any missing parents, then syncs dir and every
// ancestor up to the root. A retry cannot tell which ancestors an earlier
// attempt created, so every attempt syncs them all; a clean directory is cheap.
func (sw *ShardedWAL) mkdirDurable(dir string) error {
	dir = filepath.Clean(dir)
	if err := os.MkdirAll(dir, 0750); err != nil {
		return err
	}
	for d := dir; ; d = filepath.Dir(d) {
		if err := sw.syncDirEntry(d); err != nil {
			return fmt.Errorf("sync WAL directory %s: %w", d, err)
		}
		if filepath.Dir(d) == d {
			return nil
		}
	}
}

func (sw *ShardedWAL) syncDirEntry(dir string) error {
	if sw.syncDir != nil {
		return sw.syncDir(dir)
	}
	return fsyncDir(dir)
}

// appendLocked appends one encoded record to shard, whose mu the caller
// holds. A torn append is truncated back to the last record boundary; if
// that fails, the shard refuses every later append and sync.
func (sw *ShardedWAL) appendLocked(shard *WALShard, record []byte) error {
	if failed := shard.rollbackErr.Load(); failed != nil {
		return *failed
	}
	if shard.DB == nil {
		return fmt.Errorf("sharded WAL shard %d is not open", shard.shardID)
	}
	n, err := sw.write(shard.DB, record)
	if n > 0 {
		shard.dirty.Store(true)
	}
	if err == nil && n == len(record) {
		shard.size += int64(n)
		return nil
	}
	if err == nil {
		err = io.ErrShortWrite
	}
	if n == 0 {
		return fmt.Errorf("append to sharded WAL shard %d: %w", shard.shardID, err)
	}
	if truncErr := sw.truncate(shard.DB, shard.size); truncErr != nil {
		failed := fmt.Errorf("sharded WAL shard %d rollback to %d failed after append of %d/%d bytes: %w",
			shard.shardID, shard.size, n, len(record), errors.Join(err, truncErr))
		shard.rollbackErr.Store(&failed)
		return failed
	}
	return fmt.Errorf("sharded WAL shard %d write failed (truncated to %d) after append of %d/%d bytes: %w",
		shard.shardID, shard.size, n, len(record), err)
}

type VolumeConfig struct {
	VolumeMetadata VolumeMetadata      `json:"VolumeMetadata"`
	AMIMetadata    AMIMetadata         `json:"AMIMetadata"`
	Modification   *VolumeModification `json:"Modification,omitempty"`
}

// VolumeModification records the most recent ModifyVolume request against a
// volume. It mirrors the AWS EC2 VolumeModification shape so the spinifex API
// edge can convert with no field gymnastics. A single record is kept per
// volume; a subsequent ModifyVolume overwrites it.
type VolumeModification struct {
	VolumeID           string    `json:"VolumeID"`
	ModificationState  string    `json:"ModificationState"` // "modifying"|"optimizing"|"completed"|"failed"
	Progress           int64     `json:"Progress"`
	StatusMessage      string    `json:"StatusMessage,omitempty"`
	OriginalSize       int64     `json:"OriginalSize"`
	OriginalIops       int64     `json:"OriginalIops"`
	OriginalVolumeType string    `json:"OriginalVolumeType"`
	TargetSize         int64     `json:"TargetSize"`
	TargetIops         int64     `json:"TargetIops"`
	TargetVolumeType   string    `json:"TargetVolumeType"`
	StartTime          time.Time `json:"StartTime"`
	EndTime            time.Time `json:"EndTime,omitzero"`
}

// VolumeMetadata is a volume's meta-data.
type VolumeMetadata struct {
	VolumeID            string            `json:"VolumeID"`   // e.g. "vol-0abcd1234ef567890"
	VolumeName          string            `json:"VolumeName"` // Optional name for UI or tagging
	TenantID            string            `json:"TenantID"`   // For multi-tenant support
	SizeGiB             uint64            `json:"SizeGiB"`    // Volume size in GiB
	State               string            `json:"State"`      // "creating", "available", "in-use", "deleted"
	CreatedAt           time.Time         `json:"CreatedAt"`
	AttachedAt          time.Time         `json:"AttachedAt"`          // When volume was attached to instance
	AvailabilityZone    string            `json:"AvailabilityZone"`    // Optional: "us-west-1a"
	AttachedInstance    string            `json:"AttachedInstance"`    // Instance ID (if any)
	DeviceName          string            `json:"DeviceName"`          // e.g. "/dev/nbd1"
	VolumeType          string            `json:"VolumeType"`          // e.g. "gp3", "io1"
	IOPS                int               `json:"IOPS"`                // For provisioned volumes
	Throughput          int               `json:"Throughput"`          // gp3 MiB/s (125-1000); zero means unset/pre-field volume
	Tags                map[string]string `json:"Tags"`                // User-defined metadata
	SnapshotID          string            `json:"SnapshotID"`          // If created from a snapshot
	DeleteOnTermination bool              `json:"DeleteOnTermination"` // Whether to delete volume when instance terminates
}

type AMIMetadata struct {
	ImageID         string            `json:"ImageID"` // e.g. "ami-0fbce8adcf7e5166f"
	Name            string            `json:"Name"`    // e.g. "debian-12-cloud"
	Description     string            `json:"Description"`
	Architecture    string            `json:"Architecture"`    // "x86_64", "arm64"
	PlatformDetails string            `json:"PlatformDetails"` // "Linux/UNIX"
	CreationDate    time.Time         `json:"CreationDate"`
	RootDeviceType  string            `json:"RootDeviceType"`         // "ebs"
	Virtualization  string            `json:"Virtualization"`         // "hvm"
	ImageOwnerAlias string            `json:"ImageOwnerAlias"`        // e.g. "spinifex"
	VolumeSizeGiB   uint64            `json:"VolumeSizeGiB"`          // Size of the root image
	SnapshotID      string            `json:"SnapshotID"`             // Snapshot ID for zero-copy cloning
	BootMode        string            `json:"BootMode,omitempty"`     // "bios" | "uefi" | "uefi-preferred"; empty for legacy AMIs registered before this field existed
	Distro          string            `json:"Distro,omitempty"`       // e.g. "debian", "ubuntu", "rocky", "alpine"; empty for AMIs registered before this field existed
	DistroFamily    string            `json:"DistroFamily,omitempty"` // "debian" | "rhel" | "alpine"; drives cloud-init template branching. Empty defaults to debian-family rendering at launch time.
	Tags            map[string]string `json:"Tags"`                   // Metadata tags
	State           string            `json:"State,omitempty"`        // "pending" | "available"; empty for AMIs registered before this field existed, treated as available
}

// Error messages

var ErrZeroBlock = errors.New("zero block")
var ErrRequestTooLarge = errors.New("request too large")
var ErrRequestOutOfRange = errors.New("request out of range")
var ErrRequestBlockSize = errors.New("request must be a multiple of block size")
var ErrRequestBufferEmpty = errors.New("request requires a buffer > 0")

// ErrNoSpace is returned by WriteAtCtx once the backendFull latch is set (see
// the VB.backendFull field doc). Re-exports types.ErrNoSpace, the sentinel
// the backends/file and backends/s3 packages return, so callers can use
// errors.Is(err, viperblock.ErrNoSpace) without importing types.
var ErrNoSpace = types.ErrNoSpace

// ErrStateNotFound is returned by LoadState when both the local file and the
// backend object are genuinely absent (NoSuchKey/os.ErrNotExist). The volume
// has no persisted state — caller decides whether that is expected (newly
// created volume pre-SaveState) or a hard error (recovery of an existing
// volume).
var ErrStateNotFound = errors.New("viperblock: state not found")

// ErrStateBackendUnavailable is returned when a state read fails with a
// transient backend error. Callers should retry with backoff.
var ErrStateBackendUnavailable = errors.New("viperblock: state backend unavailable")

// ErrSnapshotVolumeMismatch is returned when an operation that must run on a
// snapshot's own source volume is attempted from a different volume. It is a
// caller error — the request named the wrong volume — so callers should
// classify it as invalid input rather than as a fault in this volume.
var ErrSnapshotVolumeMismatch = errors.New("viperblock: snapshot belongs to another volume")

// ErrEncryptionMismatch is returned when the runtime master key and the
// persisted VBState disagree on whether the volume is encrypted, when the
// KeyFingerprint on disk does not match the loaded key, or when the flag
// and the key disagree.
var ErrEncryptionMismatch = errors.New("viperblock: encryption configuration mismatch")

// ErrIntegrity wraps every AEAD-open failure on the read paths (WAL replay,
// chunk read, snapshot-clone base read). A non-nil unwrap of ErrIntegrity
// means an attacker either tampered with on-disk ciphertext / tag, swapped
// one volume's chunk into another's prefix, or replayed an older authentic
// ciphertext at the same offset. Callers must fail-closed on any wrap.
var ErrIntegrity = errors.New("viperblock: integrity check failed")

// ErrStateTorn wraps the VBState read failures whose shape is a partial write
// rather than tampering: a split envelope, an unparseable payload, or a JSON
// body that ends early. It always accompanies ErrIntegrity, so callers that
// fail-closed on ErrIntegrity keep doing so unless they opt in. A failed AEAD
// tag over a well-formed envelope is never torn — those bytes arrived whole
// and did not verify, which is tampering and stays fatal.
var ErrStateTorn = errors.New("viperblock: state copy is torn")

// ErrPreEncryptionFormat is returned when an encrypted runtime
// (EncryptionEnabled=true) encounters an on-disk artifact that still carries
// the pre-encryption magic — VBCH for chunks, VBWL for the single-file WAL.
// Without this dedicated signal the chunk read path would try to AEAD-open
// plaintext bytes and surface a generic ErrIntegrity, leaving operators with
// no actionable migration cue. The supported migration path is a hard cutover:
// create a new encrypted volume and copy data across via guest-side tooling
// (dd, filesystem-level copy). Callers must refuse to open the volume.
var ErrPreEncryptionFormat = errors.New("viperblock: chunk has pre-encryption format (VBCH) but volume opened with EncryptionEnabled=true; create a new encrypted volume and copy data across via guest-side tooling")

// ErrWALAlreadyOpen is returned by OpenWAL when the target WAL file already
// has content. Every normal caller (boot, rotation) targets a walNum that
// RecoverLocalWALs has just drained/removed or that was freshly incremented,
// so a non-empty file here means another writer already opened it — most
// likely a second concurrent VB instance racing the same volume. Appending a
// second header would land mid-stream, which the WAL reader cannot parse
// (it validates the header once, at offset 0, then reads fixed-size records).
var ErrWALAlreadyOpen = errors.New("viperblock: WAL file already has content, refusing to append a second header")

// ErrWALHeaderShort is returned by readWALFileForRecovery when a WAL file is
// smaller than the header, e.g. a crash between create and header flush. It
// holds no recoverable records, so RecoverLocalWALs deletes it on sight
// rather than keeping it for retry.
var ErrWALHeaderShort = errors.New("viperblock: WAL file too short to contain a header")

// classifyStateLoad maps the local and backend LoadStateRequest errors into a
// sentinel suitable for callers. The local read is informational — its
// absence is normal on multi-node deployments and post-restart recovery. The
// backend error drives the classification: a not-found there means the
// volume has no persisted state (genuine "new volume"), anything else means
// the backend is transiently unreachable.
//
// Backends signal missing objects with os.ErrNotExist and deterministic
// failures with types.ErrBackendNonRetryable. Other errors are transient.
func classifyStateLoad(localErr, backendErr error) error {
	if errors.Is(backendErr, types.ErrBackendNonRetryable) {
		return backendErr
	}
	if backendErr != nil && !errors.Is(backendErr, os.ErrNotExist) {
		return fmt.Errorf("%w: %w", ErrStateBackendUnavailable, backendErr)
	}
	localMissing := localErr == nil || errors.Is(localErr, os.ErrNotExist)
	backendMissing := backendErr == nil || errors.Is(backendErr, os.ErrNotExist)
	if localMissing && backendMissing {
		return ErrStateNotFound
	}
	return fmt.Errorf("%w: state present but BlockSize=0", ErrStateNotFound)
}

// getSystemMemory returns the total system memory in bytes.
func getSystemMemory() uint64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.Sys
}

// calculateCacheSize calculates the number of blocks that can fit in the cache
// based on the system memory and block size.
func calculateCacheSize(blockSize uint32, percent int) int {
	if percent <= 0 || percent > 100 {
		percent = 30 // default to 30%
	}

	systemMemory := getSystemMemory()
	cacheMemory := (systemMemory * safecast.IntToUint64(percent)) / 100

	return safecast.Uint64ToInt(cacheMemory / uint64(blockSize))
}

// SetCacheSize sets the size of the LRU cache in number of blocks.
func (vb *VB) SetCacheSize(size int, percentage int) error {
	if size < 0 {
		return fmt.Errorf("cache size must be greater than 0")
	}

	if size == 0 {
		// Disable the cache
		vb.Cache.Config.Size = 0
		vb.Cache.Config.UseSystemMemory = false
		vb.Cache.Config.SystemMemoryPercent = 0
		return nil
	}

	vb.Cache.mu.Lock()
	defer vb.Cache.mu.Unlock()

	// Create new LRU cache with specified size
	newCache, err := newShardedLRU(size)
	if err != nil {
		return fmt.Errorf("failed to create new LRU cache: %w", err)
	}

	// Replace old cache with new one
	vb.Cache.lru = newCache
	vb.Cache.Config.Size = size

	if percentage > 0 {
		vb.Cache.Config.UseSystemMemory = true
		vb.Cache.Config.SystemMemoryPercent = percentage
	} else {
		vb.Cache.Config.UseSystemMemory = false
		vb.Cache.Config.SystemMemoryPercent = 0
	}

	return nil
}

// SetCacheSystemMemory sets the cache size based on a percentage of system memory.
func (vb *VB) SetCacheSystemMemory(percent int) error {
	if percent <= 0 || percent > 100 {
		return fmt.Errorf("system memory percentage must be between 1 and 100")
	}

	size := calculateCacheSize(vb.BlockSize, percent)

	return vb.SetCacheSize(size, percent)
}

func newVB(config *VB, btype string, backendConfig any) (vb *VB, err error) {
	var backend types.Backend

	if config == nil {
		return nil, fmt.Errorf("config must not be nil")
	}

	// Volume name and size are set by the backend
	if config.VolumeName == "" || config.VolumeSize == 0 {
		return nil, fmt.Errorf("volume name and size must be set")
	}

	// Encryption invariant: the flag and the key must agree.
	if config.EncryptionEnabled && config.MasterKey == nil {
		return nil, fmt.Errorf("%w: EncryptionEnabled=true requires MasterKey", ErrEncryptionMismatch)
	}
	if !config.EncryptionEnabled && config.MasterKey != nil {
		return nil, fmt.Errorf("%w: MasterKey provided but EncryptionEnabled=false", ErrEncryptionMismatch)
	}

	// log is this instance's logger: config.Logger if the caller supplied
	// one, otherwise slog.Default() so an embedder's own logger is honored.
	// Never slog.SetDefault — a library must not mutate its caller's global.
	log := config.Logger
	if log == nil {
		log = slog.Default()
	}

	switch btype {
	case "file":
		//volumeName = backendConfig.(file.FileConfig).VolumeName
		//volumeSize = backendConfig.(file.FileConfig).VolumeSize
		fileBackend, err := file.New(backendConfig)
		if err != nil {
			return nil, err
		}
		backend = fileBackend
	case "s3":
		//volumeName = backendConfig.(s3.S3Config).VolumeName
		//volumeSize = backendConfig.(s3.S3Config).VolumeSize
		s3Backend, err := s3.New(backendConfig)
		if err != nil {
			return nil, err
		}
		backend = s3Backend
	default:
		return nil, fmt.Errorf("unsupported backend type %q", btype)
	}
	backend.SetLogger(log)

	if config.BlockSize == 0 {
		config.BlockSize = DefaultBlockSize
	}

	if config.ObjBlockSize == 0 {
		config.ObjBlockSize = DefaultObjBlockSize
	}

	if config.BaseDir == "" {
		config.BaseDir = "/tmp/viperblock"
	}

	// walBaseDir defaults to BaseDir so an unset WALBaseDir is a no-op: WAL,
	// BlockToObjectWAL, and ShardedWAL land under BaseDir exactly as before.
	walBaseDir := config.BaseDir
	if config.WALBaseDir != "" {
		walBaseDir = config.WALBaseDir
	}

	if config.FlushInterval == 0 {
		config.FlushInterval = DefaultFlushInterval
	}

	if config.FlushSize == 0 {
		config.FlushSize = DefaultFlushSize
	}

	if config.MaxPendingBytes == 0 {
		config.MaxPendingBytes = DefaultMaxPendingBytes
	}

	// UploadWorkers: 0 means use default, negative is clamped to 1 (serial).
	if config.UploadWorkers == 0 {
		config.UploadWorkers = DefaultUploadWorkers
	} else if config.UploadWorkers < 0 {
		config.UploadWorkers = 1
	}

	// WALSyncInterval: 0 means use default, negative means disabled
	if config.WALSyncInterval == 0 {
		config.WALSyncInterval = DefaultWALSyncInterval
	}
	// ChunkUploadInterval: 0 means use default, negative means disabled
	if config.ChunkUploadInterval == 0 {
		config.ChunkUploadInterval = DefaultChunkUploadInterval
	}
	// GCInterval: 0 means use default, negative means disabled (periodic
	// sweep only; Close/DrainToBackend still run one on the way out).
	// Applied regardless of GCEnabled, which StartChunkUploader gates on.
	if config.GCInterval == 0 {
		config.GCInterval = DefaultGCInterval
	}

	var lruCache *shardedLRU

	if config.Cache.Config.Size == 0 {
		// Size 0 is the established "no cache" request; callers that want one
		// set it explicitly (spinifex passes DefaultCacheBlocks).
		config.Cache.Config.UseSystemMemory = false
		config.Cache.Config.SystemMemoryPercent = 0
	} else {
		// Create LRU cache with calculated size. lru.New only fails on a
		// non-positive size, so this is a caller config error, not fatal.
		lruCache, err = newShardedLRU(config.Cache.Config.Size)
		if err != nil {
			return nil, fmt.Errorf("failed to create LRU cache: %w", err)
		}
	}

	// Calculate initial cache size based on 30% of system memory
	//initialCacheSize := calculateCacheSize(config.BlockSize, 30)

	// Encrypted volumes use VBCE chunks and VBWE WAL records (AEAD-sealed, no
	// CRC), in the single-file WAL and in every shard; unencrypted volumes keep
	// VBCH and VBWL.
	chunkMagic := [4]byte{'V', 'B', 'C', 'H'}
	walMagic := [4]byte{'V', 'B', 'W', 'L'}
	if config.EncryptionEnabled {
		chunkMagic = [4]byte{'V', 'B', 'C', 'E'}
		walMagic = [4]byte{'V', 'B', 'W', 'E'}
	}

	vb = &VB{
		VolumeName:            config.VolumeName,
		VolumeSize:            config.VolumeSize,
		BlockSize:             config.BlockSize,
		ObjBlockSize:          config.ObjBlockSize,
		FlushInterval:         config.FlushInterval,
		FlushSize:             config.FlushSize,
		MaxPendingBytes:       config.MaxPendingBytes,
		UploadWorkers:         config.UploadWorkers,
		WALSyncInterval:       config.WALSyncInterval,
		ChunkUploadInterval:   config.ChunkUploadInterval,
		GCEnabled:             config.GCEnabled,
		GCSnapshotReclaim:     config.GCSnapshotReclaim,
		LeaseEpoch:            config.LeaseEpoch,
		QualifiedChunks:       config.QualifiedChunks,
		LaunchChunkIDs:        config.LaunchChunkIDs,
		MapDeleteDeferral:     config.MapDeleteDeferral,
		CompactMaxBytesPerSec: config.CompactMaxBytesPerSec,
		ResumeEpoch:           config.ResumeEpoch,
		ResumeHeadN:           config.ResumeHeadN,
		ResumeObjN:            config.ResumeObjN,
		GCInterval:            config.GCInterval,
		Writes:                Blocks{},
		WAL:                   WAL{BaseDir: walBaseDir, WALMagic: walMagic},
		BlockToObjectWAL:      WAL{BaseDir: walBaseDir, WALMagic: blockToObjectWALMagic},

		Cache: Cache{
			lru: lruCache,
			Config: CacheConfig{
				Size:                config.Cache.Config.Size,
				UseSystemMemory:     config.Cache.Config.UseSystemMemory,
				SystemMemoryPercent: config.Cache.Config.SystemMemoryPercent,
			},
		},
		Version: 1,

		ChunkMagic:     chunkMagic,
		BlocksToObject: BlocksToObject{},
		Backend:        backend,
		BaseDir:        config.BaseDir,
		VolumeConfig:   config.VolumeConfig,

		// Initialize UnifiedBlockStore for O(1) lookups (enabled by default)
		BlockStore:    NewUnifiedBlockStore(config.BlockSize),
		UseBlockStore: true,

		Role: config.Role,

		UseShardedWAL: config.UseShardedWAL,
		ShardedWAL:    NewShardedWAL(walBaseDir, walMagic),

		chunkUploadTrigger: make(chan struct{}, 1),

		MasterKey:         config.MasterKey,
		EncryptionEnabled: config.EncryptionEnabled,

		// A clone constructed straight from config (EBS CreateVolume from a
		// snapshot) carries its snapshot link here and nowhere else. Dropping
		// it would have SaveState persist an empty SnapshotID, so the next open
		// loads no base map and serves an all-zeros disk.
		SnapshotID:       config.SnapshotID,
		SourceVolumeName: config.SourceVolumeName,

		log: log,
	}

	if config.EncryptionEnabled {
		vb.aead = config.MasterKey.AEAD
		vb.volumeNameHash = computeVolumeNameHash(config.VolumeName)
	}

	vb.BlocksToObject.lookup.clear()
	if vb.GCEnabled {
		vb.gcRefcount = make(map[types.ChunkRef]uint64)
	}

	// New intentionally does not touch the process-wide slog default: a
	// library must never mutate its caller's global logger state. All log
	// lines go through vb.log (config.Logger, or slog.Default() when unset),
	// so embedders keep whatever logger they already installed. Standalone
	// entrypoints (nbdkit plugin bootstrap, viperblockd) opt into their own
	// process-wide default explicitly via otelsetup.SetDefaultJSONLogger.

	// Create the base directory if it doesn't exist
	if err := os.MkdirAll(filepath.Join(vb.BaseDir, vb.GetVolume()), 0750); err != nil {
		return nil, fmt.Errorf("failed to create base directory: %w", err)
	}

	// Create the checkpoint directory if it doesn't exist
	if err := os.MkdirAll(filepath.Join(vb.BaseDir, vb.GetVolume(), "checkpoints"), 0750); err != nil {
		return nil, fmt.Errorf("failed to create checkpoint directory: %w", err)
	}

	// When WALBaseDir puts the WAL on a separate device, its volume
	// directory needs to exist before any WAL open, not just the ones that
	// already MkdirAll their own target file.
	if walBaseDir != vb.BaseDir {
		if err := os.MkdirAll(filepath.Join(walBaseDir, vb.GetVolume()), 0750); err != nil {
			return nil, fmt.Errorf("failed to create WAL base directory: %w", err)
		}
	}

	vb.readAhead.reset()

	return vb, nil
}

// NewStateReader builds a VB that can read and verify this volume's persisted
// state and nothing else. It starts no background goroutines and records no
// volume-open event, because unlike New it does not make the caller a
// potential writer of the volume. Use it with ReadState.
func NewStateReader(config *VB, btype string, backendConfig any) (*VB, error) {
	return newVB(config, btype, backendConfig)
}

func New(config *VB, btype string, backendConfig any) (*VB, error) {
	vb, err := newVB(config, btype, backendConfig)
	if err != nil {
		return nil, err
	}

	// Start background WAL syncer for periodic fsync (if interval > 0)
	vb.StartWALSyncer()

	// Start background chunk uploader (if interval > 0)
	vb.StartChunkUploader()

	// Start the GC sweeper on its own goroutine (if GC enabled and interval > 0)
	vb.StartChunkGC()

	// Emit the volume-open event. Every New() starts a chunk uploader, so
	// every construction is a potential WRITER of this volume, not a reader --
	// which is why the open is worth recording with process identity. Opens
	// for one volume carrying two pids/roles mean two engines hold it.
	vb.engineHeld.Store(true)
	telemetry.RecordVolumeOpen(context.Background(), vb.VolumeName, vb.Role)
	vb.logger().Info("viperblock volume opened",
		"volume", vb.VolumeName, "role", vb.Role, "pid", os.Getpid(),
		"process", filepath.Base(os.Args[0]), "encrypted", vb.EncryptionEnabled)

	return vb, nil
}

// releaseEngine reports that this VB no longer holds its volume, exactly once
// and only if New recorded the open. Paired with the open event, this is what
// makes two engines holding one volume at the same time distinguishable from
// one engine handing the volume to another.
func (vb *VB) releaseEngine() {
	if !vb.engineHeld.CompareAndSwap(true, false) {
		return
	}
	telemetry.RecordVolumeClose(context.Background(), vb.VolumeName, vb.Role)
	vb.logger().Info("viperblock volume closed",
		"volume", vb.VolumeName, "role", vb.Role, "pid", os.Getpid(),
		"process", filepath.Base(os.Args[0]))
}

// Detach stops this engine's background goroutines and reports the volume
// released, without Close's flush and state save. It is for the short-lived
// engines a control plane opens for one operation and then abandons: those
// stop the goroutines and never reach Close, so without this the engine count
// only ever counts up and every volume eventually reads as permanently held.
//
// Unlike the hand-rolled stop pairs it replaces, this also stops the chunk GC
// sweeper, which New starts and those callers left running on an engine they
// had finished with.
func (vb *VB) Detach() {
	vb.StopChunkGC()
	vb.StopChunkUploader()
	vb.StopWALSyncer()
	vb.stopMapBackground()
	vb.releaseEngine()
}

// logger returns vb.log, falling back to slog.Default() for VB values
// assembled without going through New() (e.g. spinifex's snapshotRunningVolume
// path, which hand-builds a read-only VB sharing another instance's backend).
func (vb *VB) logger() *slog.Logger {
	if vb.log == nil {
		return slog.Default()
	}
	return vb.log
}

// SetDebug rebuilds this instance's logger (JSON to stderr, fanning out to
// an OTLP bridge if otelsetup.Init already configured one) at Debug or Error
// level. It only ever touches vb.log and the backend's logger — never the
// process-wide slog default — so it is safe for an embedded caller to have
// this called on its behalf.
func (vb *VB) SetDebug(debug bool) {
	level := slog.LevelError
	if debug {
		level = slog.LevelDebug
	}
	// Stderr, not stdout: as an nbdkit plugin viperblock's fd 1 is /dev/null
	// while fd 2 still reaches the parent's journald socket.
	vb.log = otelsetup.NewJSONLogger("viperblock", level, otelsetup.WithWriter(os.Stderr))
	if vb.Backend != nil {
		vb.Backend.SetLogger(vb.log)
	}
}

func (vb *VB) SetWALBaseDir(baseDir string) {
	vb.WAL.BaseDir = baseDir
}

func (vb *VB) SetBlockWALBaseDir(baseDir string) {
	vb.BlockToObjectWAL.BaseDir = baseDir
}

// StartWALSyncer starts a background goroutine that periodically fsyncs the WAL to disk.
// This implements the "group commit" pattern used by PostgreSQL (wal_writer_delay),
// BadgerDB (SyncWrites with ticker), and MongoDB (journalCommitInterval).
//
// The syncer only performs fsync when there are dirty (unflushed) writes,
// avoiding unnecessary disk I/O when the system is idle.
func (vb *VB) StartWALSyncer() {
	if vb.WALSyncInterval <= 0 {
		vb.logger().Debug("WAL syncer disabled (interval <= 0)")
		return
	}

	vb.bgMu.Lock()
	defer vb.bgMu.Unlock()

	// Already running: starting a second goroutine would orphan the first,
	// which would then keep syncing against fields the stopper has nil'd.
	if vb.walSyncStop != nil {
		return
	}

	vb.walSyncStop = make(chan struct{})
	vb.walSyncDone = make(chan struct{})
	vb.walSyncTicker = time.NewTicker(vb.WALSyncInterval)

	// The goroutine closes over locals, never the VB fields: the stopper nils
	// those, and a field read here would race that write however well the
	// stopper itself is locked.
	stop, done, ticker := vb.walSyncStop, vb.walSyncDone, vb.walSyncTicker

	go func() {
		defer close(done)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				if vb.UseShardedWAL {
					vb.syncShardedWALIfDirty()
				} else {
					vb.syncWALIfDirty()
				}
			case <-stop:
				// Final sync before shutdown
				if vb.UseShardedWAL {
					vb.syncShardedWALIfDirty()
				} else {
					vb.syncWALIfDirty()
				}
				return
			}
		}
	}()

	vb.logger().Debug("WAL syncer started", "interval", vb.WALSyncInterval)
}

// StopWALSyncer gracefully stops the background WAL sync goroutine.
// It signals the goroutine to stop and waits for it to complete its final sync.
func (vb *VB) StopWALSyncer() {
	vb.bgMu.Lock()
	defer vb.bgMu.Unlock()

	// Not running, or a concurrent caller already stopped it and nil'd the
	// fields while this one waited for the mutex. Either way it is stopped.
	if vb.walSyncStop == nil {
		return
	}

	close(vb.walSyncStop)
	<-vb.walSyncDone

	vb.walSyncStop = nil
	vb.walSyncDone = nil
	vb.walSyncTicker = nil

	vb.logger().Debug("WAL syncer stopped")
}

// StartChunkUploader starts a background goroutine that periodically calls
// DrainToBackend so snapshots have a reasonably current S3 view without
// blocking the guest fsync path.
func (vb *VB) StartChunkUploader() {
	if vb.ChunkUploadInterval <= 0 {
		vb.logger().Debug("chunk uploader disabled (interval <= 0)")
		return
	}

	vb.bgMu.Lock()
	defer vb.bgMu.Unlock()

	// Already running — see StartWALSyncer for why a second goroutine is not
	// merely redundant but unsafe.
	if vb.chunkUploadStop != nil {
		return
	}

	vb.chunkUploadStop = make(chan struct{})
	vb.chunkUploadDone = make(chan struct{})
	vb.chunkUploadTicker = time.NewTicker(vb.ChunkUploadInterval)

	// Locals, not VB fields, for the same reason as the WAL syncer.
	stop, done, ticker := vb.chunkUploadStop, vb.chunkUploadDone, vb.chunkUploadTicker

	go func() {
		defer close(done)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				// DrainToBackendCtx itself latches/clears backendFull on
				// ErrNoSpace/success, so a dropped error here is not
				// silently lost — WriteAtCtx's up-front gate will start
				// failing fast until a later drain clears the latch.
				if err := vb.DrainToBackendCtx(context.Background()); err != nil {
					vb.logger().Warn("chunk uploader: DrainToBackend failed", "err", err)
				}
			case <-vb.chunkUploadTrigger:
				// Size-triggered drain: pendingBytes crossed FlushSize in
				// WriteAtCtx. Bounds steady-state memory to ~FlushSize
				// without waiting on the ChunkUploadInterval ticker.
				if err := vb.DrainToBackendCtx(context.Background()); err != nil {
					vb.logger().Warn("chunk uploader: size-triggered DrainToBackend failed", "err", err)
				}
			case <-stop:
				return
			}
		}
	}()

	vb.logger().Debug("chunk uploader started", "interval", vb.ChunkUploadInterval)
}

// StartChunkGC starts a background goroutine that periodically runs a chunk GC
// sweep. It is deliberately a SEPARATE goroutine from the chunk uploader: a
// sweep's drain-before-sweep and the uploader's drains serialise on drainMu,
// but a drain that blocks (a slow or out-of-space backend retrying uploads)
// only parks the goroutine it runs on. Sharing one select would let a stuck
// uploader drain monopolise the goroutine and starve the GC ticker — exactly
// when churn has made reclaim most urgent. Own goroutine, own cadence.
func (vb *VB) StartChunkGC() {
	if !vb.GCEnabled || vb.GCInterval <= 0 {
		vb.logger().Debug("chunk GC sweeper disabled", "gcEnabled", vb.GCEnabled, "gcInterval", vb.GCInterval)
		return
	}

	vb.bgMu.Lock()
	defer vb.bgMu.Unlock()

	// Already running — see StartWALSyncer for why a second goroutine is unsafe.
	if vb.gcCancel != nil {
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	vb.gcCancel = cancel
	vb.gcDone = make(chan struct{})

	// Locals, not VB fields, for the same reason as the WAL syncer.
	done, interval, slot := vb.gcDone, vb.GCInterval, gcSlot(vb.VolumeName)

	go func() {
		defer close(done)
		for {
			// The next start is taken after the pass ends, so a slow pass
			// never queues a second one behind it.
			timer := time.NewTimer(time.Until(nextGCStart(time.Now(), interval, slot, gcSlots)))
			select {
			case <-timer.C:
				vb.runGCSweep(ctx)
			case <-ctx.Done():
				timer.Stop()
				return
			}
		}
	}()

	vb.logger().Debug("chunk GC sweeper started", "interval", vb.GCInterval)
}

// StopChunkGC stops the background GC goroutine. It cancels the pass in
// flight, so it waits for at most one backend request.
func (vb *VB) StopChunkGC() {
	vb.bgMu.Lock()
	defer vb.bgMu.Unlock()

	// Not running, or a concurrent caller already stopped it and nil'd the
	// fields while this one waited for the mutex — see StopWALSyncer.
	if vb.gcCancel == nil {
		return
	}

	vb.gcCancel()
	<-vb.gcDone

	vb.gcCancel = nil
	vb.gcDone = nil

	vb.logger().Debug("chunk GC sweeper stopped")
}

// StopChunkUploader stops the background chunk upload goroutine.
func (vb *VB) StopChunkUploader() {
	vb.bgMu.Lock()
	defer vb.bgMu.Unlock()

	// Not running, or a concurrent caller stopped it while this one waited
	// for the mutex — see StopWALSyncer.
	if vb.chunkUploadStop == nil {
		return
	}

	close(vb.chunkUploadStop)
	<-vb.chunkUploadDone

	vb.chunkUploadStop = nil
	vb.chunkUploadDone = nil
	vb.chunkUploadTicker = nil

	vb.logger().Debug("chunk uploader stopped")
}

// syncWALIfDirty is syncWAL for the periodic syncer, which has no caller to
// report to and must not stop ticking on one bad fsync.
func (vb *VB) syncWALIfDirty() {
	if err := vb.syncWAL(); err != nil {
		vb.logger().Error("WAL sync failed", "error", err)
	}
}

// syncWAL performs fsync on the active WAL file if there are pending writes,
// returning the fsync error so a barrier can refuse to report success on a
// WAL that never reached stable storage.
//
// Note: Only the last file in vb.WAL.DB is the active WAL being written to.
// Previous files are closed after WriteWALToChunk processes them.
func (vb *VB) syncWAL() error {
	wal := &vb.WAL
	wal.syncMu.Lock()
	defer wal.syncMu.Unlock()

	wal.mu.RLock()
	defer wal.mu.RUnlock()
	if wal.rollbackErr != nil {
		return wal.rollbackErr
	}
	if !wal.dirty.Load() {
		return nil
	}

	wal.dirty.Store(false)
	if len(wal.DB) > 0 && wal.DB[len(wal.DB)-1] != nil {
		if err := wal.DB[len(wal.DB)-1].Sync(); err != nil {
			wal.dirty.Store(true)
			return fmt.Errorf("WAL sync: %w", err)
		}
	}
	return nil
}

// idleAndClean reports a shard that a flush need not sync: no sync is in flight
// (one could cover the flush's records), it holds no unsynced append, and no
// failed rollback is latched.
func (s *WALShard) idleAndClean() bool {
	if !s.syncMu.TryLock() {
		return false
	}
	defer s.syncMu.Unlock()
	return !s.dirty.Load() && s.rollbackErr.Load() == nil
}

// sync fsyncs this shard if it has unflushed writes, serialised so a caller
// arriving mid-fsync waits for it instead of reading the cleared dirty flag
// and reporting its own record durable.
func (s *WALShard) sync() error {
	s.syncMu.Lock()
	defer s.syncMu.Unlock()

	if failed := s.rollbackErr.Load(); failed != nil {
		return *failed
	}

	if !s.dirty.Load() {
		return nil
	}

	// Cleared before the fsync so a write arriving during it re-marks the
	// shard and the next caller syncs again rather than trusting this one.
	s.dirty.Store(false)

	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.DB == nil {
		return nil
	}
	if err := s.owner.sync(s.DB); err != nil {
		s.dirty.Store(true)
		return err
	}
	return nil
}

// syncShardedWALIfDirty is syncShardedWAL for the periodic syncer, which has
// no caller to report to and must not stop ticking on one bad fsync.
func (vb *VB) syncShardedWALIfDirty() {
	if err := vb.syncShardedWAL(); err != nil {
		vb.logger().Error("Sharded WAL sync failed", "error", err)
	}
}

// syncShardedWAL fsyncs the dirty shards concurrently and returns the first
// failure in shard order. Each shard still serialises on its own syncMu, so a
// barrier waits for every sync that could cover its records.
func (vb *VB) syncShardedWAL() error {
	sw := vb.ShardedWAL
	if sw == nil {
		return nil
	}

	var kept [NumShards]int
	n := 0
	for i, shard := range sw.Shards {
		if shard.idleAndClean() {
			continue
		}
		kept[n] = i
		n++
	}

	// The last kept shard syncs on the caller: a lone dirty shard starts no goroutine.
	var wg sync.WaitGroup
	errs := make([]error, NumShards)
	syncShard := func(i int) {
		if err := sw.Shards[i].sync(); err != nil {
			errs[i] = fmt.Errorf("sharded WAL sync, shard %d: %w", i, err)
		}
	}
	for k, i := range kept[:n] {
		if k == n-1 {
			syncShard(i)
			continue
		}
		wg.Go(func() { syncShard(i) })
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// OpenWAL creates and opens a new WAL file.
func (vb *VB) OpenWAL(wal *WAL, filename string) (err error) {
	// Lock operations on the WAL
	wal.mu.Lock()
	defer wal.mu.Unlock()

	return vb.openWALLocked(wal, filename, false)
}

// walStagingDir is the child of the WAL directory where a new chunk WAL file
// is built. Recovery skips directories, so a torn staged file is never read.
const walStagingDir = ".staging"

// openWALLocked creates and opens a new WAL file. Caller must hold wal.mu.
func (vb *VB) openWALLocked(wal *WAL, filename string, exclusive bool) error {
	switch wal.WALMagic {
	case vb.WAL.WALMagic:
		return wal.publish(filename, vb.WALHeader(), !exclusive)
	case vb.BlockToObjectWAL.WALMagic:
		return wal.openBlockWAL(filename, vb.BlockToObjectWALHeader())
	default:
		return errors.New("invalid WAL magic")
	}
}

func (wal *WAL) openBlockWAL(filename string, header []byte) error {
	if err := os.MkdirAll(filepath.Dir(filename), 0750); err != nil {
		return fmt.Errorf("create WAL directory: %w", err)
	}
	file, err := os.OpenFile(filename, os.O_CREATE|os.O_APPEND|os.O_RDWR, 0600)
	if err != nil {
		return fmt.Errorf("open WAL file: %w", err)
	}
	n, err := wal.write(file, header)
	if err != nil || n != len(header) {
		if err == nil {
			err = io.ErrShortWrite
		}
		return fmt.Errorf("write WAL header: %w", errors.Join(err, file.Close()))
	}
	wal.DB = append(wal.DB, file)
	return nil
}

// publish builds a chunk WAL file in the staging directory, syncs its header,
// then links it to filename, which fails if the name exists. The name thus
// never appears without a durable header, and has one owner.
func (wal *WAL) publish(filename string, header []byte, first bool) error {
	// The parent is resolved as the kernel resolves it, before any ".." is
	// cleaned, and the resolved directory is used for every step after.
	raw := "."
	if i := strings.LastIndex(filename, string(filepath.Separator)); i >= 0 {
		raw = filename[:i+1]
	}
	if err := os.MkdirAll(raw, 0750); err != nil {
		return fmt.Errorf("create WAL directory: %w", err)
	}
	dirs, dir, err := walkedDirs(raw)
	if err != nil {
		return fmt.Errorf("resolve WAL directory: %w", err)
	}
	final := filepath.Join(dir, filepath.Base(filename))
	if _, err := os.Lstat(final); err == nil {
		return fmt.Errorf("%w: %s", ErrWALAlreadyOpen, final)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("stat WAL file: %w", err)
	}
	staging, unlock, err := wal.lockStaging(dir, first)
	if err != nil {
		return err
	}
	defer unlock()

	tmp, err := os.CreateTemp(staging, filepath.Base(final)+".*")
	if err != nil {
		return fmt.Errorf("create staged WAL file: %w", err)
	}
	staged := tmp.Name()
	n, err := wal.write(tmp, header)
	if err == nil && n != len(header) {
		err = io.ErrShortWrite
	}
	if err != nil {
		err = fmt.Errorf("write WAL header: %w", err)
	} else if err = wal.syncNewFile(tmp); err != nil {
		err = fmt.Errorf("sync staged WAL file: %w", err)
	}
	err = errors.Join(err, tmp.Close())
	if err == nil {
		err = os.Link(staged, final)
		if errors.Is(err, fs.ErrExist) {
			err = fmt.Errorf("%w: %s", ErrWALAlreadyOpen, final)
		}
	}
	if err != nil {
		return errors.Join(err, wal.remove(staged))
	}
	// A second name would keep the generation's data after reclaim, so its
	// removal must be durable too.
	if err := wal.remove(staged); err != nil {
		return errors.Join(fmt.Errorf("remove staged WAL name: %w", err), wal.remove(final))
	}
	if err := wal.syncDirEntry(staging); err != nil {
		return errors.Join(fmt.Errorf("sync WAL staging directory: %w", err), wal.remove(final))
	}

	file, err := os.OpenFile(final, os.O_APPEND|os.O_RDWR, 0600)
	if err != nil {
		return errors.Join(fmt.Errorf("open WAL file: %w", err), wal.remove(final))
	}
	if !first {
		dirs = []string{dir}
	}
	for _, d := range dirs {
		if err := wal.syncDirEntry(d); err != nil {
			return errors.Join(fmt.Errorf("sync WAL directory %s: %w", d, err), file.Close(), wal.remove(final))
		}
	}
	wal.DB = append(wal.DB, file)
	return nil
}

var stagedWALName = regexp.MustCompile(`\.bin\.[0-9]+$`)

// lockStaging opens the staging directory under dir, which must be a real
// directory, and holds a shared lock on it until unlock. A first open first
// clears stale staged files, but only while no other publisher holds the lock.
func (wal *WAL) lockStaging(dir string, first bool) (string, func(), error) {
	staging := filepath.Join(dir, walStagingDir)
	if err := os.Mkdir(staging, 0750); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", nil, fmt.Errorf("create WAL staging directory: %w", err)
	}
	info, err := os.Lstat(staging)
	if err != nil {
		return "", nil, fmt.Errorf("stat WAL staging directory: %w", err)
	}
	if !info.IsDir() {
		return "", nil, fmt.Errorf("WAL staging path %s is not a directory", staging)
	}
	d, err := os.Open(staging)
	if err != nil {
		return "", nil, fmt.Errorf("open WAL staging directory: %w", err)
	}
	fd := int(d.Fd())
	if first && syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB) == nil {
		wal.clearStaging(staging)
	}
	if err := syscall.Flock(fd, syscall.LOCK_SH); err != nil {
		_ = d.Close()
		return "", nil, fmt.Errorf("lock WAL staging directory: %w", err)
	}
	return staging, func() {
		_ = syscall.Flock(fd, syscall.LOCK_UN)
		_ = d.Close()
	}, nil
}

// clearStaging removes staged WAL files a crash left behind. The caller holds
// the exclusive lock, so no publisher is using one.
func (wal *WAL) clearStaging(staging string) {
	entries, err := os.ReadDir(staging)
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.Type().IsRegular() && stagedWALName.MatchString(e.Name()) {
			_ = wal.remove(filepath.Join(staging, e.Name()))
		}
	}
}

// walkedDirs returns each directory that holds an entry on the path to dir,
// resolved one component at a time as the kernel does, and the resolved dir.
func walkedDirs(dir string) ([]string, string, error) {
	path := dir
	if !filepath.IsAbs(path) {
		wd, err := os.Getwd()
		if err != nil {
			return nil, "", err
		}
		path = wd + string(filepath.Separator) + path
	}
	rest := strings.Split(path, string(filepath.Separator))
	cur := string(filepath.Separator)
	var out []string
	seen := map[string]bool{}
	add := func(d string) {
		if !seen[d] {
			seen[d] = true
			out = append(out, d)
		}
	}
	for hops := 0; len(rest) > 0; {
		c := rest[0]
		rest = rest[1:]
		switch c {
		case "", ".":
			continue
		case "..":
			cur = filepath.Dir(cur)
			continue
		}
		add(cur)
		next := filepath.Join(cur, c)
		info, err := os.Lstat(next)
		if err != nil {
			return nil, "", err
		}
		if info.Mode()&os.ModeSymlink == 0 {
			cur = next
			continue
		}
		if hops++; hops > 40 {
			return nil, "", fmt.Errorf("%s: %w", dir, syscall.ELOOP)
		}
		target, err := os.Readlink(next)
		if err != nil {
			return nil, "", err
		}
		if filepath.IsAbs(target) {
			cur = string(filepath.Separator)
		}
		rest = append(strings.Split(target, string(filepath.Separator)), rest...)
	}
	add(cur)
	return out, cur, nil
}

func (wal *WAL) syncNewFile(f *os.File) error {
	if wal.syncFile != nil {
		return wal.syncFile(f)
	}
	return f.Sync()
}

func (wal *WAL) syncDirEntry(dir string) error {
	if wal.syncDir != nil {
		return wal.syncDir(dir)
	}
	return fsyncDir(dir)
}

func (wal *WAL) remove(name string) error {
	if wal.removeFile != nil {
		return wal.removeFile(name)
	}
	return os.Remove(name)
}

func (wal *WAL) write(file *os.File, data []byte) (int, error) {
	if wal.appendFile != nil {
		return wal.appendFile(file, data)
	}
	return file.Write(data)
}

// NewShardedWAL creates a ShardedWAL with initialized (but unopened) shards.
func NewShardedWAL(baseDir string, magic [4]byte) *ShardedWAL {
	sw := &ShardedWAL{
		BaseDir:  baseDir,
		WALMagic: magic,
	}
	for i := range NumShards {
		sw.Shards[i] = &WALShard{shardID: i, owner: sw}
	}
	return sw
}

// OpenShardedWAL opens all shard files for the current WAL generation.
// Each shard gets its own file with a standard WAL header.
func (vb *VB) OpenShardedWAL() error {
	sw := vb.ShardedWAL
	if sw == nil {
		return fmt.Errorf("ShardedWAL not initialized")
	}

	walNum := sw.WallNum.Load()
	files, sizes, err := vb.createShardGeneration(walNum)
	if err != nil {
		return err
	}
	for i := range NumShards {
		shard := sw.Shards[i]
		shard.mu.Lock()
		shard.DB, shard.size = files[i], sizes[i]
		shard.rollbackErr.Store(nil)
		shard.mu.Unlock()
	}

	vb.logger().Debug("OpenShardedWAL complete", "walNum", walNum, "shards", NumShards)
	return nil
}

// createShardGeneration creates and headers every shard file of generation
// walNum and makes their names durable. On failure it closes what it opened
// and removes the files it created, and returns no file.
func (vb *VB) createShardGeneration(walNum uint64) (files [NumShards]*os.File, sizes [NumShards]int64, err error) {
	sw := vb.ShardedWAL
	header := vb.WALHeader()
	path := func(i int) string {
		return filepath.Join(sw.BaseDir, types.GetShardedWALPath(vb.GetVolume(), walNum, i))
	}
	var created [NumShards]bool
	defer func() {
		if err == nil {
			return
		}
		for i, f := range files {
			if f == nil {
				continue
			}
			if cerr := f.Close(); cerr != nil {
				vb.logger().Warn("failed to close shard file during cleanup", "shard", i, "error", cerr)
			}
			if created[i] {
				if rerr := os.Remove(path(i)); rerr != nil {
					vb.logger().Warn("failed to remove shard file during cleanup", "shard", i, "error", rerr)
				}
			}
		}
		files = [NumShards]*os.File{}
	}()

	dir := filepath.Dir(path(0))
	if err = sw.mkdirDurable(dir); err != nil {
		return files, sizes, fmt.Errorf("create shard directory: %w", err)
	}
	for i := range NumShards {
		f, oerr := sw.create(path(i))
		if errors.Is(oerr, fs.ErrExist) {
			if rerr := removeEmptyShard(path(i), int64(len(header))); rerr != nil {
				return files, sizes, rerr
			}
			f, oerr = sw.create(path(i))
		}
		if oerr != nil {
			return files, sizes, fmt.Errorf("failed to open shard %d: %w", i, oerr)
		}
		created[i] = true
		files[i] = f
		n, werr := sw.write(f, header)
		if werr == nil && n != len(header) {
			werr = io.ErrShortWrite
		}
		if werr != nil {
			return files, sizes, fmt.Errorf("failed to write header for shard %d: %w", i, werr)
		}
		info, serr := f.Stat()
		if serr != nil {
			return files, sizes, fmt.Errorf("stat shard %d: %w", i, serr)
		}
		sizes[i] = info.Size()
	}
	if err = sw.syncDirEntry(dir); err != nil {
		return files, sizes, fmt.Errorf("sync shard directory: %w", err)
	}
	return files, sizes, nil
}

// removeEmptyShard clears a shard file an earlier attempt left behind. A file
// longer than a header may hold acknowledged records, so it is refused.
func removeEmptyShard(name string, headerLen int64) error {
	info, err := os.Stat(name)
	if err != nil {
		return fmt.Errorf("stat leftover shard %s: %w", name, err)
	}
	if info.Size() > headerLen {
		return fmt.Errorf("leftover shard %s holds %d bytes of records", name, info.Size()-headerLen)
	}
	if err := os.Remove(name); err != nil {
		return fmt.Errorf("remove leftover shard %s: %w", name, err)
	}
	return nil
}

// rotateShardedWAL makes the current generation durable, builds the next one
// in full, and only then swaps it in. It holds flushMu so no flush sits
// between its shard appends and its hand-off to PendingBackendWrites. On any
// failure the current generation stays installed and nothing advances.
func (vb *VB) rotateShardedWAL() (uint64, error) {
	vb.flushMu.Lock()
	defer vb.flushMu.Unlock()

	sw := vb.ShardedWAL
	for i := range NumShards {
		sw.Shards[i].mu.Lock()
	}
	defer func() {
		for i := range NumShards {
			sw.Shards[i].mu.Unlock()
		}
	}()

	for i := range NumShards {
		shard := sw.Shards[i]
		if failed := shard.rollbackErr.Load(); failed != nil {
			return 0, *failed
		}
		if shard.DB == nil {
			return 0, fmt.Errorf("sharded WAL shard %d is not open", i)
		}
		if err := sw.sync(shard.DB); err != nil {
			shard.dirty.Store(true)
			return 0, fmt.Errorf("sync sharded WAL shard %d before rotation: %w", i, err)
		}
	}

	current := sw.WallNum.Load()
	files, sizes, err := vb.createShardGeneration(current + 1)
	if err != nil {
		return 0, err
	}
	for i := range NumShards {
		shard := sw.Shards[i]
		if err := shard.DB.Close(); err != nil {
			vb.logger().Warn("failed to close shard WAL", "shard", i, "error", err)
		}
		shard.DB, shard.size = files[i], sizes[i]
		shard.dirty.Store(false)
	}
	sw.WallNum.Store(current + 1)
	return current, nil
}

func (vb *VB) WriteAt(offset uint64, data []byte) error {
	return vb.WriteAtCtx(context.Background(), offset, data)
}

// PendingBytes returns the current outstanding buffered write bytes across
// Writes.Blocks and PendingBackendWrites.Blocks — the counter the WriteAtCtx
// backpressure gate watches.
func (vb *VB) PendingBytes() uint64 {
	return uint64(vb.pendingBytes.Load()) //nolint:gosec // G115: increments/decrements are matched byte counts, never negative
}

// maxPendingBytes returns the configured high-watermark, or the default if
// unset (covers VB values assembled without going through New).
//
// A nearfull backend shrinks the window instead of stopping writes: the
// backend still accepts PUTs in that band, so the right response is to make
// writers block on synchronous drains sooner. That also bounds how many acked
// writes are left dirty if the backend goes on to reject outright.
func (vb *VB) maxPendingBytes() uint64 {
	high := vb.MaxPendingBytes
	if high == 0 {
		high = DefaultMaxPendingBytes
	}
	if vb.isBackendNearFull() {
		high /= nearFullPendingDivisor
	}
	if free := vb.walFreeBytesSampled(); free > 0 {
		high = min(high, max(free/walFreeFraction, walMinPendingBytes))
	}
	return high
}

// walFreeBytesSampled returns the cached free space on the WAL device,
// refreshing it at most once per walFreeSampleInterval. A refresh that races
// with another caller yields to it and returns the previous sample rather than
// issuing a second statfs.
func (vb *VB) walFreeBytesSampled() uint64 {
	now := time.Now().UnixNano()
	last := vb.walFreeSampledAt.Load()
	if now-last < int64(walFreeSampleInterval) {
		return vb.walFreeBytes.Load()
	}
	if !vb.walFreeSampledAt.CompareAndSwap(last, now) {
		return vb.walFreeBytes.Load()
	}
	free := walDeviceFreeBytes(vb.WAL.BaseDir)
	vb.walFreeBytes.Store(free)
	return free
}

// checkpointBackoff returns the configured first retry sleep, or the default if
// unset (covers VB values assembled without going through New).
func (vb *VB) checkpointBackoff() time.Duration {
	if vb.checkpointRetryBackoff <= 0 {
		return DefaultCheckpointRetryBackoff
	}
	return vb.checkpointRetryBackoff
}

// recoveryProbeTimeout returns the configured backendRecoveryProbeTimeout,
// or the default if unset.
func (vb *VB) recoveryProbeTimeout() time.Duration {
	if vb.backendRecoveryProbeTimeout <= 0 {
		return DefaultBackendRecoveryProbeTimeout
	}
	return vb.backendRecoveryProbeTimeout
}

// stateReadBackoff returns the configured first retry sleep for the VBState
// backend read, or the default if unset.
func (vb *VB) stateReadBackoff() time.Duration {
	if vb.stateReadRetryBackoff <= 0 {
		return stateReadInitialBackoff
	}
	return vb.stateReadRetryBackoff
}

// signalSizeTrigger asks the background chunk uploader to drain now, once
// pendingBytes crosses FlushSize, instead of waiting for the next
// ChunkUploadInterval tick. Non-blocking: a trigger already pending
// coalesces, and the synchronous gate in awaitBackpressure is the hard bound
// if the uploader can't keep up.
func (vb *VB) signalSizeTrigger() {
	flushSize := vb.FlushSize
	if flushSize == 0 {
		flushSize = DefaultFlushSize
	}
	if vb.PendingBytes() < uint64(flushSize) {
		return
	}
	select {
	case vb.chunkUploadTrigger <- struct{}{}:
	default:
	}
}

// awaitBackpressure blocks the caller once pendingBytes has crossed the
// high-watermark, driving DrainToBackendCtx synchronously until pendingBytes
// falls back under the low-watermark (3/4 of it). This is the core
// backpressure mechanism: a guest write that outruns the backend's ingest
// rate self-throttles here instead of growing Writes.Blocks /
// PendingBackendWrites.Blocks without bound.
//
// Called after WriteAtCtx has already released vb.Writes.mu, so the Flush()
// invoked by DrainToBackendCtx (which takes that same lock) cannot deadlock
// against us. drainInFlight ensures only one blocked writer actually drives
// the drain at a time; the rest poll pendingBytes with a bounded backoff.
//
// A drain that fails with ErrNoSpace stops the retry loop immediately
// instead of backing off: pendingBytes will never fall under the
// low-watermark on its own once the backend is out of space, so retrying
// here would just hammer it. The error surfaces to the guest write that
// triggered this wait.
func (vb *VB) awaitBackpressure(ctx context.Context) error {
	high := vb.maxPendingBytes()
	pending := vb.PendingBytes()
	telemetry.RecordBackpressureLevels(ctx, vb.VolumeName, pending, high)
	if pending <= high {
		return nil
	}

	// Past the fast path the guest write is stalled, so time from here rather
	// than function entry: recording the unblocked case would leave a mean
	// dominated by zeros and hide the stall it exists to show.
	stalledSince := time.Now()
	releaseWaiter := telemetry.BackpressureWaiterScope(ctx, vb.VolumeName)
	defer func() {
		releaseWaiter()
		telemetry.RecordWriteBackpressure(context.Background(), vb.VolumeName, time.Since(stalledSince))
	}()

	low := high - high/backpressureLowFraction
	backoff := 10 * time.Millisecond
	// The loop re-checks pendingBytes on every wake, so a long backoff only
	// adds latency after the drain that unblocked the writer has finished.
	const maxBackoff = 50 * time.Millisecond

	// Bound a persistently failing drain by how long it has been failing, on
	// the volume. A single success clears it, so transient backend slowness
	// does not accumulate toward the deadline.
	budget := vb.backpressureStallTimeout()

	for vb.PendingBytes() > low {
		if err := ctx.Err(); err != nil {
			return err
		}

		if vb.drainInFlight.CompareAndSwap(false, true) {
			// Past the budget the drain is a bounded probe, so a backend that
			// has recovered is found by the next write rather than never.
			drainCtx, cancel := ctx, context.CancelFunc(func() {})
			if stalled, _ := vb.drainStall.elapsed(); stalled > budget {
				drainCtx, cancel = context.WithTimeout(ctx, vb.recoveryProbeTimeout())
			}
			drainStarted := time.Now()
			pendingBefore := vb.PendingBytes()
			err := vb.DrainToBackendCtx(drainCtx)
			cancel()
			pendingAfter := vb.PendingBytes()
			vb.drainInFlight.Store(false)

			// This drain's fall in pendingBytes, zero if guest writes outpaced
			// it. Summed across drains it is not a net rate.
			var freed int64
			if pendingAfter < pendingBefore {
				freed = safecast.Uint64ToInt64(pendingBefore - pendingAfter)
			}
			recordBackpressurePhase(ctx, vb.VolumeName, "drain", time.Since(drainStarted), freed)
			if err != nil {
				if errors.Is(err, ErrNoSpace) {
					return err
				}
				// A caller that gave up is not the backend failing, and the
				// stall deadline is shared by every writer on this volume: one
				// cancelled request must not push the others toward it.
				if ctxErr := ctx.Err(); ctxErr != nil {
					return ctxErr
				}
				stalled := vb.drainStall.fail(err)
				vb.logger().Warn("write backpressure: drain failed, retrying",
					"err", err, "stalled_ms", stalled.Milliseconds())
				if stalled > budget {
					return stalledDrainErr(stalled, err)
				}
			}
			if vb.PendingBytes() <= low {
				break
			}
		} else if stalled, lastErr := vb.drainStall.elapsed(); stalled > budget {
			// Checked by every waiting writer, so the bound holds however many
			// are blocked behind the one driving the drain.
			return stalledDrainErr(stalled, lastErr)
		}

		pollStarted := time.Now()
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			recordBackpressurePhase(ctx, vb.VolumeName, "poll", time.Since(pollStarted), 0)
			return ctx.Err()
		}
		recordBackpressurePhase(ctx, vb.VolumeName, "poll", time.Since(pollStarted), 0)
		if backoff < maxBackoff {
			backoff *= 2
		}
	}

	return nil
}

// recordBackpressurePhase is a variable so a test can observe the phases of a
// real wait without installing a global meter provider.
var recordBackpressurePhase = telemetry.RecordBackpressurePhase

// recordWALOp is a variable so a test can observe which WAL operations a
// path records and with what outcome.
var recordWALOp = telemetry.RecordWALOp

// drainStall records how long the backend has been failing to drain and what
// the last failure was. Volume-scoped, so every writer blocked in
// awaitBackpressure shares one deadline instead of holding its own count.
type drainStall struct {
	mu    sync.Mutex
	since time.Time
	err   error
}

// fail records a drain failure and returns how long the current run of them has
// lasted. The first failure of a run returns zero, so one failure never trips a
// deadline on its own.
func (s *drainStall) fail(err error) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
	if s.since.IsZero() {
		s.since = time.Now()
		return 0
	}
	return time.Since(s.since)
}

// clear ends the current run of failures and returns how long it lasted. A
// drain that succeeds means the backend is answering, whatever it did before.
func (s *drainStall) clear() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	var stalled time.Duration
	if !s.since.IsZero() {
		stalled = time.Since(s.since)
	}
	s.since, s.err = time.Time{}, nil
	return stalled
}

// elapsed reports the current run's duration and its last error, or zero when
// the backend last drained cleanly.
func (s *drainStall) elapsed() (time.Duration, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.since.IsZero() {
		return 0, nil
	}
	return time.Since(s.since), s.err
}

func stalledDrainErr(stalled time.Duration, cause error) error {
	return fmt.Errorf("write backpressure: backend has not drained for %s, aborting: %w",
		stalled.Round(time.Millisecond), cause)
}

// backpressureStallTimeout is how long this volume tolerates a backend that
// will not drain.
func (vb *VB) backpressureStallTimeout() time.Duration {
	if vb.BackpressureStallTimeout > 0 {
		return vb.BackpressureStallTimeout
	}
	return DefaultBackpressureStallTimeout
}

// backendNearFuller lets a backend report pre-full backpressure out-of-band
// from write errors (the s3 backend via X-Predastore-Pool-Pressure). Kept as
// an internal type-assertion rather than added to types.Backend, so backends
// with no such concept (backends/file) are unaffected.
type backendNearFuller interface {
	NearFull() bool
}

var _ backendNearFuller = (*s3.Backend)(nil)

// isBackendNearFull reports whether vb.Backend currently implements
// backendNearFuller and observed its last write land in the nearfull
// pressure band. Lock-free and cheap to call from the WriteAtCtx hot path
// even when the backend doesn't implement the interface.
func (vb *VB) isBackendNearFull() bool {
	nf, ok := vb.Backend.(backendNearFuller)
	return ok && nf.NearFull()
}

// probeBackendRecovery drives a real DrainToBackendCtx while backendFull is
// latched and reports whether the latch cleared, so a retried write can
// observe recovery immediately instead of waiting for the next drain tick.
func (vb *VB) probeBackendRecovery(ctx context.Context) bool {
	// One write drives the probe at a time; concurrent writers fail fast
	// rather than queuing on drainMu behind a possibly slow backend.
	if !vb.drainInFlight.CompareAndSwap(false, true) {
		return false
	}
	defer vb.drainInFlight.Store(false)

	// ctx may be context.Background() on the guest write path, so bound the
	// drain explicitly -- otherwise a slow or unreachable backend would hang
	// the write instead of failing fast, as it did before this probe existed.
	probeCtx, cancel := context.WithTimeout(ctx, vb.recoveryProbeTimeout())
	defer cancel()

	// Gated on a real upload+checkpoint round trip, not a cached threshold,
	// so a clean result can't flap: it reports exactly what the backend just
	// did. A timed-out or failed probe leaves the latch set.
	if err := vb.DrainToBackendCtx(probeCtx); err != nil {
		return false
	}
	return !vb.backendFull.Load()
}

// WriteAtCtx is WriteAt with a caller-supplied context that flows through any
// read-modify-write backend fetches for trace propagation.
func (vb *VB) WriteAtCtx(ctx context.Context, offset uint64, data []byte) error {
	// Fail fast while the backend is out of space, before buffering into
	// Writes.Blocks — a write is acked before its chunk is PUT, so without
	// this gate a full backend would keep accepting writes into memory.
	//
	// Only backendFull qualifies, which is latched from a drain the backend
	// actually rejected. Nearfull pressure rides on a SUCCESSFUL response and
	// means "slow down", so it throttles via maxPendingBytes instead.
	if vb.mapChain.fenced.Load() {
		return ErrMapFenced
	}
	if vb.backendFull.Load() {
		// Probe for recovery instead of failing outright: this is exactly the
		// moment a guest retries after an operator frees space and resumes.
		if !vb.probeBackendRecovery(ctx) {
			return ErrNoSpace
		}
	}

	// First check the block exists in our volume size
	if offset > vb.GetVolumeSize() {
		return ErrRequestTooLarge
	}

	// Check if the request is within range
	if offset+uint64(len(data)) > vb.GetVolumeSize() {
		return ErrRequestOutOfRange
	}

	blockSize := uint64(vb.BlockSize)
	dataLen := uint64(len(data))

	// Request buffer must be > 0
	if dataLen == 0 {
		return ErrRequestBufferEmpty
	}

	// Check blockLen a multiple of a blocksize
	// No longer required, WriteAt can handle different block sizes (default 4096)
	// Issue was with GRUB which requires 512 blocksize to write bootloader, ignorning the block size specified for the volume.
	//if blockLen%uint64(vb.BlockSize) != 0 {
	//	return ErrRequestBlockSize
	//}

	startBlock := offset / blockSize
	endOffset := offset + dataLen
	endBlock := (endOffset - 1) / blockSize

	// Each block's read-modify-write cycle runs inside blockRMWLock(b), and
	// its SeqNum is reserved INSIDE that section. Both matter:
	//
	//   - Atomicity. A sub-block write rebuilds the whole 4096-byte block from
	//     the current contents plus its own range. If the read and the publish
	//     are not serialized, two writes into one block both read generation N,
	//     each splice their own range, and the loser's bytes vanish -- the
	//     block ends up byte-exact with generation N over the losing range.
	//
	//   - Ordering. Reserving the SeqNum before taking the lock is not enough:
	//     the writer holding the HIGHER SeqNum could acquire the lock second,
	//     publish a block spliced onto an older base, and still win the
	//     SeqNum comparison in WriteWithSeqNum/flush dedup. Reserving inside
	//     the section makes SeqNum order identical to splice order, so the
	//     last splice is always the winner and always carries every earlier
	//     splice.
	//
	// Blocks are published one at a time rather than as one batch so a block's
	// lock is never held while another block's backend read is in flight.
	queued := false
	for b := startBlock; b <= endBlock; b++ {
		blockStart := b * blockSize
		blockEnd := blockStart + blockSize

		// Slice the range of data to write into this block
		var writeStart uint64
		var writeEnd uint64

		if offset > blockStart {
			// Support different blocksizes that do not match
			writeStart = offset - blockStart
		} else {
			writeStart = 0
		}

		if endOffset < blockEnd {
			writeEnd = endOffset - blockStart
		} else {
			writeEnd = blockSize
		}

		partial := writeStart > 0 || writeEnd < blockSize

		if _, err := vb.writeOneBlockLocked(ctx, b, blockSize, partial, writeStart, writeEnd,
			data[blockStart+writeStart-offset:blockStart+writeEnd-offset]); err != nil {
			// Blocks queued before this one hold this writer to the mark too;
			// the caller still gets the rebuild error, never a drain error.
			if queued {
				vb.signalSizeTrigger()
				if bpErr := vb.awaitBackpressure(ctx); bpErr != nil {
					vb.logger().Warn("write backpressure after a failed rebuild", "block", b, "err", bpErr)
				}
			}
			return err
		}
		queued = true
	}

	vb.signalSizeTrigger()

	// Backpressure gate: block this guest write until buffered bytes drop
	// back under the low-watermark if MaxPendingBytes has been crossed. Runs
	// after releasing vb.Writes.mu above so the drain this drives (which
	// re-acquires that lock) cannot deadlock against us.
	if err := vb.awaitBackpressure(ctx); err != nil {
		return err
	}

	return nil
}

// RMWShardCollisions returns the number of partial writes that found their
// rmwLocks shard held by a DIFFERENT block. Harmless to correctness — the
// two writes touch unrelated blocks — but a high rate means NumShards is too
// small for the write concurrency in play.
func (vb *VB) RMWShardCollisions() uint64 {
	return vb.rmwShardCollisions.Load()
}

// RMWConflicts returns the number of partial writes that found another write
// already rebuilding the same block. Non-zero means the guest workload
// produces same-block write concurrency, which is the precondition for the
// lost-update class that per-block RMW serialization removes.
func (vb *VB) RMWConflicts() uint64 {
	return vb.rmwConflicts.Load()
}

// blockRMWLock returns the mutex serializing read-modify-write cycles for a
// block. Sharded by block number so unrelated blocks never contend.
func (vb *VB) blockRMWLock(block uint64) *sync.Mutex {
	return &vb.rmwLocks[block&ShardMask]
}

// writeOneBlockLocked performs one block's whole read-splice-publish cycle
// under that block's RMW lock, reserving the SeqNum inside the section so
// SeqNum order matches splice order. patch is the caller's bytes for
// [writeStart, writeEnd) of this block. Returns the published Block.
func (vb *VB) writeOneBlockLocked(ctx context.Context, b, blockSize uint64, partial bool, writeStart, writeEnd uint64, patch []byte) (Block, error) {
	lk := vb.blockRMWLock(b)

	// Contention on a partial write is the condition that used to silently
	// drop an update; count it so the corruption class is observable rather
	// than inferred after the fact.
	shard := b & ShardMask
	if partial && !lk.TryLock() {
		// Only a holder on the SAME block is the lost-update precondition; a
		// different block means the two merely share one of NumShards locks.
		if vb.rmwHolders[shard].Load() == b+1 {
			vb.rmwConflicts.Add(1)
			telemetry.RecordRMWConflict(ctx, vb.VolumeName)
			vb.logger().DebugContext(ctx, "read-modify-write conflict: block already being rebuilt by another write",
				"volume", vb.VolumeName, "block", b, "writeStart", writeStart, "writeEnd", writeEnd)
		} else {
			vb.rmwShardCollisions.Add(1)
		}
		lk.Lock()
	} else if !partial {
		lk.Lock()
	}
	vb.rmwHolders[shard].Store(b + 1)
	defer func() {
		vb.rmwHolders[shard].Store(0)
		lk.Unlock()
	}()

	blockData := make([]byte, blockSize)
	if partial {
		existing, err := vb.ReadAtCtx(ctx, b*blockSize, blockSize)
		if err != nil && !errors.Is(err, ErrZeroBlock) {
			return Block{}, fmt.Errorf("failed to read block %d for RMW: %w", b, err)
		}
		copy(blockData, existing)
	}
	copy(blockData[writeStart:writeEnd], patch)

	// Reserved inside the section -- see WriteAtCtx for why.
	start, err := vb.reserveSeqNum(ctx, 1)
	if err != nil {
		return Block{}, err
	}
	seqNum := start + 1

	blk := Block{SeqNum: seqNum, Block: b, Len: blockSize, Data: blockData}

	// Counted under the lock that publishes it, so a drain that frees the
	// block can never subtract bytes that are not yet counted.
	vb.Writes.mu.Lock()
	vb.Writes.Blocks = append(vb.Writes.Blocks, blk)
	vb.pendingBytes.Add(int64(blockSize)) //nolint:gosec // G115: blockSize is 4KB-class, no overflow risk
	vb.Writes.mu.Unlock()

	if vb.UseBlockStore && vb.BlockStore != nil {
		vb.BlockStore.writeWithSeqNum(b, blockData, seqNum, true)
	}

	return blk, nil
}

func (vb *VB) Write(block uint64, data []byte) (err error) {
	if vb.mapChain.fenced.Load() {
		return ErrMapFenced
	}
	blockLen := uint64(len(data))

	// First check the block exists in our volume size
	if block*uint64(vb.BlockSize) > vb.GetVolumeSize() {
		return ErrRequestTooLarge
	}

	// Check if the request is within range
	if block*uint64(vb.BlockSize)+blockLen > vb.GetVolumeSize() {
		return ErrRequestOutOfRange
	}

	// Check blockLen a multiple of a blocksize
	if blockLen%uint64(vb.BlockSize) != 0 {
		return ErrRequestBlockSize
	}

	blockRequests := blockLen / uint64(vb.BlockSize)

	//vb.logger().Info("\tVBWRITE:", "blockRequests", blockRequests, "block", block, "blockLen", blockLen)

	// Reserve a contiguous SeqNum batch up-front. reserveSeqNum may call
	// SaveState (which takes BlocksToObject.mu), so it must run before we
	// acquire vb.Writes.mu below to keep the lock order consistent. We issue
	// start+1..start+n to preserve the legacy "atomic.Add(1) post-increment"
	// semantics (issued SeqNums are >= 1; SeqNum == 0 reads as uninitialised
	// in BlockStore).
	start, err := vb.reserveSeqNum(context.Background(), blockRequests)
	if err != nil {
		return err
	}
	seqNum := start + 1

	vb.Writes.mu.Lock()

	// Loop through each block request
	for i := range blockRequests {
		currentBlock := block + i

		start := i * uint64(vb.BlockSize)
		end := start + uint64(vb.BlockSize)

		blockCopy := make([]byte, vb.BlockSize)
		copy(blockCopy, data[start:end])

		//vb.logger().Info("\t\tBLOCKWRITE:", "currentBlock", currentBlock, "start", start, "end", end, "i", i)

		vb.Writes.Blocks = append(vb.Writes.Blocks, Block{
			SeqNum: seqNum,
			Block:  currentBlock,
			Data:   blockCopy,
		})

		// Also update BlockStore if enabled (for O(1) read lookups)
		if vb.UseBlockStore && vb.BlockStore != nil {
			vb.BlockStore.WriteWithSeqNum(currentBlock, blockCopy, seqNum)
		}

		//vb.logger().Info("WRITE:", "seqNum", seqNum, "BLOCK:", currentBlock, "start", start, "end", end)

		seqNum++
	}

	vb.Writes.mu.Unlock()

	return nil
}

// Flush writes buffered blocks to the WAL and fsyncs it. On success every
// write acknowledged before the call is on stable storage on this host —
// which is what a guest barrier promises. It does NOT mean the data has
// reached the backend; that is what DrainToBackend is for.
func (vb *VB) Flush() (err error) {
	start := time.Now()
	defer func() {
		outcome := "success"
		if err != nil {
			outcome = "error"
		}
		recordWALOp(context.Background(), "flush", vb.VolumeName, outcome, time.Since(start))
	}()

	if err = vb.flushWrites(); err != nil {
		return err
	}

	// Sync outside Writes.mu so a slow fsync does not stall writers. Safe: the
	// records being synced are already in the file, and a write landing after
	// them only widens what this sync covers.
	if vb.UseShardedWAL {
		return vb.syncShardedWAL()
	}
	return vb.syncWAL()
}

// flushWrites moves buffered blocks into the WAL file, with no fsync of its
// own. Writes.mu is held only to snapshot the buffer and, later, to retire the
// blocks that landed -- not across the WAL write itself, which would block
// every guest write for the duration of a disk write.
func (vb *VB) flushWrites() error {
	vb.flushMu.Lock()
	defer vb.flushMu.Unlock()

	vb.Writes.mu.Lock()
	flushBlocks := make([]Block, len(vb.Writes.Blocks))
	copy(flushBlocks, vb.Writes.Blocks)
	vb.Writes.mu.Unlock()

	if len(flushBlocks) == 0 {
		return nil
	}
	if vb.UseShardedWAL {
		return vb.flushSnapshotSharded(flushBlocks)
	}
	return vb.flushSnapshot(flushBlocks)
}

// retireFlushed removes from the write buffer every block the WAL now holds,
// and hands them to PendingBackendWrites. A block is kept if it was rewritten
// while the WAL write was in progress -- flushed records the SeqNum that
// landed, so a strictly newer one in the buffer has not been written yet and
// must survive to the next flush.
func (vb *VB) retireFlushed(flushBlocks []Block, flushed map[uint64]uint64) {
	if len(flushed) == 0 {
		return
	}

	vb.PendingBackendWrites.mu.Lock()
	vb.PendingBackendWrites.Blocks = append(vb.PendingBackendWrites.Blocks, flushBlocks...)
	vb.PendingBackendWrites.mu.Unlock()

	vb.Writes.mu.Lock()
	vb.Writes.Blocks = slices.DeleteFunc(vb.Writes.Blocks, func(b Block) bool {
		seq, ok := flushed[b.Block]
		return ok && b.SeqNum <= seq
	})
	if len(vb.Writes.Blocks) == 0 && cap(vb.Writes.Blocks) > 1024 {
		vb.Writes.Blocks = nil
	}
	vb.Writes.mu.Unlock()
}

// DrainToBackend flushes all in-memory writes to the WAL, uploads accumulated
// WAL chunks to S3, and saves the live checkpoint. Call this at snapshot-prepare
// time or on clean shutdown to ensure S3 state is fully current.
func (vb *VB) DrainToBackend() error {
	return vb.DrainToBackendCtx(context.Background())
}

// DrainToBackendCtx is DrainToBackend with a caller-supplied context threaded
// through the chunk-upload and checkpoint S3 writes.
func (vb *VB) DrainToBackendCtx(ctx context.Context) (err error) {
	// Serialize every drain trigger — see drainMu's doc comment for why
	// overlapping drains are unsafe.
	// The wait for another drain ends with ctx, so a stopped GC pass or a
	// detach with a deadline never queues behind a slow drain.
	if err := vb.drainMu.LockCtx(ctx); err != nil {
		return err
	}
	defer vb.drainMu.Unlock()

	// Every drain path funnels through here, so this is the single choke
	// point for the backendFull latch: an out-of-space error anywhere in
	// the drain sets it, and a clean completion clears it.
	defer func() {
		if err != nil {
			if errors.Is(err, ErrNoSpace) {
				// Log only the false→true edge (Swap returns the prior value) so a
				// persistently full backend does not repeat the line on every drain
				// attempt. This is the signal that guest writes are now failing fast.
				if !vb.backendFull.Swap(true) {
					vb.logger().Warn("backend out of space: latching writes off until a drain succeeds", "err", err)
				}
			}
			return
		}
		// A clean drain clears the latch; log only the true→false recovery edge.
		if vb.backendFull.Swap(false) {
			vb.logger().Info("backend space recovered: drain succeeded, writes re-enabled")
		}
		// Any clean drain, on any path, ends a run of drain failures.
		if stalled := vb.drainStall.clear(); stalled > 0 {
			vb.logger().Info("write backpressure: backend drained again",
				"stalled_ms", stalled.Milliseconds())
		}
	}()

	if err = vb.Flush(); err != nil {
		return fmt.Errorf("drain flush: %w", err)
	}
	if vb.UseShardedWAL {
		err = vb.WriteShardedWALToChunkCtx(ctx, true)
	} else {
		err = vb.WriteWALToChunkCtx(ctx, true)
	}
	if err != nil {
		return fmt.Errorf("drain chunk upload: %w", err)
	}
	// Taken before the checkpoint so the batch can only hold generations the
	// checkpoint about to be written covers. One consolidated after this point
	// stays on the list for the next drain.
	reclaim := vb.takeConsolidatedWALs()
	if vb.afterTakeConsolidatedWALs != nil {
		vb.afterTakeConsolidatedWALs()
	}

	if err = vb.persistMapCtx(ctx); err != nil {
		vb.returnConsolidatedWALs(reclaim)
		return fmt.Errorf("drain live checkpoint: %w", err)
	}

	if err = vb.persistCountersBeforeReclaim(ctx, reclaim); err != nil {
		vb.returnConsolidatedWALs(reclaim)
		return fmt.Errorf("drain persist state: %w", err)
	}

	// The checkpoint naming these generations' blocks is now durable, so their
	// local WAL files are redundant. A no-op checkpoint (nothing dirty) still
	// means the persisted one is current, so it releases them too.
	vb.reclaimConsolidatedWALs(reclaim)

	return nil
}

// persistCountersBeforeReclaim makes the sequence counter durable before the
// generations that recorded it are unlinked. A binary that recovers SeqNum
// only from config.json otherwise reopens with a stale counter and reissues
// numbers, and classifyRun discards the re-numbered writes as superseded.
//
// Encrypted volumes are excluded: LoadState restarts them at the persisted
// high-water and reserveSeqNum commits each new window durably before it is
// published, so they already survive this. Writing here would also sample that
// high-water outside the lock persistStateLocal takes and could persist a
// value older than a reservation that landed in between.
//
// Skipped when the counter has not moved since the last state that reached
// both copies. A forced drain rotates a generation even with nothing to
// consolidate, so without that check an idle volume would write config.json on
// every tick. A failed backend push leaves the marker behind, so the next
// drain writes again rather than reclaiming on a local-only copy.
func (vb *VB) persistCountersBeforeReclaim(ctx context.Context, reclaim []uint64) error {
	if len(reclaim) == 0 || vb.EncryptionEnabled {
		return nil
	}
	if vb.SeqNum.Load() <= vb.statePersistedSeqNum.Load() {
		return nil
	}
	return vb.SaveStateCtx(ctx)
}

// flushSnapshot flushes a snapshot of the hot writes to the WAL. It does not
// hold Writes.mu; the caller serialises flushes via flushMu.
func (vb *VB) flushSnapshot(flushBlocks []Block) error {
	flushed := make(map[uint64]uint64, len(flushBlocks))
	successCount := 0
	var scratch []byte
	var appendErr error
	for successCount < len(flushBlocks) {
		end, encodedBytes := vb.walBatchLimit(flushBlocks, successCount)
		batch := flushBlocks[successCount:end]
		if len(batch) == 1 {
			appendErr = vb.WriteWAL(batch[0])
		} else {
			if cap(scratch) < encodedBytes {
				scratch = make([]byte, 0, encodedBytes)
			}
			scratch = scratch[:0]
			for _, block := range batch {
				scratch = vb.appendWALRecord(scratch, block)
			}
			appendErr = vb.writeEncodedWAL(scratch)
		}
		if appendErr != nil {
			break
		}
		for _, block := range batch {
			flushed[block.Block] = max(flushed[block.Block], block.SeqNum)
			if vb.UseBlockStore && vb.BlockStore != nil {
				vb.BlockStore.MarkPending(block.Block, block.SeqNum)
			}
		}
		successCount = end
	}

	vb.retireFlushed(flushBlocks[:successCount], flushed)

	if appendErr != nil {
		return fmt.Errorf("partial flush: %d of %d records flushed: %w", successCount, len(flushBlocks), appendErr)
	}

	return nil
}

// flushSnapshotSharded flushes a snapshot of the hot writes to the sharded WAL
// in parallel, one goroutine per shard. It does not hold Writes.mu; the caller
// serialises flushes via flushMu.
func (vb *VB) flushSnapshotSharded(flushBlocks []Block) error {
	return vb.flushShards(flushBlocks, vb.WriteShardedWAL)
}

func (vb *VB) flushShards(flushBlocks []Block, appendBlock func(Block) error) error {
	// Group blocks by shard
	var shardGroups [NumShards][]Block
	for _, block := range flushBlocks {
		idx := block.Block & ShardMask
		shardGroups[idx] = append(shardGroups[idx], block)
	}

	// Write to each shard in parallel
	type shardError struct {
		err          error
		flushed      map[uint64]uint64
		successCount int
	}
	results := make([]shardError, NumShards)
	var wg sync.WaitGroup

	last := -1
	for i := range NumShards {
		if len(shardGroups[i]) == 0 {
			results[i].flushed = make(map[uint64]uint64)
		} else {
			last = i
		}
	}
	appendGroup := func(shardID int) {
		flushed := make(map[uint64]uint64)
		successCount := 0
		for _, block := range shardGroups[shardID] {
			if err := appendBlock(block); err != nil {
				vb.logger().Error("ERROR FLUSHING SHARD:", "shard", shardID, "block", block.Block, "error", err)
				results[shardID].err = err
				results[shardID].flushed = flushed
				results[shardID].successCount = successCount
				return
			}
			successCount++
			flushed[block.Block] = max(flushed[block.Block], block.SeqNum)

			if vb.UseBlockStore && vb.BlockStore != nil {
				vb.BlockStore.MarkPending(block.Block, block.SeqNum)
			}
		}
		results[shardID].flushed = flushed
		results[shardID].successCount = successCount
	}
	// The last group appends on the caller: a one-shard flush starts no goroutine.
	for i := range NumShards {
		switch {
		case len(shardGroups[i]) == 0:
		case i == last:
			appendGroup(i)
		default:
			wg.Go(func() { appendGroup(i) })
		}
	}
	wg.Wait()

	// Merge flushed maps from all shards. allFlushed dedupes by block number
	// so its cardinality CANNOT be used to detect partial flushes — see
	// flushLocked. totalSuccess sums records persisted per shard.
	allFlushed := make(map[uint64]uint64)
	var firstErr error
	completed := make([]Block, 0, len(flushBlocks))
	for i := range NumShards {
		maps.Copy(allFlushed, results[i].flushed)
		completed = append(completed, shardGroups[i][:results[i].successCount]...)
		if results[i].err != nil && firstErr == nil {
			firstErr = results[i].err
		}
	}

	if vb.beforeShardRetire != nil {
		vb.beforeShardRetire()
	}
	vb.retireFlushed(completed, allFlushed)

	if firstErr != nil {
		return fmt.Errorf("partial sharded flush: %d of %d records flushed: %w", len(completed), len(flushBlocks), firstErr)
	}

	return nil
}

func (vb *VB) Flush2() (err error) {
	vb.Writes.mu.Lock()
	flushBlocks := make([]Block, len(vb.Writes.Blocks))
	copy(flushBlocks, vb.Writes.Blocks)
	vb.Writes.Blocks = nil
	vb.Writes.mu.Unlock()

	for _, block := range flushBlocks {
		//vb.logger().Info("FLUSH:", "block", block.Block, "seqnum", block.SeqNum)

		// Write the block to the WAL
		err = vb.WriteWAL(block)
		if err != nil {
			vb.logger().Error("ERROR FLUSHING:", "error", err)
			return err
		}
	}

	return nil
}

func (vb *VB) WriteWAL(block Block) error {
	return vb.writeEncodedWAL(vb.appendWALRecord(nil, block))
}

const walBatchBytes = 256 << 10

func (vb *VB) walBatchLimit(blocks []Block, start int) (end, size int) {
	headerAndTag := 28
	if vb.EncryptionEnabled {
		headerAndTag = 24 + 16
	}
	for end = start; end < len(blocks); end++ {
		next := size + headerAndTag + len(blocks[end].Data)
		if end > start && next > walBatchBytes {
			break
		}
		size = next
	}
	return end, size
}

func (vb *VB) appendWALRecord(dst []byte, block Block) []byte {
	headerSize, tagSize := 28, 0
	if vb.EncryptionEnabled {
		headerSize, tagSize = 24, 16
	}
	start := len(dst)
	end := start + headerSize + len(block.Data) + tagSize
	if cap(dst) < end {
		grown := make([]byte, start, max(end, 2*cap(dst)))
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:start+headerSize]
	header := dst[start:]
	binary.BigEndian.PutUint64(header[0:8], block.SeqNum)
	binary.BigEndian.PutUint64(header[8:16], block.Block)
	binary.BigEndian.PutUint64(header[16:24], block.Len)

	if vb.EncryptionEnabled {
		nonce := makeNonce(block.SeqNum, vb.VolumeUUID, DomainWAL)
		var aad [AADLen]byte
		initAAD(&aad, vb.volumeNameHash)
		updateAAD(&aad, block.Block, block.SeqNum)
		return vb.aead.Seal(dst, nonce[:], block.Data, aad[:])
	}

	checksum := crc32.ChecksumIEEE(header[:24])
	checksum = crc32.Update(checksum, crc32.IEEETable, block.Data)
	binary.BigEndian.PutUint32(header[24:28], checksum)
	return append(dst, block.Data...)
}

func (vb *VB) writeEncodedWAL(record []byte) error {
	wal := &vb.WAL
	wal.mu.Lock()
	defer wal.mu.Unlock()
	if wal.rollbackErr != nil {
		return wal.rollbackErr
	}
	if len(wal.DB) == 0 {
		return errors.New("no active WAL")
	}

	current := wal.DB[len(wal.DB)-1]
	// Stat supplies the rollback boundary for both solo and batched appends.
	before, err := current.Stat()
	if err != nil {
		return fmt.Errorf("stat active WAL: %w", err)
	}
	n, err := wal.write(current, record)
	if n > 0 {
		wal.dirty.Store(true)
	}
	if err == nil && n == len(record) {
		return nil
	}
	if err == nil {
		err = io.ErrShortWrite
	}
	if n == 0 {
		return fmt.Errorf("append WAL: %w", err)
	}

	offset := before.Size()
	var truncErr error
	if wal.truncateFile != nil {
		truncErr = wal.truncateFile(current, offset)
	} else {
		truncErr = current.Truncate(offset)
	}
	if truncErr != nil {
		wal.rollbackErr = fmt.Errorf("WAL rollback to %d failed after append of %d/%d bytes: %w", offset, n, len(record), errors.Join(err, truncErr))
		return wal.rollbackErr
	}
	return fmt.Errorf("WAL write failed (truncated to %d) after append of %d/%d bytes: %w", offset, n, len(record), err)
}

// WriteShardedWAL writes a block to the appropriate shard based on block number.
// Only the target shard's mutex is acquired, so writes to different shards
// have zero lock contention. The record is the single-file WAL record, sealed
// on an encrypted volume.
func (vb *VB) WriteShardedWAL(block Block) error {
	sw := vb.ShardedWAL
	shard := sw.Shards[block.Block&ShardMask]
	record := vb.appendWALRecord(nil, block)

	shard.mu.Lock()
	defer shard.mu.Unlock()
	return sw.appendLocked(shard, record)
}

func (vb *VB) ReadWAL() (err error) {
	block := Block{}
	vb.WAL.mu.RLock()

	// Scan through the file, reading the block number, offset, length, checksum, and block data
	currentWAL := vb.WAL.DB[len(vb.WAL.DB)-1]

	defer vb.WAL.mu.RUnlock()

	for {
		// Read the block number
		headers := make([]byte, 28)
		_, err := currentWAL.Read(headers)

		if err != nil {
			if err == io.EOF {
				break
			}
			return err
		}

		block.SeqNum = binary.BigEndian.Uint64(headers[:8])
		block.Block = binary.BigEndian.Uint64(headers[8:16])
		block.Len = binary.BigEndian.Uint64(headers[16:24])
		checksum := binary.BigEndian.Uint32(headers[24:28])

		// Read the block data
		block.Data = make([]byte, block.Len)

		// TODO: Optimise, read entire block at once, from the header magic that tells us the length
		var n int
		n, err = currentWAL.Read(block.Data)

		if n != safecast.Uint64ToInt(block.Len) {
			return fmt.Errorf("incomplete read: got %d bytes, expected %d", n, block.Len)
		}

		// Calculate a CRC32 checksum of the block data and headers
		checksum_validated := crc32.ChecksumIEEE(headers[:8])
		checksum_validated = crc32.Update(checksum_validated, crc32.IEEETable, headers[8:16])
		checksum_validated = crc32.Update(checksum_validated, crc32.IEEETable, headers[16:24])
		checksum_validated = crc32.Update(checksum_validated, crc32.IEEETable, block.Data[:n])

		if checksum_validated != checksum {
			err2 := errors.New("checksum mismatch for block " + strconv.FormatUint(block.Block, 10) + " offset: " + strconv.FormatUint(block.Offset, 10))
			vb.logger().Error("checksum mismatch", "error", err2)
			return err2
		}

		if err != nil {
			if err == io.EOF {
				break
			}
			return err
		}
	}

	return nil
}

func (vb *VB) WriteBlockWAL(blocks *[]BlockLookup) (err error) {
	return err

	// vb.BlockToObjectWAL.mu.Lock()

	// // Get the current WAL file
	// currentWAL := vb.BlockToObjectWAL.DB[len(vb.BlockToObjectWAL.DB)-1]

	// //vb.logger().Info("Writing to Block WAL file", "filename", currentWAL.Name())

	// // Format for each block in the BlockWAL
	// // [start_block, uint64][num_blocks, uint16][object_id, uint64][object_offset, uint32][checksum, uint32]
	// // big endian

	// for _, block := range *blocks {
	// 	//vb.logger().Info("Writing block to BlockWAL", "block", block)

	// 	data := vb.writeBlockWalChunk(&block)

	// 	_, err := currentWAL.Write(data)

	// 	if err != nil {
	// 		vb.logger().Error("ERROR WRITING BLOCK TO BLOCK WAL:", "error", err)
	// 		vb.BlockToObjectWAL.mu.Unlock()
	// 		return err
	// 	}

	// }

	// vb.BlockToObjectWAL.mu.Unlock()

	// // Cycle to the next Block WAL file
	// // Create the Block WAL
	// nextBlockWalNum := vb.BlockToObjectWAL.WallNum.Add(1)
	// err = vb.OpenWAL(&vb.BlockToObjectWAL, fmt.Sprintf("%s/%s", vb.BlockToObjectWAL.BaseDir, types.GetFilePath(types.FileTypeWALBlock, nextBlockWalNum, vb.GetVolume())))
	// //	err = vb.OpenWAL(&vb.BlockToObjectWAL, fmt.Sprintf("%s/%s/wal/blocks/blocks.%08d.bin", vb.BlockToObjectWAL.BaseDir, vb.GetVolume(), nextBlockWalNum))
	// if err != nil {
	// 	vb.logger().Error("ERROR OPENING BLOCK WAL:", "error", err)
	// 	return err
	// }

	// return nil
}

// blockWalChunkSize is the on-disk size of a serialized BlockLookup entry in
// the block-to-object checkpoint. Format (big-endian):
//
//	[StartBlock(8) | NumBlocks(2) | ObjectID(8) | ObjectOffset(4) | SeqNum(8) | CRC32(4)]
//
// SeqNum drives nonce + AAD reconstruction on the decrypt path; the field
// is populated unconditionally so encrypted and unencrypted volumes share
// a single checkpoint format. Pre-encryption
// checkpoints written under the previous 26-byte layout are unreadable by
// post-cutover binaries — volumes must be recreated. CRC32 is retained on
// metadata because the checkpoint stays plaintext (not AEAD-sealed).
const blockWalChunkSize = 34

// blockToObjectWALMagic identifies a block-to-object checkpoint stream.
//
// Unlike the chunk and single-file-WAL magics, this one is NOT switched by
// EncryptionEnabled: the block map is metadata and stays plaintext on both
// encrypted and unencrypted volumes, so both write the same magic. That is
// what lets a checkpoint be decoded from its bytes alone, with no volume
// identity and no master key.
var blockToObjectWALMagic = [4]byte{'V', 'B', 'W', 'B'}

// blockCheckpointHeaderSize is the size of the header preceding the
// blockWalChunkSize-sized records: magic(4) + Version(2) + Timestamp(8).
const blockCheckpointHeaderSize = 14

func (vb *VB) writeBlockWalChunk(block *BlockLookup) []byte {
	return appendBlockRecord(nil, *block, blockWalChunkSize)
}

func appendBlockRecord(dst []byte, block BlockLookup, size int) []byte {
	start := len(dst)
	dst = append(dst, make([]byte, size)...)
	data := dst[start:]

	binary.BigEndian.PutUint64(data[0:8], block.StartBlock)
	binary.BigEndian.PutUint16(data[8:10], block.NumBlocks)
	binary.BigEndian.PutUint64(data[10:18], block.ObjectID)
	binary.BigEndian.PutUint32(data[18:22], block.ObjectOffset)
	binary.BigEndian.PutUint64(data[22:30], block.SeqNum)

	checksumOffset := size - 4
	if size == qualifiedSnapshotBlockSize {
		binary.BigEndian.PutUint64(data[30:38], block.ChunkEpoch)
	}
	binary.BigEndian.PutUint32(data[checksumOffset:], crc32.ChecksumIEEE(data[:checksumOffset]))
	return dst
}

// decodeBlockWalChunk decodes one blockWalChunkSize-sized record and verifies
// its CRC32. data must be exactly blockWalChunkSize bytes; callers slice it.
// Receiver-free so the checkpoint format can be decoded without a VB — see
// ParseBlockCheckpointBytes.
func decodeBlockWalChunk(data []byte) (block BlockLookup, err error) {
	return decodeBlockRecord(data, blockWalChunkSize)
}

func decodeBlockRecord(data []byte, size int) (block BlockLookup, err error) {
	if len(data) != size {
		return block, fmt.Errorf("block record is %d bytes, want %d", len(data), size)
	}

	block.StartBlock = binary.BigEndian.Uint64(data[:8])
	block.NumBlocks = binary.BigEndian.Uint16(data[8:10])
	block.ObjectID = binary.BigEndian.Uint64(data[10:18])
	block.ObjectOffset = binary.BigEndian.Uint32(data[18:22])
	block.SeqNum = binary.BigEndian.Uint64(data[22:30])

	if size == qualifiedSnapshotBlockSize {
		block.ChunkEpoch = binary.BigEndian.Uint64(data[30:38])
	}
	checksumOffset := size - 4
	checksum := binary.BigEndian.Uint32(data[checksumOffset:])

	checksumValidated := crc32.ChecksumIEEE(data[:checksumOffset])
	if checksumValidated != checksum {
		return block, fmt.Errorf("checksum mismatch: got %d, want %d", checksumValidated, checksum)
	}

	return block, nil
}

// chunkJob is one unit of work for the parallel chunk uploader: a filled
// chunk buffer plus the blocks it contains, ready for createChunkFile.
type chunkJob struct {
	buf    []byte
	blocks []Block
}

// parallelUploader bounds concurrent createChunkFile calls to vb.UploadWorkers
// in-flight jobs. Combined with the existing guest-write MaxPendingBytes
// backpressure gate, this keeps memory bounded during a drain. The first
// worker error cancels the derived context so in-flight createChunkFile calls
// (and the Backend.WriteCtx they drive) unwind promptly instead of continuing
// to push chunks that will just be discarded on drain failure.
type parallelUploader struct {
	vb       *VB
	walNum   uint64
	workChan chan chunkJob
	wg       sync.WaitGroup
	cancel   context.CancelFunc
	errOnce  sync.Once
	firstErr error
	failed   atomic.Bool
}

// newParallelUploader starts vb.UploadWorkers goroutines (1 if UploadWorkers
// is unset/invalid) draining a bounded work channel into createChunkFile for
// the given walNum. Returns the uploader and a context derived from ctx that
// is canceled on the first worker error; callers do not need to use the
// returned context themselves (submit/wait handle it), but createChunkFile
// receives it so backend writes fail fast after a sibling chunk's error.
func (vb *VB) newParallelUploader(ctx context.Context, walNum uint64) (*parallelUploader, context.Context) {
	workers := vb.UploadWorkers
	if workers <= 0 {
		workers = DefaultUploadWorkers
	}

	jobCtx, cancel := context.WithCancel(ctx)

	u := &parallelUploader{
		vb:       vb,
		walNum:   walNum,
		workChan: make(chan chunkJob, workers),
		cancel:   cancel,
	}

	u.wg.Add(workers)
	for range workers {
		go func() {
			defer u.wg.Done()
			for job := range u.workChan {
				if err := vb.createChunkFile(jobCtx, u.walNum, &job.buf, &job.blocks); err != nil {
					u.errOnce.Do(func() {
						u.firstErr = err
						u.failed.Store(true)
						cancel()
					})
				}
			}
		}()
	}

	return u, jobCtx
}

// submit copies buf and blocks into fresh slices, then hands the copy to a
// worker. The copy is required: the caller (WriteWALToChunkCtx /
// WriteShardedWALToChunkCtx) resets/reuses those backing arrays for the next
// chunk immediately after calling submit. No-op once an earlier job in this
// drain pass has failed — the derived context is already canceled, so there
// is nothing to gain from queuing more chunk uploads.
func (u *parallelUploader) submit(buf []byte, blocks []Block) {
	if u.failed.Load() {
		return
	}

	bufCopy := make([]byte, len(buf))
	copy(bufCopy, buf)
	blocksCopy := make([]Block, len(blocks))
	copy(blocksCopy, blocks)

	u.workChan <- chunkJob{buf: bufCopy, blocks: blocksCopy}
}

// wait closes the work channel, waits for all in-flight uploads to finish,
// and returns the first error encountered across all workers (nil if every
// chunk uploaded successfully).
func (u *parallelUploader) wait() error {
	close(u.workChan)
	u.wg.Wait()
	u.cancel()
	return u.firstErr
}

// WriteShardedWALToChunk consolidates all shard files into unified 4MB chunks.
// It briefly locks all shards to rotate to the next generation, then reads
// the closed shard files in parallel, deduplicates, sorts, and creates chunks.
func (vb *VB) WriteShardedWALToChunk(force bool) error {
	return vb.WriteShardedWALToChunkCtx(context.Background(), force)
}

// WriteShardedWALToChunkCtx is WriteShardedWALToChunk with a caller-supplied
// context threaded through the chunk uploads.
func (vb *VB) WriteShardedWALToChunkCtx(ctx context.Context, force bool) error {
	sw := vb.ShardedWAL
	if sw == nil {
		return fmt.Errorf("ShardedWAL not initialized")
	}

	// Retry any generation stranded by an earlier failed upload before
	// rotating in a new one, so the uploader ticker keeps retrying without
	// waiting for a forced drain.
	if err := vb.retryPendingWALChunks(ctx, vb.consolidateShardedWALGeneration); err != nil {
		return err
	}

	// If no shard files are open, this VB instance doesn't own the WAL.
	// Skip consolidation (matches legacy WriteWALToChunk empty-DB guard).
	hasOpenShards := false
	for i := range NumShards {
		sw.Shards[i].mu.RLock()
		open := sw.Shards[i].DB != nil
		sw.Shards[i].mu.RUnlock()
		if open {
			hasOpenShards = true
			break
		}
	}
	if !hasOpenShards {
		return nil
	}

	// Check total size across all shards
	if !force {
		var totalSize int64
		for i := range NumShards {
			shard := sw.Shards[i]
			shard.mu.RLock()
			if shard.DB != nil {
				if fstat, err := shard.DB.Stat(); err == nil {
					totalSize += fstat.Size()
				}
			}
			shard.mu.RUnlock()
		}
		if totalSize < int64(vb.ObjBlockSize) {
			vb.logger().InfoContext(ctx, "Sharded WAL total size less than chunk size, skipping", "totalSize", totalSize)
			return nil
		}
	}

	currentWALNum, err := vb.rotateShardedWAL()
	if err != nil {
		return err
	}

	if err := vb.consolidateShardedWALGeneration(ctx, currentWALNum); err != nil {
		vb.pendingWALMu.Lock()
		vb.pendingWALChunks = append(vb.pendingWALChunks, currentWALNum)
		vb.pendingWALMu.Unlock()
		return err
	}
	vb.markWALConsolidated(currentWALNum)

	return nil
}

// consolidateShardedWALGeneration reads generation walNum's closed shard
// files in parallel, dedupes, sorts, and uploads chunks to the backend.
// walNum must already be rotated out (its shard files closed) before
// calling; this touches neither WallNum nor open shard files, so it is safe
// to call on a generation that was rotated out by an earlier attempt.
func (vb *VB) consolidateShardedWALGeneration(ctx context.Context, walNum uint64) error {
	sw := vb.ShardedWAL

	// Read closed shard files in parallel
	type shardResult struct {
		blocks []Block
		err    error
	}
	results := make([]shardResult, NumShards)
	var wg sync.WaitGroup
	headerSize := vb.WALHeaderSize()

	for i := range NumShards {
		wg.Add(1)
		go func(shardID int) {
			defer wg.Done()

			filename := filepath.Join(sw.BaseDir,
				types.GetShardedWALPath(vb.GetVolume(), walNum, shardID))

			// Open and rotation create every shard, empty ones too, so a
			// missing file is a lost shard and fails the drain.
			file, err := os.OpenFile(filename, os.O_RDONLY, 0600)
			if err != nil {
				results[shardID].err = fmt.Errorf("failed to open shard %d for reading: %w", shardID, err)
				return
			}
			defer file.Close()

			// The shard may hold the only copy of acknowledged writes, so a
			// header or record that cannot be fully read fails the drain.
			header := make([]byte, headerSize)
			if _, err := io.ReadFull(file, header); err != nil {
				results[shardID].err = fmt.Errorf("%w: read header of shard %d: %w", ErrIntegrity, shardID, err)
				return
			}
			if err := vb.checkWALHeader(header, filename); err != nil {
				results[shardID].err = fmt.Errorf("%w: shard %d: %w", ErrIntegrity, shardID, err)
				return
			}

			blocks, _, err := vb.readWALRecoveryRecords(file, filename)
			if err != nil {
				results[shardID].err = fmt.Errorf("shard %d: %w", shardID, err)
				return
			}
			results[shardID].blocks = blocks
		}(i)
	}
	wg.Wait()

	// Check for errors and merge all blocks
	var allBlocks []Block
	for i := range NumShards {
		if results[i].err != nil {
			return results[i].err
		}
		allBlocks = append(allBlocks, results[i].blocks...)
	}

	if len(allBlocks) == 0 {
		return nil
	}

	// Deduplicate: highest SeqNum wins
	blocksMap := make(BlocksMapOptimised, len(allBlocks))
	for index, block := range allBlocks {
		if existing, ok := blocksMap[block.Block]; !ok || existing.SeqNum < block.SeqNum {
			blocksMap[block.Block] = BlockOptimised{
				SeqNum: block.SeqNum,
				Index:  index,
			}
		}
	}

	// Sort by block number
	sortedBlocks := make([]*Block, 0, len(blocksMap))
	for _, block := range blocksMap {
		sortedBlocks = append(sortedBlocks, &allBlocks[block.Index])
	}
	sort.Slice(sortedBlocks, func(i, j int) bool { return sortedBlocks[i].Block < sortedBlocks[j].Block })

	// Create 4MB chunks, uploaded via a bounded parallel worker pool.
	chunkBuffer := make([]byte, 0, vb.ObjBlockSize)
	matchedBlocks := make([]Block, 0)

	up, _ := vb.newParallelUploader(ctx, walNum)

	for _, block := range sortedBlocks {
		chunkBuffer = append(chunkBuffer, block.Data...)
		matchedBlocks = append(matchedBlocks, Block{
			SeqNum: block.SeqNum,
			Block:  block.Block,
		})

		if len(chunkBuffer) >= int(vb.ObjBlockSize) {
			up.submit(chunkBuffer, matchedBlocks)
			chunkBuffer = chunkBuffer[:0]
			matchedBlocks = make([]Block, 0)
		}
	}

	// Submit remaining data
	if len(chunkBuffer) > 0 {
		up.submit(chunkBuffer, matchedBlocks)
	}

	if err := up.wait(); err != nil {
		return fmt.Errorf("failed to create chunk file: %w", err)
	}

	return nil
}

func (vb *VB) WriteWALToChunk(force bool) error {
	return vb.WriteWALToChunkCtx(context.Background(), force)
}

// retryPendingWALChunks retries WAL generations that were rotated out by an
// earlier consolidation but whose chunk upload failed, oldest first. Each
// entry is dropped only once its consolidation succeeds; the first failure
// stops the retry immediately and is returned so the caller's drain still
// reports it (and, on ErrNoSpace, keeps the backendFull latch set).
func (vb *VB) retryPendingWALChunks(ctx context.Context, consolidate func(context.Context, uint64) error) error {
	for {
		vb.pendingWALMu.Lock()
		if len(vb.pendingWALChunks) == 0 {
			vb.pendingWALMu.Unlock()
			return nil
		}
		walNum := vb.pendingWALChunks[0]
		vb.pendingWALMu.Unlock()

		if err := consolidate(ctx, walNum); err != nil {
			return err
		}
		vb.markWALConsolidated(walNum)

		// Drop the entry only after a successful consolidation. Re-check the
		// head in case a concurrent caller already removed it.
		vb.pendingWALMu.Lock()
		if len(vb.pendingWALChunks) > 0 && vb.pendingWALChunks[0] == walNum {
			vb.pendingWALChunks = vb.pendingWALChunks[1:]
		}
		vb.pendingWALMu.Unlock()
	}
}

// markWALConsolidated records a generation whose blocks are now durable as
// backend chunks. It becomes reclaimable once a checkpoint naming them lands.
func (vb *VB) markWALConsolidated(walNum uint64) {
	vb.pendingWALMu.Lock()
	vb.consolidatedWALs = append(vb.consolidatedWALs, walNum)
	vb.pendingWALMu.Unlock()
}

// walGenerationFiles returns the local files holding generation walNum: one on
// the single-file WAL, one per shard on the sharded WAL.
func (vb *VB) walGenerationFiles(walNum uint64) []string {
	if vb.UseShardedWAL && vb.ShardedWAL != nil {
		paths := make([]string, 0, NumShards)
		for shardID := range NumShards {
			paths = append(paths, filepath.Join(vb.ShardedWAL.BaseDir,
				types.GetShardedWALPath(vb.GetVolume(), walNum, shardID)))
		}
		return paths
	}
	return []string{filepath.Join(vb.WAL.BaseDir,
		types.GetFilePath(types.FileTypeWALChunk, walNum, vb.GetVolume()))}
}

// reclaimConsolidatedWALs deletes the local WAL files of every generation
// consolidated since the last checkpoint. Call only once SaveLiveCheckpointCtx
// has succeeded: before that the WAL is the only record mapping those blocks.
//
// A failed unlink is logged, not returned. RecoverLocalWALs replays a leftover
// harmlessly on the next open, so it costs space rather than correctness, and
// failing an otherwise clean drain over it would be the worse trade. The
// generation does go back on the list, because a transient failure that dropped
// it would leave those bytes held for the life of the volume, which is the
// growth this exists to stop.
// takeConsolidatedWALs removes and returns the generations consolidated so
// far. Call it before the checkpoint that covers them, so a generation
// consolidated after that checkpoint was captured cannot join the batch.
func (vb *VB) takeConsolidatedWALs() []uint64 {
	vb.pendingWALMu.Lock()
	defer vb.pendingWALMu.Unlock()
	taken := vb.consolidatedWALs
	vb.consolidatedWALs = nil
	return taken
}

// returnConsolidatedWALs puts a batch back, ahead of anything consolidated
// since it was taken: those generations are older.
func (vb *VB) returnConsolidatedWALs(batch []uint64) {
	if len(batch) == 0 {
		return
	}
	vb.pendingWALMu.Lock()
	vb.consolidatedWALs = append(batch, vb.consolidatedWALs...)
	vb.pendingWALMu.Unlock()
}

func (vb *VB) reclaimConsolidatedWALs(reclaim []uint64) {
	var retry []uint64
	for _, walNum := range reclaim {
		failed := false
		for _, path := range vb.walGenerationFiles(walNum) {
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				vb.logger().Warn("failed to reclaim consolidated WAL file", "file", path, "error", err)
				failed = true
			}
		}
		if failed {
			retry = append(retry, walNum)
		}
	}
	vb.returnConsolidatedWALs(retry)
}

// WriteWALToChunkCtx is WriteWALToChunk with a caller-supplied context
// threaded through the chunk uploads. Consolidates the WAL (or dispatches to
// the sharded WAL) into a durable chunk object on the backend.
func (vb *VB) WriteWALToChunkCtx(ctx context.Context, force bool) (err error) {
	start := time.Now()
	defer func() {
		outcome := "success"
		if err != nil {
			outcome = "error"
		}
		recordWALOp(ctx, "consolidate", vb.VolumeName, outcome, time.Since(start))
	}()

	// Dispatch to sharded implementation when enabled
	if vb.UseShardedWAL {
		return vb.WriteShardedWALToChunkCtx(ctx, force)
	}

	// Retry any generation stranded by an earlier failed upload before
	// rotating in a new one, so the uploader ticker keeps retrying without
	// waiting for a forced drain.
	if err := vb.retryPendingWALChunks(ctx, vb.consolidateWALGeneration); err != nil {
		return err
	}

	currentWALNum, rotated, err := vb.rotateChunkWAL(force)
	if err != nil || !rotated {
		return err
	}

	if err := vb.consolidateWALGeneration(ctx, currentWALNum); err != nil {
		vb.pendingWALMu.Lock()
		vb.pendingWALChunks = append(vb.pendingWALChunks, currentWALNum)
		vb.pendingWALMu.Unlock()
		return err
	}
	vb.markWALConsolidated(currentWALNum)

	return nil
}

// rotateChunkWAL waits for the append-to-pending handoff before sealing.
func (vb *VB) rotateChunkWAL(force bool) (uint64, bool, error) {
	vb.flushMu.Lock()
	defer vb.flushMu.Unlock()
	wal := &vb.WAL
	wal.mu.Lock()
	defer wal.mu.Unlock()

	if wal.rollbackErr != nil {
		return 0, false, wal.rollbackErr
	}
	if len(wal.DB) == 0 {
		return 0, false, nil
	}
	current := wal.DB[len(wal.DB)-1]
	if !force {
		info, err := current.Stat()
		if err != nil {
			return 0, false, fmt.Errorf("validate WAL size: %w", err)
		}
		if info.Size() < int64(vb.ObjBlockSize) {
			return 0, false, nil
		}
	}
	if err := current.Sync(); err != nil {
		return 0, false, fmt.Errorf("sync WAL before chunking: %w", err)
	}

	currentNum := wal.WallNum.Load()
	next := currentNum + 1
	path := filepath.Join(wal.BaseDir, types.GetFilePath(types.FileTypeWALChunk, next, vb.GetVolume()))
	if err := vb.openWALLocked(wal, path, true); err != nil {
		return 0, false, err
	}
	wal.WallNum.Store(next)
	if err := current.Close(); err != nil {
		vb.logger().Warn("failed to close pending WAL", "error", err)
	}
	return currentNum, true, nil
}

// consolidateWALGeneration reads, dedupes, and uploads WAL generation walNum's
// blocks to the backend as chunk objects. walNum must already be rotated out
// of vb.WAL.DB (its file closed) before calling; this touches neither
// WallNum nor open file handles, so it is safe to call on a generation that
// was rotated out by an earlier consolidation attempt.
func (vb *VB) consolidateWALGeneration(ctx context.Context, walNum uint64) error {
	filename := fmt.Sprintf("%s/%s", vb.WAL.BaseDir, types.GetFilePath(types.FileTypeWALChunk, walNum, vb.GetVolume()))
	pendingWAL2, err := os.OpenFile(filename, os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer pendingWAL2.Close()

	// Read and validate WAL header (magic, version, timestamp)
	headers := make([]byte, vb.WALHeaderSize())
	if _, err := io.ReadFull(pendingWAL2, headers); err != nil {
		return fmt.Errorf("error reading WAL headers: %w", err)
	}

	if !bytes.Equal(headers[:4], vb.WAL.WALMagic[:]) {
		// Under encryption a VBWL header here means a pre-encryption WAL
		// file is being replayed by an encrypted runtime; surface the
		// dedicated migration error so callers can route the operator to
		// the migration tool instead of an opaque "magic mismatch".
		if vb.EncryptionEnabled && bytes.Equal(headers[:4], []byte{'V', 'B', 'W', 'L'}) {
			return fmt.Errorf("%w: WAL magic mismatch in %s (file=VBWL, runtime=VBWE)", ErrPreEncryptionFormat, filename)
		}
		return fmt.Errorf("WAL magic mismatch in %s: got %q, expected %q", filename, headers[:4], vb.WAL.WALMagic[:])
	}

	if binary.BigEndian.Uint16(headers[4:6]) != vb.Version {
		return fmt.Errorf("version mismatch")
	}

	// Read blocks from WAL, pre-allocate the estimated number of blocks that could be in the chunk
	blocks := make([]Block, 0, (vb.ObjBlockSize/vb.BlockSize)+1)

	if vb.EncryptionEnabled {
		// Encrypted WAL record layout (magic VBWE):
		//   [SeqNum(8) | BlockNum(8) | BlockLen(8) | ciphertext(BlockLen) | tag(16)]
		// = 40 + BlockSize bytes. Nonce (SeqNum, VolumeUUID, DomainWAL),
		// AAD (volumeNameHash, BlockNum, SeqNum). The 16-byte GCM tag
		// subsumes the dropped CRC32; aead.Open validates confidentiality
		// and integrity in one pass.
		recordSize := 40 + int(vb.BlockSize)
		record := make([]byte, recordSize)
		var aad [AADLen]byte
		initAAD(&aad, vb.volumeNameHash)
		for {
			if _, err := io.ReadFull(pendingWAL2, record); err != nil {
				if err == io.EOF {
					break
				}
				return fmt.Errorf("error reading encrypted WAL data: %w", err)
			}

			seqNum := binary.BigEndian.Uint64(record[0:8])
			blockNum := binary.BigEndian.Uint64(record[8:16])
			blockLen := binary.BigEndian.Uint64(record[16:24])

			nonce := makeNonce(seqNum, vb.VolumeUUID, DomainWAL)
			updateAAD(&aad, blockNum, seqNum)
			plain, err := vb.aead.Open(nil, nonce[:], record[24:], aad[:])
			if err != nil {
				pos, _ := pendingWAL2.Seek(0, io.SeekCurrent)
				vb.logger().Error("WAL aead.Open failed", "filename", filename, "pos", pos, "block", blockNum, "seqNum", seqNum)
				return fmt.Errorf("%w: WAL record block %d seqNum %d in %s: %w", ErrIntegrity, blockNum, seqNum, filename, err)
			}

			blocks = append(blocks, Block{
				SeqNum: seqNum,
				Block:  blockNum,
				Len:    blockLen,
				Data:   plain,
			})
		}
	} else {
		for {
			data := make([]byte, 28+vb.BlockSize)
			_, err := io.ReadFull(pendingWAL2, data)
			if err != nil {
				if err == io.EOF {
					break
				}
				return fmt.Errorf("error reading WAL data: %w", err)
			}

			// Validate checksum
			checksum := binary.BigEndian.Uint32(data[24:28])

			checksumValidated := crc32.ChecksumIEEE(data[:24])
			// Skip the checksum (24:28), just the data next
			checksumValidated = crc32.Update(checksumValidated, crc32.IEEETable, data[28:])

			if checksumValidated != checksum {
				pos, err := pendingWAL2.Seek(0, io.SeekCurrent)
				if err != nil {
					return fmt.Errorf("error seeking in WriteWALToChunk: %w", err)
				}

				vb.logger().Error("checksum mismatch in WriteWALToChunk", "filename", filename, "pos", pos, "checksum", checksum, "checksumValidated", checksumValidated)
				return fmt.Errorf("checksum mismatch in WriteWALToChunk")
			}

			blocks = append(blocks, Block{
				SeqNum: binary.BigEndian.Uint64(data[:8]),
				Block:  binary.BigEndian.Uint64(data[8:16]),
				Len:    binary.BigEndian.Uint64(data[16:24]),
				Data:   data[28:],
			})
		}
	}

	// Deduplicate and sort blocks
	blocksMap := make(BlocksMapOptimised, len(blocks))
	for index, block := range blocks {
		if existing, ok := blocksMap[block.Block]; !ok || existing.SeqNum < block.SeqNum {
			blocksMap[block.Block] = BlockOptimised{
				SeqNum: block.SeqNum,
				Index:  index,
			}
		}
	}

	sortedBlocks := make([]*Block, 0, len(blocksMap))
	for _, block := range blocksMap {
		sortedBlocks = append(sortedBlocks, &blocks[block.Index])
	}
	sort.Slice(sortedBlocks, func(i, j int) bool { return sortedBlocks[i].Block < sortedBlocks[j].Block })

	var chunkBuffer = make([]byte, 0, vb.ObjBlockSize)
	var matchedBlocks = make([]Block, 0)

	up, ctx := vb.newParallelUploader(ctx, walNum)

	for _, block := range sortedBlocks {
		chunkBuffer = append(chunkBuffer, block.Data...)
		matchedBlocks = append(matchedBlocks, Block{
			SeqNum: block.SeqNum,
			Block:  block.Block,
		})

		// If buffer is full (default 4MB), submit for upload
		if len(chunkBuffer) >= int(vb.ObjBlockSize) {
			up.submit(chunkBuffer, matchedBlocks)

			chunkBuffer = chunkBuffer[:0] // Reset buffer
			matchedBlocks = make([]Block, 0)
		}
	}

	// Submit any remaining data as the last chunk
	if len(chunkBuffer) > 0 {
		up.submit(chunkBuffer, matchedBlocks)
	}

	if err := up.wait(); err != nil {
		vb.logger().ErrorContext(ctx, "Failed to create chunk file", "error", err)
		return err
	}

	return nil
}

// blockStride returns the per-block on-disk byte distance within a chunk:
// BlockSize normally, or BlockSize+16 on encrypted volumes to account for
// the GCM tag appended after each sealed block.
func (vb *VB) blockStride() uint32 {
	stride := vb.BlockSize
	if vb.EncryptionEnabled {
		stride += 16
	}
	return stride
}

func (vb *VB) nextChunkRef() (types.ChunkRef, error) {
	if !vb.mapChain.qualified.Load() {
		return types.ChunkRef{ID: vb.ObjectNum.Add(1) - 1}, nil
	}
	if vb.LeaseEpoch == 0 {
		return types.ChunkRef{}, ErrMapNoLeaseEpoch
	}
	cursor := vb.LaunchChunkIDs
	if cursor == nil {
		cursor = &vb.chunkIDs
	}
	for {
		id := cursor.Load()
		if id == ^uint64(0) {
			return types.ChunkRef{}, errors.New("qualified chunk identifier exhausted")
		}
		if cursor.CompareAndSwap(id, id+1) {
			return types.ChunkRef{Epoch: vb.LeaseEpoch, ID: id}, nil
		}
	}
}

// EnableReadCache starts a read cache of at most capBytes in dir. Only an
// encrypted volume may have one, because AEAD is what catches a bad unit.
func (vb *VB) EnableReadCache(dir string, capBytes int64) error {
	if !vb.EncryptionEnabled {
		return ErrReadCacheUnencrypted
	}
	c, err := newReadCache(dir, capBytes)
	if err != nil {
		return err
	}
	vb.readCache = c
	c.start()
	return nil
}

// readChunkVerified reads a chunk range and passes it to verify. When the
// range came from the read cache and verify fails, the units are dropped and
// the range is read from the backend once.
func (vb *VB) readChunkVerified(ctx context.Context, volume string, ref types.ChunkRef, offset, length uint32, verify func([]byte) error) error {
	c := vb.readCache
	if c == nil {
		data, err := vb.readChunk(ctx, volume, ref, offset, length)
		if err != nil {
			return err
		}
		return verify(data)
	}
	key := ref.Key(volume)
	if data, ok := c.read(key, offset, length); ok {
		if err := verify(data); err == nil {
			return nil
		}
		c.drop(key, offset, length)
	}
	data, err := vb.readChunk(ctx, volume, ref, offset, length)
	if err != nil {
		return err
	}
	if err := verify(data); err != nil {
		return err
	}
	// Only a verified range fills, and a fetched unit is kept only if it holds
	// the same bytes where it overlaps that range and, for the first unit, the
	// encrypted chunk magic.
	c.missed(key, offset, length, func(fctx context.Context, unitStart uint32) ([]byte, error) {
		return vb.readCacheUnit(fctx, volume, ref, unitStart)
	}, func(unitStart uint32, unit []byte) bool {
		if unitStart == 0 && (len(unit) < 4 || string(unit[:4]) != "VBCE") {
			return false
		}
		lo, hi := max(offset, unitStart), min(offset+length, unitStart+safecast.IntToUint32(len(unit)))
		return lo >= hi || bytes.Equal(unit[lo-unitStart:hi-unitStart], data[lo-offset:hi-offset])
	})
	return nil
}

// readCacheUnit fetches one unit; the last unit of an object is short, so a
// short read falls back to the whole object.
func (vb *VB) readCacheUnit(ctx context.Context, volume string, ref types.ChunkRef, unitStart uint32) ([]byte, error) {
	b, err := vb.readChunk(ctx, volume, ref, unitStart, readCacheUnit)
	if !errors.Is(err, types.ErrShortRead) && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return b, err
	}
	full, err := vb.readChunk(ctx, volume, ref, 0, 0)
	if err != nil {
		return nil, err
	}
	if int(unitStart) >= len(full) {
		return nil, types.ErrShortRead
	}
	return full[unitStart:min(int(unitStart)+readCacheUnit, len(full))], nil
}

// readChunkHeader reads a chunk header through the read cache. A cached
// header without the encrypted magic is read again from the backend.
func (vb *VB) readChunkHeader(ctx context.Context, volume string, ref types.ChunkRef, offset, length uint32) ([]byte, error) {
	var out []byte
	errMagic := errors.New("magic")
	err := vb.readChunkVerified(ctx, volume, ref, offset, length, func(b []byte) error {
		out = b
		if len(b) >= 4 && string(b[:4]) == "VBCE" {
			return nil
		}
		return errMagic
	})
	if errors.Is(err, errMagic) {
		return out, nil
	}
	return out, err
}

func (vb *VB) readChunk(ctx context.Context, volume string, ref types.ChunkRef, offset, length uint32) ([]byte, error) {
	if ref.Epoch != 0 {
		return vb.Backend.ReadChunkFromCtx(ctx, volume, ref, offset, length)
	}
	if volume == vb.VolumeName {
		return vb.Backend.ReadCtx(ctx, types.FileTypeChunk, ref.ID, offset, length)
	}
	return vb.Backend.ReadFromCtx(ctx, volume, types.FileTypeChunk, ref.ID, offset, length)
}

func (vb *VB) createChunkFile(ctx context.Context, currentWALNum uint64, chunkBuffer *[]byte, matchedBlocks *[]Block) (err error) {
	//runtime.LockOSThread()
	//defer runtime.UnlockOSThread()

	// Atomically allocate this chunk's ObjectID so concurrent consolidations
	// never share a chunk key. The old Load-at-caller/Add-at-end split let two
	// drains reuse an ID and overwrite a chunk (fatal AEAD mismatch on read).
	ref, err := vb.nextChunkRef()
	if err != nil {
		return err
	}
	chunkIndex := ref.ID

	//vb.logger().Info("Creating chunk file", "chunkIndex", chunkIndex, "currentWALNum", currentWALNum)

	headers := vb.ChunkHeader()

	// On encrypted volumes the chunk body is rebuilt as a sequence of sealed
	// blocks at stride BlockSize+16. Per-block nonce: (block.SeqNum,
	// VolumeUUID, DomainChunk). AAD: (volumeNameHash, block.Block,
	// block.SeqNum). The on-disk chunk carries no nonce; decrypt reconstructs
	// it from BlockLookup.SeqNum (set below) at read time.
	bodyBuffer := chunkBuffer
	if vb.EncryptionEnabled {
		bs := int(vb.BlockSize)
		sealed := make([]byte, 0, len(*matchedBlocks)*(bs+16))
		var aad [AADLen]byte
		initAAD(&aad, vb.volumeNameHash)
		for i, mb := range *matchedBlocks {
			start := i * bs
			end := start + bs
			if end > len(*chunkBuffer) {
				return fmt.Errorf("createChunkFile: matchedBlocks/chunkBuffer length mismatch (block %d of %d, buffer %d bytes)", i, len(*matchedBlocks), len(*chunkBuffer))
			}
			nonce := makeNonce(mb.SeqNum, vb.VolumeUUID, DomainChunk)
			updateAAD(&aad, mb.Block, mb.SeqNum)
			sealed = vb.aead.Seal(sealed, nonce[:], (*chunkBuffer)[start:end], aad[:])
		}
		bodyBuffer = &sealed
	}

	if ref.Epoch == 0 {
		err = vb.Backend.WriteCtx(ctx, types.FileTypeChunk, chunkIndex, &headers, bodyBuffer)
	} else {
		err = vb.Backend.WriteChunkCtx(ctx, ref, &headers, bodyBuffer)
	}
	if err != nil {
		return err
	}

	headerLen := len(headers)

	strideU32 := vb.blockStride()
	stride := int(strideU32)

	if vb.beforeChunkMap != nil {
		vb.beforeChunkMap()
	}
	vb.BlocksToObject.mu.Lock()
	installed := false
	// installSegment maps [segStart, segEnd) of matchedBlocks -- which the
	// caller guarantees is one consecutive, superseding run -- onto this chunk.
	installSegment := func(segStart, segEnd int) {
		numBlocks := segEnd - segStart
		first := (*matchedBlocks)[segStart]

		seqNums := make([]uint64, numBlocks)
		for i := segStart; i < segEnd; i++ {
			seqNums[i-segStart] = (*matchedBlocks)[i].SeqNum
		}

		newBlock := BlockLookup{
			StartBlock:   first.Block,
			NumBlocks:    safecast.IntToUint16(numBlocks),
			ObjectID:     chunkIndex,
			ChunkEpoch:   ref.Epoch,
			ObjectOffset: safecast.IntToUint32(headerLen + (segStart * stride)),
			SeqNum:       first.SeqNum,
			SeqNums:      seqNums,
		}

		// Fracture any existing entry this run overwrites (e.g. a prior
		// persisted extent partially rewritten) into its surviving head/tail
		// before inserting the new run. gcRefcount is passed through so
		// surviving fragments keep their share of the old chunk's refcount,
		// rather than always dropping it by exactly one.
		var gcRefcount map[types.ChunkRef]uint64
		if vb.GCEnabled {
			gcRefcount = vb.gcRefcount
		}
		vb.BlocksToObject.insertCoalescedLocked(newBlock, strideU32, gcRefcount)
		installed = true
		if vb.BlocksToObject.trackChanges {
			vb.BlocksToObject.changes = append(vb.BlocksToObject.changes, newBlock)
		}

		// Transition from Pending to Persisted, one range op per run. Per-block
		// SeqNums keep the location/seqNum binding atomic per block; a stale
		// block is rejected per-block inside MarkPersistedRange, same as the
		// single-block MarkPersisted guard.
		if vb.UseBlockStore && vb.BlockStore != nil {
			blocks := make([]uint64, numBlocks)
			for i := range blocks {
				blocks[i] = first.Block + uint64(i)
			}
			vb.BlockStore.markPersistedRangeRef(blocks, ref, newBlock.ObjectOffset, strideU32, seqNums)
		}
	}

	// matchedBlocks is sorted by Block ascending (see caller). Coalesce each
	// maximal consecutive run into a single BlockLookup entry instead of one
	// entry per block: an uncoalesced map grows unboundedly with total bytes
	// ever written, not with live data, which is what drove nbdkit RSS up on
	// long-running volumes.
	// Reused across this chunk's runs. Locals rather than scratch on vb: chunk
	// uploads run on parallel workers, and only the map lock is shared.
	var (
		runOverlaps []BlockLookup
		supersedes  []bool
	)

	runStart := 0
	for runStart < len(*matchedBlocks) {
		runEnd := runStart + 1
		for runEnd < len(*matchedBlocks) && (*matchedBlocks)[runEnd].Block == (*matchedBlocks)[runEnd-1].Block+1 {
			runEnd++
		}

		run := (*matchedBlocks)[runStart:runEnd]
		runOverlaps = vb.BlocksToObject.lookup.collectOverlaps(runOverlaps[:0], run[0].Block, run[len(run)-1].Block+1)

		// A run the map does not cover at all is necessarily all-new, so the one
		// range query above settles every block in it. Reaching that verdict a
		// block at a time costs a tree descent each -- 1,024 per 4 MiB chunk --
		// and a fresh or sparse volume takes this path throughout.
		if len(runOverlaps) == 0 {
			vb.chunkRunsFastPath.Add(1)
			installSegment(runStart, runEnd)
			runStart = runEnd
			continue
		}
		vb.chunkRunsClassified.Add(1)

		// Reject a stale drain: an older WAL segment landing here last would
		// otherwise overwrite the newer, live chunk and drop its refcount to
		// zero, letting the next sweep delete a still-referenced chunk. Only
		// advance on a strictly newer SeqNum. The stale chunk we already
		// uploaded is recorded at refcount zero (if not already tracked) so
		// it becomes a GC candidate instead of leaking silently.
		//
		// Decided per block, not per run: the covering entry may be a coalesced
		// extent whose own SeqNum belongs to its first block, and a run replayed
		// from the WAL routinely straddles blocks with opposite verdicts. One
		// verdict for the whole run drops newer writes or installs superseded
		// ones, and the wrong bytes then persist into the checkpoint.
		//
		// Classified up front against the overlaps collected above, which stay
		// valid as segments are installed below: insertCoalescedLocked touches
		// only the segment's own blocks, and the head/tail it leaves behind
		// carry the same per-block SeqNums the snapshot holds.
		supersedes = classifyRun(runOverlaps, run, supersedes[:0])

		for segStart := runStart; segStart < runEnd; {
			if !supersedes[segStart-runStart] {
				if vb.GCEnabled {
					if _, tracked := vb.gcRefcount[ref]; !tracked {
						vb.gcRefcount[ref] = 0
					}
				}
				segStart++
				continue
			}

			segEnd := segStart + 1
			for segEnd < runEnd && supersedes[segEnd-runStart] {
				segEnd++
			}

			installSegment(segStart, segEnd)

			segStart = segEnd
		}

		runStart = runEnd
	}
	// Only a run actually installed changes the map. Marking it dirty for a
	// chunk whose blocks were all superseded re-persists an unchanged map.
	if installed {
		vb.BlocksToObject.dirty.Store(true)
	}
	vb.BlocksToObject.mu.Unlock()

	// A generation upload can finish after newer writes reached the next WAL.
	uploaded := make(map[uint64]uint64, len(*matchedBlocks))
	for _, mb := range *matchedBlocks {
		uploaded[mb.Block] = max(uploaded[mb.Block], mb.SeqNum)
	}

	vb.PendingBackendWrites.mu.Lock()
	var freedBytes int64
	vb.PendingBackendWrites.Blocks = slices.DeleteFunc(vb.PendingBackendWrites.Blocks, func(block Block) bool {
		seq, ok := uploaded[block.Block]
		if !ok || block.SeqNum > seq {
			return false
		}
		vb.Cache.put(block.Block, block.SeqNum, block.Data)
		freedBytes += int64(len(block.Data))
		return true
	})
	vb.PendingBackendWrites.mu.Unlock()

	// This chunk's bytes have left both Writes.Blocks (filtered out at flush
	// time) and PendingBackendWrites.Blocks (just above) — release them from
	// the backpressure counter WriteAtCtx's awaitBackpressure gate watches.
	vb.pendingBytes.Add(-freedBytes)

	// Do NOT checkpoint per chunk here. createChunkFile runs under the parallel
	// upload pool, so concurrent per-chunk SaveLiveCheckpointCtx calls can PUT
	// out of snapshot order: a worker holding an early, partial map can land its
	// write last and leave the live checkpoint pointing at a stale seqNum, which
	// an encrypted reattach then decrypts as garbage (bad superblock). dirty is
	// set above; the single serialized SaveLiveCheckpointCtx that every driver
	// runs after up.wait() (DrainToBackendCtx, RecoverLocalWALs, Close) writes
	// the complete coalesced map exactly once, after all chunk PUTs have landed.
	//
	// The same reasoning rules out sweeping GC candidates from here too: a
	// chunk this call just dereferenced (oldBlock above) isn't safely
	// deletable until the checkpoint that stops referencing it has landed;
	// GC only sweeps from the serialized point right after that succeeds.
	return nil
}

func (vb *VB) SaveHotState(filename string) (err error) {
	vb.Writes.mu.RLock()

	// Write the BlocksToObject to a file as a binary file
	file, err := os.Create(filename)
	if err != nil {
		return err
	}
	defer file.Close()

	// Write the BlocksToObject to the file as JSON
	if err := json.NewEncoder(file).Encode(vb.Writes.Blocks); err != nil {
		vb.Writes.mu.RUnlock()
		return fmt.Errorf("failed to encode blocks to JSON: %w", err)
	}

	defer vb.Writes.mu.RUnlock()

	return nil
}

func (vb *VB) SaveBlockState() (err error) {
	return vb.SaveBlockStateCtx(context.Background())
}

// SaveBlockStateCtx is SaveBlockState with a caller-supplied context threaded
// through the checkpoint upload.
func (vb *VB) SaveBlockStateCtx(ctx context.Context) (err error) {
	vb.BlocksToObject.mu.RLock()
	defer vb.BlocksToObject.mu.RUnlock()

	//checkpoint := []byte{}

	// Write the BlocksToObject to a file as a binary file
	/*
		file, err := os.Create(filename)
		if err != nil {
			return err
		}
		defer file.Close()
	*/

	// Write the BlocksToObject to the file as binary
	// Loop through each block

	checkpoint := vb.BlockToObjectWALHeader()

	//file.Write(header)

	// Expand each coalesced entry back into one 34-byte record per physical
	// block: the on-disk wire format stays unchanged even though the
	// in-memory map is coalesced into extents.
	stride := vb.blockStride()
	vb.BlocksToObject.lookup.scan(func(block BlockLookup) bool {
		for _, single := range expandBlockLookup(block, stride) {
			checkpoint = append(checkpoint, vb.writeBlockWalChunk(&single)...)
		}
		return true
	})

	filepath := fmt.Sprintf("%s/%s", vb.BaseDir, types.GetFilePath(types.FileTypeBlockCheckpoint, vb.BlockToObjectWAL.WallNum.Load(), vb.GetVolume()))
	file, err := os.Create(filepath)

	if err != nil {
		return err
	}

	defer file.Close()

	// Write the file locally
	if _, err = file.Write(checkpoint); err != nil {
		return fmt.Errorf("failed to write block checkpoint: %w", err)
	}

	headers := []byte{}

	// Next, upload the file to the backend
	err = vb.Backend.WriteCtx(ctx, types.FileTypeBlockCheckpoint, vb.BlockToObjectWAL.WallNum.Load(), &headers, &checkpoint)
	if err != nil {
		return err
	}

	// Increment the Block WAL sequence number
	vb.BlockToObjectWAL.WallNum.Add(1)

	return err
}

// walkBlockCheckpoint validates a serialized block checkpoint's header
// (magic + version) and calls fn once per decoded record, in on-disk order.
//
// Receiver-free and the single place the checkpoint wire format is parsed, so
// every caller — in-process load, and out-of-process readers that have only
// the bytes — decodes identically. Two copies of this loop drifting apart
// would make one caller silently wrong with no test noticing.
func walkBlockCheckpoint(raw []byte, version uint16, walMagic [4]byte, fn func(BlockLookup)) error {
	if len(raw) < blockCheckpointHeaderSize {
		return fmt.Errorf("checkpoint is %d bytes, shorter than the %d-byte header", len(raw), blockCheckpointHeaderSize)
	}

	if !bytes.Equal(raw[:4], walMagic[:]) {
		return fmt.Errorf("magic mismatch: got %q, want %q", raw[:4], walMagic[:])
	}

	if got := binary.BigEndian.Uint16(raw[4:6]); got != version {
		return fmt.Errorf("version mismatch: got %d, want %d", got, version)
	}

	// Reject a partial trailing record rather than reading up to it and
	// returning a short map: the records are fixed-width, so a remainder
	// means the bytes are truncated or not a checkpoint at all, and a
	// silently-short referenced set is worse than a hard error.
	dataSize := len(raw) - blockCheckpointHeaderSize
	if dataSize%blockWalChunkSize != 0 {
		return fmt.Errorf("checkpoint has %d trailing bytes (data section %d bytes is not a multiple of %d-byte records)",
			dataSize%blockWalChunkSize, dataSize, blockWalChunkSize)
	}

	for offset := blockCheckpointHeaderSize; offset+blockWalChunkSize <= len(raw); offset += blockWalChunkSize {
		block, err := decodeBlockWalChunk(raw[offset : offset+blockWalChunkSize])
		if err != nil {
			return fmt.Errorf("record at offset %d: %w", offset, err)
		}
		fn(block)
	}

	return nil
}

// ParseBlockCheckpointBytes decodes a block-to-object checkpoint into its
// block map, keyed by StartBlock, from the raw bytes alone.
//
// This is the read-only, no-side-effect way to inspect a volume's referenced
// chunk set. Constructing a VB to reach the same map is not equivalent: New()
// creates directories and starts the WAL syncer and chunk uploader, and the
// uploader writes to the backend — attaching a second writer to the volume
// being inspected. This function touches nothing.
//
// No master key is required: the block map is metadata and is written
// plaintext on encrypted volumes too (see blockToObjectWALMagic).
func ParseBlockCheckpointBytes(raw []byte, version uint16) (map[uint64]BlockLookup, error) {
	blocks := make(map[uint64]BlockLookup)
	if err := walkBlockCheckpoint(raw, version, blockToObjectWALMagic, func(block BlockLookup) {
		blocks[block.StartBlock] = block
	}); err != nil {
		return nil, err
	}
	return blocks, nil
}

// parseBlockCheckpoint deserialises a checkpoint binary into the block index.
// Caller must hold BlocksToObject.mu (write).
func (vb *VB) parseBlockCheckpoint(checkpoint []byte) error {
	// Rebuild refcounts from scratch alongside the map: zero-refcount GC
	// candidates from a prior process lifetime aren't derivable from the
	// loaded map (indistinguishable from a chunk never referenced), so
	// they're lost here. That only makes GC miss already-known garbage
	// across a restart; it never risks deleting something still live.
	if vb.GCEnabled {
		vb.gcRefcount = make(map[types.ChunkRef]uint64)
	}

	vb.logger().Debug("Loaded checkpoint", "checkpoint", checkpoint)

	// The on-disk format stays one record per physical block. Decode into a
	// flat map first, then recoalesce into runs -- otherwise every (re)open
	// of a large volume would revert straight back to one entry per block.
	flat := make(map[uint64]BlockLookup)

	// Track the highest chunk ObjectID and block SeqNum the map references so
	// both counters can be reconciled below. The flat decode is one record per
	// physical block, so block.SeqNum here is that block's own value.
	var maxObjectID, maxSeqNum uint64
	haveObject := false

	err := walkBlockCheckpoint(checkpoint, vb.Version, vb.BlockToObjectWAL.WALMagic, func(block BlockLookup) {
		flat[block.StartBlock] = block
		if !haveObject || block.ObjectID > maxObjectID {
			maxObjectID = block.ObjectID
			haveObject = true
		}
		maxSeqNum = max(maxSeqNum, block.SeqNum)
	})
	if err != nil {
		vb.logger().Error("Error reading checkpoint", "error", err)
		return err
	}

	vb.BlocksToObject.lookup.clear()
	for _, entry := range coalesceBlockLookup(flat, vb.blockStride()) {
		vb.BlocksToObject.lookup.set(entry)
	}

	// gcRefcount counts live blocks per chunk, tallied from the coalesced map.
	if vb.GCEnabled {
		vb.BlocksToObject.lookup.scan(func(entry BlockLookup) bool {
			vb.gcRefcount[entry.chunkRef()] += uint64(entry.NumBlocks)
			return true
		})
	}

	if vb.UseBlockStore && vb.BlockStore != nil {
		vb.BlocksToObject.lookup.scan(func(entry BlockLookup) bool {
			blocks := make([]uint64, entry.NumBlocks)
			seqNums := make([]uint64, entry.NumBlocks)
			for i := range blocks {
				blocks[i] = entry.StartBlock + uint64(i)
				seqNums[i] = entry.seqNumAt(i)
			}
			vb.BlockStore.setPersistedRangeRef(blocks, types.ChunkRef{Epoch: entry.ChunkEpoch, ID: entry.ObjectID}, entry.ObjectOffset, vb.blockStride(), seqNums)
			return true
		})
	}

	// Runtime drains persist chunks but not config.json ObjectNum, so a re-Open can
	// load a stale-low ObjectNum. Force it past every referenced chunk ID here so
	// createChunkFile cannot reuse a live ID and cause a durable AEAD tag failure.
	if haveObject {
		advanceAtomicTo(&vb.ObjectNum, maxObjectID+1)
	}

	// Reclaiming a consolidated WAL removes the file RecoverLocalWALs used to
	// raise SeqNum past a stale persisted state, and only encrypted volumes
	// persist a high-water reservation. Without this, an unencrypted volume
	// reopened after a crash reuses sequence numbers and classifyRun then
	// discards the new acknowledged writes as superseded.
	advanceAtomicTo(&vb.SeqNum, maxSeqNum)

	return nil
}

// advanceAtomicTo raises n to want, leaving it alone if it is already higher.
func advanceAtomicTo(n *atomic.Uint64, want uint64) {
	for {
		current := n.Load()
		if want <= current {
			return
		}
		if n.CompareAndSwap(current, want) {
			return
		}
	}
}

// numberedCheckpointHighWater reads the current WallNum's numbered
// checkpoint (the fallback read by LoadBlockStateCtx) and returns the
// highest chunk ObjectID it references. ok is false when no numbered
// checkpoint has been written yet for this volume.
func (vb *VB) numberedCheckpointHighWater(ctx context.Context) (highWater uint64, ok bool, err error) {
	data, err := vb.Backend.ReadCtx(ctx, types.FileTypeBlockCheckpoint, vb.BlockToObjectWAL.WallNum.Load(), 0, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, err
	}

	return vb.checkpointHighWater(data)
}

// checkpointHighWater returns the highest chunk ObjectID a serialised block
// checkpoint references. ok is false when it references none.
func (vb *VB) checkpointHighWater(data []byte) (highWater uint64, ok bool, err error) {
	haveObject := false
	walkErr := walkBlockCheckpoint(data, vb.Version, vb.BlockToObjectWAL.WALMagic, func(block BlockLookup) {
		if !haveObject || block.ObjectID > highWater {
			highWater = block.ObjectID
			haveObject = true
		}
	})
	if walkErr != nil {
		return 0, false, walkErr
	}
	return highWater, haveObject, nil
}

// primeGCFloor caches the GC floor from a numbered checkpoint the caller has
// already fetched, sparing ensureGCFloor a second read of the same object.
// Only ever called with bytes read from the backend: the local copy is not
// guaranteed to match it, and a floor below the backend checkpoint's would
// let GC delete a chunk that checkpoint depends on.
func (vb *VB) primeGCFloor(data []byte) {
	high, ok, err := vb.checkpointHighWater(data)
	if err != nil {
		// Leave it unprimed rather than cache a bad floor; ensureGCFloor
		// re-reads and reports the failure itself.
		return
	}
	floor := uint64(0)
	if ok {
		floor = high + 1
	}
	vb.gcFloor.Store(floor)
	vb.gcFloorReady.Store(true)
}

// ensureGCFloor lazily computes and caches the GC floor: one past the
// highest chunk ObjectID referenced by the current numbered checkpoint, so
// GC never deletes an object that checkpoint depends on if the live
// checkpoint becomes unreadable. Cached for the VB lifetime, and may already
// have been primed by LoadBlockStateCtx from the same object.
func (vb *VB) ensureGCFloor(ctx context.Context) uint64 {
	if vb.gcFloorReady.Load() {
		return vb.gcFloor.Load()
	}

	high, ok, err := vb.numberedCheckpointHighWater(ctx)
	if err != nil {
		vb.logger().Warn("chunk GC: failed to compute numbered-checkpoint floor, sweep skipped this round", "err", err)
		// Not cached, so the next sweep retries. ^uint64(0) fails every
		// "id >= floor" check this round instead of treating a transient
		// read failure as "nothing to protect".
		return ^uint64(0)
	}

	floor := uint64(0)
	if ok {
		floor = high + 1
	}
	vb.gcFloor.Store(floor)
	vb.gcFloorReady.Store(true)
	return floor
}

// chunkKeyPattern extracts the ObjectID from a chunk key of the form
// "{volumeName}/chunks/chunk.%08d.bin" (see types.GetFilePath), independent
// of volumeName's own content (volume names are operator-chosen and must
// not be assumed free of digits or path separators).
var chunkKeyPattern = regexp.MustCompile(`/chunks/chunk\.(\d+)\.bin$`)

// parseChunkObjectID extracts the ObjectID from a chunk object key, or
// returns ok=false for any key that isn't a chunk file (e.g. an unrelated
// key sharing a list prefix by coincidence).
func parseChunkObjectID(key string) (id uint64, ok bool) {
	m := chunkKeyPattern.FindStringSubmatch(key)
	if m == nil {
		return 0, false
	}
	id, err := strconv.ParseUint(m[1], 10, 64)
	if err != nil {
		return 0, false
	}
	return id, true
}

var qualifiedChunkKeyPattern = regexp.MustCompile(`/chunks/chunk\.(\d{20})\.(\d{20})\.bin$`)

func parseChunkRef(key string) (types.ChunkRef, bool) {
	if match := qualifiedChunkKeyPattern.FindStringSubmatch(key); match != nil {
		epoch, epochErr := strconv.ParseUint(match[1], 10, 64)
		id, idErr := strconv.ParseUint(match[2], 10, 64)
		return types.ChunkRef{Epoch: epoch, ID: id}, epoch != 0 && epochErr == nil && idErr == nil
	}
	id, ok := parseChunkObjectID(key)
	return types.ChunkRef{ID: id}, ok
}

// reconcileChunksOnce lists this volume's own chunks/ prefix once per VB
// lifetime and adds any untracked chunk object to gcRefcount at zero — a
// chunk unreferenced since before the last close is otherwise
// indistinguishable from one never minted, since parseBlockCheckpoint only
// rebuilds gcRefcount from the live map. Scoped to this volume's own
// prefix, unlike gcSnapshotPins's bucket-wide listing.
//
// Assumes gcRefcount's initial population runs once, before the first
// sweep; a later rebuild would wipe the zero-entries this adds.
func (vb *VB) reconcileChunksOnce(ctx context.Context) {
	if vb.gcReconciled.Load() {
		return
	}

	keys, err := vb.Backend.ListObjectsCtx(ctx, vb.VolumeName+"/chunks/")
	if err != nil {
		vb.logger().Warn("chunk GC: chunk-prefix reconcile failed, will retry next sweep", "err", err)
		return
	}

	vb.BlocksToObject.mu.Lock()
	for i, key := range keys {
		// A stopped GC leaves the reconcile to the next sweep;
		// the zero entries already added are kept.
		if i%4096 == 0 && ctx.Err() != nil {
			vb.BlocksToObject.mu.Unlock()
			return
		}
		ref, ok := parseChunkRef(key)
		if !ok || (ref.Epoch != 0 && ref.Epoch >= vb.LeaseEpoch) {
			continue
		}
		if _, tracked := vb.gcRefcount[ref]; !tracked {
			vb.gcRefcount[ref] = 0
		}
	}
	vb.BlocksToObject.mu.Unlock()

	vb.gcReconciled.Store(true)
}

// sweepChunks deletes superseded chunk objects: below the watermark captured
// here, at or above the numbered-checkpoint floor, with zero refcount. Call
// only after a successful SaveLiveCheckpointCtx — a crash between checkpoint
// save and sweep leaves garbage on disk (safe), never a dangling reference.
//
// It reports whether a delete could proceed: GC is on, no snapshot holds it
// off, and no newer holder or retained qualified chunk stopped it.
// Compaction runs only then.
func (vb *VB) sweepChunks(ctx context.Context) (deletable bool) {
	if !vb.GCEnabled {
		return false
	}
	pins, ok := vb.gcSnapshotPins(ctx)
	if ok && pins.own > 0 && !vb.GCSnapshotReclaim && vb.gcLatchedOff.CompareAndSwap(false, true) {
		vb.logger().Warn("chunk GC: disabled, an existing snapshot references this volume", "volume", vb.VolumeName)
	}
	if !ok || vb.gcLatchedOff.Load() {
		// Info rather than Debug: a latched volume logs nothing else, so it
		// would otherwise look exactly like a volume GC never visited.
		vb.logger().Info("chunk GC: sweep skipped, snapshot-safety check declined", "volume", vb.VolumeName)
		return false
	}

	vb.reconcileChunksOnce(ctx)

	// A format-2 volume has no numbered checkpoint to fall back to, so no
	// floor; its deletes wait out the deferral instead, below.
	var floor uint64
	if !vb.IsMapDelta() {
		floor = vb.ensureGCFloor(ctx)
	}
	// Captured once: any chunk minted after this point is excluded by the
	// "id < watermark" check below, so BlocksToObject.mu need not be held
	// across the delete calls that follow.
	watermark := vb.ObjectNum.Load()
	qualifiedWatermark := vb.chunkIDs.Load()
	if vb.LaunchChunkIDs != nil {
		qualifiedWatermark = vb.LaunchChunkIDs.Load()
	}

	vb.BlocksToObject.mu.Lock()
	var candidates []types.ChunkRef
	var liveBlocks uint64
	sparse, sparseBelow := 0, vb.chunkBlocks()/compactLiveDivisor
	chunks := len(vb.gcRefcount)
	scanned := 0
	for ref, refs := range vb.gcRefcount {
		// A stopped GC abandons the scan, so a detach waits for at most a
		// slice of it and no delete is issued.
		if scanned++; scanned%4096 == 0 && ctx.Err() != nil {
			vb.BlocksToObject.mu.Unlock()
			return false
		}
		liveBlocks += refs
		if refs != 0 {
			if refs < sparseBelow {
				sparse++
			}
			continue
		}
		if _, pinned := pins.chunks[ref]; pinned {
			continue
		}
		eligible := ref.Epoch == 0 && ref.ID >= floor && ref.ID < watermark
		if ref.Epoch != 0 && vb.mapChain.qualified.Load() {
			eligible = ref.Epoch < vb.LeaseEpoch || (ref.Epoch == vb.LeaseEpoch && ref.ID < qualifiedWatermark)
		}
		if eligible {
			candidates = append(candidates, ref)
		}
	}
	if vb.IsMapDelta() {
		candidates = vb.mapChunkCandidatesLocked(ctx, candidates)
	}
	vb.BlocksToObject.mu.Unlock()
	if ctx.Err() != nil {
		return false
	}
	limit := vb.gcDeleteLimit
	if limit <= 0 {
		limit = DefaultGCDeletesPerSweep
	}
	deferred := max(len(candidates)-limit, 0)
	candidates = candidates[:len(candidates)-deferred]

	if vb.IsMapDelta() && len(candidates) > 0 {
		if newer, err := vb.higherEpochHeadExists(ctx); err != nil || newer {
			vb.logger().Warn("chunk GC: sweep skipped, could not confirm no newer lease holder", "volume", vb.VolumeName, "newer", newer, "err", err)
			return false
		}
	}

	if len(candidates) > 0 && vb.mapChain.qualified.Load() {
		required, err := vb.mapHeadAuthorityRequired()
		if required || err != nil {
			// Live head authority cannot prove the absence of a snapshot.
			vb.logger().Warn("chunk GC: qualified Predastore chunks retained", "volume", vb.VolumeName)
			return false
		}
	}

	// Last check before anything is deleted, and deliberately here rather than
	// at the top of the sweep: the caller has already made this sweep's live
	// checkpoint durable, so any snapshot that froze an older map than that
	// checkpoint must have written its marker before this read. A snapshot
	// that froze the same or a newer map cannot reference these candidates at
	// all, since a chunk absent from the live map never returns to it.
	if vb.gcSnapshotMarkerMoved(ctx, pins.marker) {
		vb.logger().Info("chunk GC: sweep abandoned, another process snapshotted this volume",
			"volume", vb.VolumeName, "candidates", len(candidates))
		return false
	}

	swept := vb.deleteChunkObjects(ctx, candidates)

	// One line per sweep at Info, whatever the outcome. Reclaiming nothing is
	// the normal, healthy case and has to be as visible as reclaiming
	// something: at Debug it isn't, and a correctly-idle GC then reads
	// identically to a GC that never ran — which is the wrong property for the
	// component whose job is deleting data. At DefaultGCInterval this costs
	// twelve lines an hour per volume.
	vb.logger().Info("chunk GC: sweep complete",
		"volume", vb.VolumeName, "swept", swept, "candidates", len(candidates), "deferred", deferred, "pinned", len(pins.chunks), "floor", floor, "watermark", watermark,
		"chunks", chunks, "liveBlocks", liveBlocks, "sparse", sparse)
	return len(pins.chunks) == 0
}

// deleteChunkObjects issues DeleteObject calls across a bounded worker pool
// (the same UploadWorkers count the write path uses) and returns how many
// chunks were reclaimed (deleted or already gone). A delete that fails
// otherwise is left in gcRefcount and out of the swept count, so the next
// sweep retries it — under-collection (a leaked chunk) is preferred over
// losing track of a candidate. Stops handing out new deletes once ctx is
// done; deletes already in flight are allowed to finish.
func (vb *VB) deleteChunkObjects(ctx context.Context, ids []types.ChunkRef) (swept int) {
	if len(ids) == 0 {
		return 0
	}

	workers := vb.UploadWorkers
	if workers <= 0 {
		workers = DefaultUploadWorkers
	}
	if workers > len(ids) {
		workers = len(ids)
	}

	idChan := make(chan types.ChunkRef)
	var sweptCount atomic.Int64
	var wg sync.WaitGroup

	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for id := range idChan {
				var err error
				if id.Epoch == 0 {
					err = vb.Backend.DeleteCtx(ctx, types.FileTypeChunk, id.ID)
				} else {
					err = vb.Backend.DeleteChunkCtx(ctx, id)
				}
				if err != nil && !errors.Is(err, os.ErrNotExist) {
					vb.logger().Warn("chunk GC: delete failed, will retry next sweep", "objectID", id, "err", err)
					continue
				}
				vb.BlocksToObject.mu.Lock()
				delete(vb.gcRefcount, id)
				vb.BlocksToObject.mu.Unlock()
				sweptCount.Add(1)
			}
		}()
	}

feed:
	for _, id := range ids {
		select {
		case idChan <- id:
		case <-ctx.Done():
			break feed
		}
	}
	close(idChan)
	wg.Wait()

	return int(sweptCount.Load())
}

// runGCSweep drains this VB to the backend -- persisting a live checkpoint
// that already excludes zero-refcount chunks -- and, only if that succeeds,
// sweeps the chunks it left excluded. Sweeping without a preceding
// successful drain would risk deleting a chunk an already-durable
// checkpoint still references; see sweepChunks's doc comment.
func (vb *VB) runGCSweep(ctx context.Context) {
	if err := vb.DrainToBackendCtx(ctx); err != nil {
		vb.logger().Warn("chunk GC: drain before sweep failed, sweep skipped", "err", err)
		return
	}
	if !vb.sweepChunks(ctx) {
		return
	}
	start := time.Now()
	vb.logCompactPass(vb.compactPass(ctx), time.Since(start))
}

// LoadBlockState loads the previous blockstate from disk.
func (vb *VB) LoadBlockState() (err error) {
	return vb.LoadBlockStateCtx(context.Background())
}

// LoadBlockStateCtx is LoadBlockState with a caller-supplied context threaded
// through the checkpoint fetch.
func (vb *VB) LoadBlockStateCtx(ctx context.Context) (err error) {
	if vb.IsMapDelta() {
		return vb.loadMapChainCtx(ctx)
	}
	var checkpoint []byte

	// Step 1. Validate the local persistent disk contains the state
	filename := fmt.Sprintf("%s/%s", vb.BaseDir, types.GetFilePath(types.FileTypeBlockCheckpoint, vb.BlockToObjectWAL.WallNum.Load(), vb.GetVolume()))

	wallNum := vb.BlockToObjectWAL.WallNum.Load()
	_, err = os.Stat(filename)
	if err != nil {
		vb.logger().InfoContext(ctx, "No state found in local file, using backend state", "error", err)

		// Open the latest checkpoint from the backend
		checkpoint, err = vb.Backend.ReadCtx(ctx, types.FileTypeBlockCheckpoint, wallNum, 0, 0)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return fmt.Errorf("read block checkpoint %d: %w", wallNum, err)
		}

		// This is the same object, at the same WallNum, that the GC floor is
		// derived from. Cache it now rather than fetch it again on the sweep.
		vb.primeGCFloor(checkpoint)
	} else {
		checkpoint, err = os.ReadFile(filename)
		if err != nil {
			return err
		}
	}

	if IsMapFenceStub(checkpoint) {
		return vb.loadMapChainCtx(ctx)
	}

	vb.BlocksToObject.mu.Lock()
	defer vb.BlocksToObject.mu.Unlock()
	return vb.parseBlockCheckpoint(checkpoint)
}

// SaveLiveCheckpoint writes the current block map to a fixed S3 key so a concurrent
// process can read a crash-consistent checkpoint without stopping nbdkit. Unlike
// SaveBlockState, this does not write a local file and does not increment WallNum —
// the key is always overwritten in place.
func (vb *VB) SaveLiveCheckpoint() error {
	return vb.SaveLiveCheckpointCtx(context.Background())
}

// SaveLiveCheckpointCtx is SaveLiveCheckpoint with a caller-supplied context.
func (vb *VB) SaveLiveCheckpointCtx(ctx context.Context) (err error) {
	// Held across the check, the serialization and the write. Without it two
	// writers PUT the same key and an older snapshot can land last, leaving
	// the durable checkpoint behind the map with dirty already cleared.
	vb.checkpointMu.Lock()
	defer vb.checkpointMu.Unlock()

	if !vb.BlocksToObject.dirty.Load() {
		return nil
	}

	// Timed after the dirty check, so a no-op checkpoint is not counted and
	// the third phase of a drain is visible next to flush and consolidate.
	start := time.Now()
	defer func() {
		outcome := "success"
		if err != nil {
			outcome = "error"
		}
		recordWALOp(context.Background(), "checkpoint", vb.VolumeName, outcome, time.Since(start))
	}()

	// Serialize the map under the read lock, then release before doing I/O so
	// the lock is not held across network writes or retry sleeps.
	vb.BlocksToObject.mu.RLock()
	// Cleared here rather than after the write, and inside this critical
	// section rather than just before the PUT. An install takes this lock for
	// writing, so it is either before the snapshot and in it, or after the
	// clear and still marked; clearing any later wipes the flag of a mapping
	// this checkpoint does not carry, and reclaim then deletes its WAL.
	vb.BlocksToObject.dirty.Store(false)
	checkpoint := vb.BlockToObjectWALHeader()
	stride := vb.blockStride()
	vb.BlocksToObject.lookup.scan(func(block BlockLookup) bool {
		for _, single := range expandBlockLookup(block, stride) {
			checkpoint = append(checkpoint, vb.writeBlockWalChunk(&single)...)
		}
		return true
	})
	vb.BlocksToObject.mu.RUnlock()

	// Restored on every unsuccessful exit, including a context cancelled in
	// the backoff below. A statement at the end of the function would miss
	// that one, and leave an unpersisted map marked clean.
	saved := false
	defer func() {
		if !saved {
			vb.BlocksToObject.dirty.Store(true)
		}
	}()

	headers := []byte{}
	backoff := vb.checkpointBackoff()
	for attempt := range 3 {
		err = vb.Backend.WriteCtx(ctx, types.FileTypeBlockCheckpointLive, 0, &headers, &checkpoint)
		if err == nil {
			saved = true
			return nil
		}
		if attempt < 2 {
			slog.WarnContext(ctx, "SaveLiveCheckpoint: write failed, retrying",
				"attempt", attempt+1, "backoff", backoff, "err", err)
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return ctx.Err()
			}
			backoff *= 2
		}
	}
	return fmt.Errorf("SaveLiveCheckpoint: failed after retries: %w", err)
}

// LoadLiveCheckpoint reads the live checkpoint written by SaveLiveCheckpoint. If no
// live checkpoint exists yet, it falls back to LoadBlockState (numbered checkpoint).
func (vb *VB) LoadLiveCheckpoint() error {
	return vb.LoadLiveCheckpointCtx(context.Background())
}

// LoadLiveCheckpointCtx is LoadLiveCheckpoint with a caller-supplied context.
// It waits for a CreateSnapshot in progress, so a map loaded before that
// snapshot's marker cannot replace the map it is about to freeze.
func (vb *VB) LoadLiveCheckpointCtx(ctx context.Context) error {
	vb.snapshotMu.Lock()
	defer vb.snapshotMu.Unlock()
	return vb.loadLiveCheckpointCtx(ctx)
}

func (vb *VB) loadLiveCheckpointCtx(ctx context.Context) error {
	if vb.IsMapDelta() {
		return vb.loadMapChainCtx(ctx)
	}
	checkpoint, err := vb.Backend.ReadCtx(ctx, types.FileTypeBlockCheckpointLive, 0, 0, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return vb.LoadBlockStateCtx(ctx)
		}
		return fmt.Errorf("read live checkpoint: %w", err)
	}
	if IsMapFenceStub(checkpoint) {
		return vb.loadMapChainCtx(ctx)
	}
	vb.BlocksToObject.mu.Lock()
	defer vb.BlocksToObject.mu.Unlock()
	return vb.parseBlockCheckpoint(checkpoint)
}

// readWALFileForRecovery opens a WAL file read-only and returns all its blocks.
// Every format rejects an incomplete or invalid record with ErrIntegrity, so
// the caller decides what a file that ends inside a record means.
func (vb *VB) readWALFileForRecovery(filename string) ([]Block, uint64, error) {
	f, err := os.Open(filename)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to open WAL file for recovery: %w", err)
	}
	defer f.Close()

	// Validate header (magic + version + blocksize + timestamp = 18 bytes)
	headerSize := vb.WALHeaderSize()
	header := make([]byte, headerSize)
	if _, err := io.ReadFull(f, header); err != nil {
		// Confirm via Stat rather than trusting io.EOF/ErrUnexpectedEOF alone,
		// so a transient read error on a full-length file still falls through
		// to the generic (keep-for-retry) path below instead of being deleted.
		if info, statErr := f.Stat(); statErr == nil && info.Size() < int64(headerSize) {
			return nil, 0, fmt.Errorf("%w: %s: %w", ErrWALHeaderShort, filename, err)
		}
		return nil, 0, fmt.Errorf("failed to read WAL header: %w", err)
	}

	if err := vb.checkWALHeader(header, filename); err != nil {
		return nil, 0, err
	}

	return vb.readWALRecoveryRecords(f, filename)
}

// checkWALHeader rejects a WAL header whose magic, version or block size does
// not match this volume.
func (vb *VB) checkWALHeader(header []byte, filename string) error {
	if !bytes.Equal(header[:4], vb.WAL.WALMagic[:]) {
		if vb.EncryptionEnabled && bytes.Equal(header[:4], []byte{'V', 'B', 'W', 'L'}) {
			return fmt.Errorf("%w: WAL magic mismatch in %s (file=VBWL, runtime=VBWE)", ErrPreEncryptionFormat, filename)
		}
		return fmt.Errorf("WAL magic mismatch in %s: got %q, expected %q", filename, header[:4], vb.WAL.WALMagic[:])
	}
	if binary.BigEndian.Uint16(header[4:6]) != vb.Version {
		return fmt.Errorf("WAL version mismatch in %s", filename)
	}
	walBlockSize := binary.BigEndian.Uint32(header[6:10])
	if walBlockSize != vb.BlockSize {
		return fmt.Errorf("WAL blocksize mismatch in %s: WAL has %d, expected %d", filename, walBlockSize, vb.BlockSize)
	}
	return nil
}

// readWALRecoveryRecords reads records until a clean end of file. With a
// record read error it also returns the records before it, which all passed
// their check; with any other error it returns no record.
func (vb *VB) readWALRecoveryRecords(f io.Reader, filename string) ([]Block, uint64, error) {
	var blocks []Block
	var maxSeqNum uint64

	// Encrypted WAL records are 40+BlockSize (24-byte header + ciphertext +
	// 16-byte tag); unencrypted records are 28+BlockSize (24-byte header +
	// CRC32 + plaintext). Both sizes are fixed, so a torn tail is ErrUnexpectedEOF.
	if vb.EncryptionEnabled {
		recordSize := 40 + int(vb.BlockSize)
		record := make([]byte, recordSize)
		var aad [AADLen]byte
		initAAD(&aad, vb.volumeNameHash)
		for {
			if _, err := io.ReadFull(f, record); err != nil {
				if err == io.EOF {
					break
				}
				return blocks, maxSeqNum, fmt.Errorf("readWALFileForRecovery: %s: %w: read record: %w", filename, ErrIntegrity, err)
			}

			seqNum := binary.BigEndian.Uint64(record[0:8])
			blockNum := binary.BigEndian.Uint64(record[8:16])
			blockLen := binary.BigEndian.Uint64(record[16:24])

			nonce := makeNonce(seqNum, vb.VolumeUUID, DomainWAL)
			updateAAD(&aad, blockNum, seqNum)
			plain, err := vb.aead.Open(nil, nonce[:], record[24:], aad[:])
			if err != nil {
				// AEAD failure on a fully-read record is tamper, not
				// tear. Surface as ErrIntegrity so RecoverLocalWALs
				// keeps the file (no silent truncation of recovery).
				vb.logger().Error("WAL recovery: aead.Open failed", "file", filename, "block", blockNum, "seqNum", seqNum, "valid_records_so_far", len(blocks))
				return nil, 0, fmt.Errorf("readWALFileForRecovery: %w: WAL record block %d seqNum %d in %s: %w", ErrIntegrity, blockNum, seqNum, filename, err)
			}

			blocks = append(blocks, Block{
				SeqNum: seqNum,
				Block:  blockNum,
				Len:    blockLen,
				Data:   plain,
			})

			maxSeqNum = max(maxSeqNum, seqNum)
		}
		return blocks, maxSeqNum, nil
	}

	recordSize := 28 + int(vb.BlockSize)
	for {
		record := make([]byte, recordSize)
		if _, err := io.ReadFull(f, record); err != nil {
			if err != io.EOF {
				return blocks, maxSeqNum, fmt.Errorf("readWALFileForRecovery: %s: %w: read record: %w", filename, ErrIntegrity, err)
			}
			break
		}

		// Validate CRC32 checksum
		checksum := binary.BigEndian.Uint32(record[24:28])
		checksumValidated := crc32.ChecksumIEEE(record[:24])
		checksumValidated = crc32.Update(checksumValidated, crc32.IEEETable, record[28:])

		if checksumValidated != checksum {
			return nil, 0, fmt.Errorf("readWALFileForRecovery: %s: %w: WAL checksum mismatch on block %d", filename, ErrIntegrity, binary.BigEndian.Uint64(record[8:16]))
		}

		seqNum := binary.BigEndian.Uint64(record[:8])

		blocks = append(blocks, Block{
			SeqNum: seqNum,
			Block:  binary.BigEndian.Uint64(record[8:16]),
			Len:    binary.BigEndian.Uint64(record[16:24]),
			Data:   append([]byte{}, record[28:]...),
		})

		maxSeqNum = max(maxSeqNum, seqNum)
	}

	return blocks, maxSeqNum, nil
}

// walFileNumber returns the generation number in a chunk WAL file name,
// which is wal.<number>.bin or wal.<number>.shard_<nn>.bin.
func walFileNumber(name string) (uint64, bool) {
	parts := strings.Split(name, ".")
	if len(parts) < 3 || parts[0] != "wal" {
		return 0, false
	}
	n, err := strconv.ParseUint(parts[1], 10, 64)
	return n, err == nil
}

// cutPartialWALTail truncates a WAL file that holds wholeRecords records and
// then a part of one, to its last record boundary. The cut is not synced: a
// lost cut leaves the same partial record for the next recovery.
func (vb *VB) cutPartialWALTail(filename string, wholeRecords int) error {
	f, err := os.OpenFile(filename, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("open WAL file to cut its partial record: %w", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat WAL file to cut its partial record: %w", err)
	}
	recordSize := int64(28) + int64(vb.BlockSize)
	if vb.EncryptionEnabled {
		recordSize = int64(40) + int64(vb.BlockSize)
	}
	boundary := int64(vb.WALHeaderSize()) + int64(wholeRecords)*recordSize
	tail := info.Size() - boundary
	// Any other length means the file is not the one recovery read.
	if tail <= 0 || tail >= recordSize {
		return fmt.Errorf("WAL file is %d bytes, not %d records and a partial record", info.Size(), wholeRecords)
	}
	attrs := []any{"volume", vb.VolumeName, "file", filepath.Base(filename), "record", wholeRecords, "bytes_cut", tail, "record_size", recordSize}
	if tail >= 8 {
		var seq [8]byte
		if _, err := f.ReadAt(seq[:], boundary); err != nil {
			return fmt.Errorf("read partial WAL record: %w", err)
		}
		attrs = append(attrs, "seq", binary.BigEndian.Uint64(seq[:]))
	}
	vb.logger().Warn("WAL recovery: cutting a partial record at the end of the newest WAL file", attrs...)
	if err := f.Truncate(boundary); err != nil {
		return fmt.Errorf("cut partial WAL record: %w", err)
	}
	return nil
}

// RecoverLocalWALs scans for orphaned WAL files left behind by a crash and replays
// valid blocks into S3 chunks via createChunkFile. This must be called between
// LoadBlockState() and OpenWAL() during boot to prevent data loss.
func (vb *VB) RecoverLocalWALs() error {
	return vb.recoverLocalWALs(vb.readWALFileForRecovery, false)
}

// RecoverLocalWALsCutTornTail is RecoverLocalWALs for a caller that holds the
// volume lock and has claimed the map. It also cuts a partial last record
// from the newest WAL generation, which a killed append leaves.
func (vb *VB) RecoverLocalWALsCutTornTail() error {
	return vb.recoverLocalWALs(vb.readWALFileForRecovery, true)
}

// tornWAL is a WAL file that ends inside a record, with the count of whole
// records before it and the error its read returned.
type tornWAL struct {
	name    string
	records int
	err     error
}

func (vb *VB) recoverLocalWALs(readWAL func(string) ([]Block, uint64, error), cutTornTail bool) (err error) {
	start := time.Now()
	defer func() {
		outcome := "success"
		if err != nil {
			outcome = "error"
		}
		recordWALOp(context.Background(), "replay", vb.VolumeName, outcome, time.Since(start))
	}()

	walDir := filepath.Join(vb.WAL.BaseDir, vb.GetVolume(), "wal", "chunks")

	entries, err := os.ReadDir(walDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("failed to read WAL directory: %w", err)
	}

	if len(entries) == 0 {
		return nil
	}

	// Collect WAL filenames and sort ascending
	var walFiles []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		walFiles = append(walFiles, entry.Name())
	}

	if len(walFiles) == 0 {
		return nil
	}

	sort.Strings(walFiles)

	// Only the newest generation can end in a record that a killed append
	// left partial. A stub shorter than the header is not a generation, and
	// a file that cannot be sized makes this recovery strict.
	var newest uint64
	for _, fname := range walFiles {
		n, ok := walFileNumber(fname)
		if !cutTornTail || !ok {
			continue
		}
		info, statErr := os.Stat(filepath.Join(walDir, fname))
		if statErr != nil {
			cutTornTail = false
		} else if info.Size() >= int64(vb.WALHeaderSize()) {
			newest = max(newest, n)
		}
	}
	var torn []tornWAL

	vb.logger().Info("WAL recovery: found orphaned WAL files", "count", len(walFiles))

	// Read all valid blocks from all WAL files
	var allBlocks []Block
	var maxSeqNum uint64
	var successFiles []string // only delete files we successfully read

	for _, fname := range walFiles {
		fullPath := filepath.Join(walDir, fname)
		blocks, fileMaxSeq, err := readWAL(fullPath)
		// An end of file inside a record shows that every record before it
		// passed its check. The cut waits until every file has been read.
		if n, ok := walFileNumber(fname); cutTornTail && ok && n == newest && errors.Is(err, ErrIntegrity) && errors.Is(err, io.ErrUnexpectedEOF) {
			torn = append(torn, tornWAL{name: fname, records: len(blocks), err: err})
			err = nil
		}
		if err != nil {
			// An integrity failure on a recovered WAL is fail-closed: the
			// tampered or torn file may hold the only durable copy of writes
			// that never made it to a chunk, and silently skipping it would
			// surface as data loss. Abort so the caller can refuse to bring
			// the volume up; the file stays on disk for forensics + retry.
			if errors.Is(err, ErrIntegrity) {
				return fmt.Errorf("WAL recovery: integrity failure in %s: %w", fname, err)
			}
			// A short-header stub (torn create) holds no recoverable
			// records by definition. Deleting it here is what stops it
			// wedging OpenWAL's refuse-a-nonempty-file guard forever.
			if errors.Is(err, ErrWALHeaderShort) {
				vb.logger().Warn("WAL recovery: removing short-header stub WAL file", "file", fname, "error", err)
				if rmErr := os.Remove(fullPath); rmErr != nil {
					vb.logger().Warn("WAL recovery: failed to remove short-header WAL file", "file", fname, "error", rmErr)
				}
				continue
			}
			return fmt.Errorf("WAL recovery: cannot read %s: %w", fname, err)
		}
		successFiles = append(successFiles, fname)
		allBlocks = append(allBlocks, blocks...)
		maxSeqNum = max(maxSeqNum, fileMaxSeq)
	}

	for _, t := range torn {
		if cutErr := vb.cutPartialWALTail(filepath.Join(walDir, t.name), t.records); cutErr != nil {
			return fmt.Errorf("WAL recovery: integrity failure in %s: %w", t.name, errors.Join(t.err, cutErr))
		}
	}

	if len(allBlocks) == 0 {
		vb.logger().Info("WAL recovery: no valid blocks found in orphaned WAL files, cleaning up")
		for _, fname := range successFiles {
			if err := os.Remove(filepath.Join(walDir, fname)); err != nil {
				vb.logger().Warn("failed to remove orphaned WAL file", "file", fname, "error", err)
			}
		}
		return nil
	}

	// Deduplicate: highest SeqNum wins per block number
	blocksMap := make(BlocksMapOptimised, len(allBlocks))
	for index, block := range allBlocks {
		if existing, ok := blocksMap[block.Block]; !ok || existing.SeqNum < block.SeqNum {
			blocksMap[block.Block] = BlockOptimised{
				SeqNum: block.SeqNum,
				Index:  index,
			}
		}
	}

	// Sort by block number and buffer into 4MB chunks
	sortedBlocks := make([]*Block, 0, len(blocksMap))
	for _, opt := range blocksMap {
		sortedBlocks = append(sortedBlocks, &allBlocks[opt.Index])
	}
	sort.Slice(sortedBlocks, func(i, j int) bool { return sortedBlocks[i].Block < sortedBlocks[j].Block })

	vb.logger().Info("WAL recovery: replaying blocks", "unique_blocks", len(sortedBlocks))

	// Reconcile ObjectNum past every chunk the loaded map already references
	// before replay allocates new chunk IDs. createChunkFile hands out IDs via
	// ObjectNum.Add, so a stale-low ObjectNum here would let a replayed chunk
	// reuse a live chunk ID and overwrite it, corrupting reads with a durable
	// AEAD tag failure. Mirrors the SeqNum -> maxSeqNum reconcile below.
	vb.BlocksToObject.mu.RLock()
	var maxObjectID uint64
	haveObject := false
	vb.BlocksToObject.lookup.scan(func(lookup BlockLookup) bool {
		if !haveObject || lookup.ObjectID > maxObjectID {
			maxObjectID = lookup.ObjectID
			haveObject = true
		}
		return true
	})
	vb.BlocksToObject.mu.RUnlock()
	if haveObject {
		next := maxObjectID + 1
		for {
			current := vb.ObjectNum.Load()
			if next <= current {
				break
			}
			if vb.ObjectNum.CompareAndSwap(current, next) {
				break
			}
		}
	}

	chunkBuffer := make([]byte, 0, vb.ObjBlockSize)
	matchedBlocks := make([]Block, 0)

	for _, block := range sortedBlocks {
		chunkBuffer = append(chunkBuffer, block.Data...)
		matchedBlocks = append(matchedBlocks, Block{
			SeqNum: block.SeqNum,
			Block:  block.Block,
		})

		if len(chunkBuffer) >= int(vb.ObjBlockSize) {
			if err := vb.createChunkFile(context.Background(), 0, &chunkBuffer, &matchedBlocks); err != nil {
				return fmt.Errorf("WAL recovery: failed to create chunk file: %w", err)
			}
			chunkBuffer = chunkBuffer[:0]
			matchedBlocks = make([]Block, 0)
		}
	}

	if len(chunkBuffer) > 0 {
		if err := vb.createChunkFile(context.Background(), 0, &chunkBuffer, &matchedBlocks); err != nil {
			return fmt.Errorf("WAL recovery: failed to create chunk file: %w", err)
		}
	}

	// Sync BlockStore from BlocksToObject: createChunkFile's
	// MarkPersistedRange doesn't apply during recovery (blocks aren't in
	// Pending state), so install each coalesced run directly via
	// SetPersistedRange. Idempotent; newer Hot/Pending entries still take
	// precedence in ReadEntry.
	if vb.UseBlockStore && vb.BlockStore != nil {
		vb.BlocksToObject.mu.RLock()
		stride := vb.blockStride()
		vb.BlocksToObject.lookup.scan(func(lookup BlockLookup) bool {
			blocks := make([]uint64, lookup.NumBlocks)
			seqNums := make([]uint64, lookup.NumBlocks)
			for i := range blocks {
				blocks[i] = lookup.StartBlock + uint64(i)
				seqNums[i] = lookup.seqNumAt(i)
			}
			vb.BlockStore.setPersistedRangeRef(blocks, types.ChunkRef{Epoch: lookup.ChunkEpoch, ID: lookup.ObjectID}, lookup.ObjectOffset, stride, seqNums)
			return true
		})
		vb.BlocksToObject.mu.RUnlock()
	}

	// Advance SeqNum if recovered blocks have higher values
	for {
		current := vb.SeqNum.Load()
		if maxSeqNum <= current {
			break
		}
		if vb.SeqNum.CompareAndSwap(current, maxSeqNum) {
			break
		}
	}

	// Persist recovered state
	if err := vb.SaveState(); err != nil {
		return fmt.Errorf("WAL recovery: failed to save state: %w", err)
	}
	// A format-2 volume's commit is its only map, so its failure keeps the
	// replayed WAL: nothing else names these blocks.
	if vb.IsMapDelta() {
		if err := vb.persistMapCtx(context.Background()); err != nil {
			return fmt.Errorf("WAL recovery: failed to commit map: %w", err)
		}
		for _, fname := range successFiles {
			if err := os.Remove(filepath.Join(walDir, fname)); err != nil {
				vb.logger().Warn("WAL recovery: failed to remove WAL file", "file", fname, "error", err)
			}
		}
		vb.logger().Info("WAL recovery: complete", "recovered_blocks", len(sortedBlocks))
		return nil
	}
	if err := vb.SaveBlockState(); err != nil {
		return fmt.Errorf("WAL recovery: failed to save block state: %w", err)
	}

	// Chunk uploads no longer refresh the live checkpoint per-chunk (that was
	// a parallel-upload hazard, see createChunkFile). Refresh it once here so
	// it reflects the just-recovered blocks: a subsequent Open always prefers
	// the live checkpoint over the numbered one just saved above, and the
	// recovered WAL files are removed below, so a stale live checkpoint here
	// would silently lose this recovery's blocks on a second crash.
	// A retry can load a numbered checkpoint that already names these blocks,
	// leaving the map clean and the live checkpoint stale; write it anyway.
	vb.BlocksToObject.dirty.Store(true)
	if err := vb.SaveLiveCheckpoint(); err != nil {
		return fmt.Errorf("WAL recovery: failed to save live checkpoint: %w", err)
	}

	// Remove only successfully-read WAL files (keep failed ones for retry)
	for _, fname := range successFiles {
		if err := os.Remove(filepath.Join(walDir, fname)); err != nil {
			vb.logger().Warn("WAL recovery: failed to remove WAL file", "file", fname, "error", err)
		}
	}

	vb.logger().Info("WAL recovery: complete", "recovered_blocks", len(sortedBlocks))

	return nil
}

// noStreamPosition marks "no read has happened yet", so the first read of a
// volume is not mistaken for the continuation of a stream.
const noStreamPosition = ^uint64(0)

// readAheadBlocks caps how far a sequential fetch is widened past what was
// asked for: 256 blocks is 1 MiB at the default block size, which turns a
// 64 KiB stream into one round trip per sixteen requests. The chunk bounds it
// too, so the widest possible fetch is one whole chunk.
const readAheadBlocks = 256

// streamRequest is the guest request a backend fetch is serving, carried down
// to where the coalesced runs are known.
type streamRequest struct {
	block         uint64
	blockRequests uint64
}

// readAheadStreams is how many interleaved streams the tracker follows, so a
// random reader beside a sequential one does not erase the stream's position.
const readAheadStreams = 4

// readAheadTracker follows where each of a few readers has got to, so that a
// request starting exactly where an earlier one ended can be recognised as
// continuing that stream, and which of those requests are still being served.
type readAheadTracker struct {
	mu sync.Mutex

	streams [readAheadStreams]readAheadStream
	tick    uint64
	// streaming counts requests being served that continued a stream.
	streaming int
}

// readAheadStream is one followed stream: where it goes next, and how many
// requests that set that position are still being served.
type readAheadStream struct {
	next      uint64
	serving   int
	gen       uint64
	used      uint64
	continued bool
}

// readAheadTicket is what end needs to undo begin; a negative slot names none.
type readAheadTicket struct {
	slot      int
	gen       uint64
	continued bool
}

// begin records a request for blockRequests blocks from block. It widens only a
// request continuing the latest position or one already continued, while its
// predecessor and every other continuing request are done. end must follow.
func (t *readAheadTracker) begin(block, blockRequests uint64, limit int, create bool) (widen bool, ticket readAheadTicket) {
	t.mu.Lock()
	defer t.mu.Unlock()

	slot := -1
	for i := range t.streams {
		if t.streams[i].next == block {
			slot = i
			break
		}
	}
	continued := slot >= 0
	// A request that read no backend only advances a stream it continues, so
	// cache hits never push a stream out.
	if !continued && !create {
		return false, readAheadTicket{slot: -1}
	}
	latest := t.tick
	t.tick++
	if continued {
		st := &t.streams[slot]
		widen = limit > 0 && t.streaming == 0 && st.serving == 0 && (st.continued || st.used == latest)
		st.continued = true
		t.streaming++
	} else {
		slot = t.oldest()
		t.streams[slot] = readAheadStream{gen: t.tick}
	}
	st := &t.streams[slot]
	st.next = block + blockRequests
	st.serving++
	st.used = t.tick
	return widen, readAheadTicket{slot: slot, gen: st.gen, continued: continued}
}

// oldest picks the slot to reuse: the least recently used, preferring one with
// no request being served.
func (t *readAheadTracker) oldest() int {
	pick := 0
	for i := 1; i < len(t.streams); i++ {
		s, p := t.streams[i], t.streams[pick]
		if (s.serving == 0) != (p.serving == 0) {
			if s.serving == 0 {
				pick = i
			}
			continue
		}
		if s.used < p.used {
			pick = i
		}
	}
	return pick
}

// end marks a request begun with ticket as served.
func (t *readAheadTracker) end(ticket readAheadTicket) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if ticket.continued {
		t.streaming--
	}
	if ticket.slot < 0 {
		return
	}
	if st := &t.streams[ticket.slot]; st.gen == ticket.gen && st.serving > 0 {
		st.serving--
	}
}

// reset forgets every stream.
func (t *readAheadTracker) reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.streams {
		t.streams[i] = readAheadStream{next: noStreamPosition}
	}
}

// planReadAhead records a request, which may start a stream only if it makes a
// backend read, and returns the blocks its final run may carry with it and their
// SeqNums. The caller passes ticket to vb.readAhead.end once the request is served.
func (vb *VB) planReadAhead(block, blockRequests uint64, runs []ConsecutiveBlock, backendRead bool) (extra int, seqNums []uint64, ticket readAheadTicket) {
	// Never prefetch more than the cache can hold: blocks fetched only to be
	// evicted before the request that wanted them are read, decrypted and
	// thrown away. Volumes opened with a small cache get a small readahead.
	limit := min(readAheadBlocks, vb.Cache.Config.Size)

	// Served entirely from cache. The position still has to advance, or the
	// next request looks like the start of a new stream.
	if len(runs) == 0 {
		limit = 0
	}

	// Readahead exists to fill the gap a reader leaves while it waits. A stream
	// with another request already being served is covering that gap itself,
	// and prefetching under it only duplicates traffic it has in flight.
	widen, ticket := vb.readAhead.begin(block, blockRequests, limit, backendRead)
	if !widen {
		return 0, nil, ticket
	}

	extra, seqNums = vb.extendRunForReadahead(runs[len(runs)-1], limit)
	return extra, seqNums, ticket
}

// extendRunForReadahead grows a run forward through the same chunk, returning
// the trailing blocks that could be fetched in the same round trip and their
// SeqNums. It stops at the first block that is unmapped, lands in a different
// chunk, or is not contiguous within this one — a discontinuity means another
// round trip, which is what readahead exists to avoid.
func (vb *VB) extendRunForReadahead(cb ConsecutiveBlock, limit int) (extra int, seqNums []uint64) {
	stride := vb.blockStride()
	nextBlock := cb.StartBlock + uint64(cb.NumBlocks)
	nextOffset := cb.ObjectOffset + uint32(cb.NumBlocks)*stride

	for extra < limit {
		ref, objectOffset, seqNum, err := vb.lookupChunk(nextBlock)
		if err != nil || ref.ID != cb.ObjectID || ref.Epoch != cb.ChunkEpoch || objectOffset != nextOffset {
			break
		}
		seqNums = append(seqNums, seqNum)
		extra++
		nextBlock++
		nextOffset += stride
	}
	return extra, seqNums
}

// readRun fetches one coalesced run into dst, optionally widened by extra
// trailing blocks which are cached rather than returned. dst must be exactly
// cb.NumBlocks blocks long.
func (vb *VB) readRun(ctx context.Context, cb ConsecutiveBlock, extra int, extraSeqNums []uint64, dst []byte) error {
	fetchBlocks := int(cb.NumBlocks) + extra
	length := safecast.IntToUint32(fetchBlocks) * vb.blockStride()

	ref := types.ChunkRef{Epoch: cb.ChunkEpoch, ID: cb.ObjectID}
	if err := vb.checkChunkMagic(vb.VolumeName, ref, func(off, l uint32) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return vb.readChunkHeader(ctx, vb.VolumeName, ref, off, l)
	}); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// Without readahead the plaintext lands straight in the caller's buffer;
	// with it, the widened run needs somewhere to put the blocks the caller
	// did not ask for.
	plain := dst
	if extra > 0 {
		plain = make([]byte, fetchBlocks*int(vb.BlockSize))
	}

	wide := cb
	if vb.EncryptionEnabled {
		wide.NumBlocks = safecast.IntToUint16(fetchBlocks)
		if extra > 0 {
			wide.SeqNums = append(slices.Clone(cb.SeqNums), extraSeqNums...)
		}
	}
	if err := vb.readChunkVerified(ctx, vb.VolumeName, ref, cb.ObjectOffset, length, func(blockData []byte) error {
		if vb.EncryptionEnabled {
			return vb.openChunkRun(blockData, wide, vb.VolumeUUID, vb.volumeNameHash, plain)
		}
		// openChunkRun length-checks the encrypted path; the cleartext path
		// must not be weaker. A short body here would leave the tail of dst
		// zero-filled and then get cached as valid.
		if len(blockData) != int(length) {
			return fmt.Errorf("%w: chunk %d offset %d run %d: got %d bytes, expected %d",
				types.ErrShortRead, cb.ObjectID, cb.ObjectOffset, fetchBlocks, len(blockData), length)
		}
		copy(plain, blockData)
		return nil
	}); err != nil {
		return err
	}

	if extra == 0 {
		return nil
	}

	blockSize := int(vb.BlockSize)
	copy(dst, plain[:int(cb.NumBlocks)*blockSize])

	// Keyed by the SeqNum the block map held when the run was planned, so a
	// block rewritten since this fetch simply misses rather than serving stale
	// plaintext.
	for k := range extra {
		block := int(cb.NumBlocks) + k
		vb.Cache.put(cb.StartBlock+safecast.IntToUint64(block), extraSeqNums[k], plain[block*blockSize:(block+1)*blockSize])
	}
	return nil
}

// requestFetchWorkers caps the fetchers, the caller included, that a sole
// fragmented block-store read uses at once.
const requestFetchWorkers = 8

// readRunAt is readRun on the slice of data that cb covers.
func (vb *VB) readRunAt(ctx context.Context, cb ConsecutiveBlock, extra int, extraSeqNums []uint64, data []byte) error {
	start := cb.BlockPosition * uint64(vb.BlockSize)
	end := start + uint64(cb.NumBlocks)*uint64(vb.BlockSize)
	return vb.readRun(ctx, cb, extra, extraSeqNums, data[start:end])
}

// fetchRun logs and reads one block-store run into its slice of data.
func (vb *VB) fetchRun(ctx context.Context, cb ConsecutiveBlock, extra int, extraSeqNums []uint64, data []byte) error {
	vb.logger().DebugContext(ctx, "[READ] READING CONSECUTIVE BLOCK:", "startBlock", cb.StartBlock, "numBlocks", cb.NumBlocks)
	return vb.readRunAt(ctx, cb, extra, extraSeqNums, data)
}

// fetchRuns reads every run into its own slice of data. A widened final run
// publishes its readahead to the cache itself, so it is read only after the
// others succeed.
func (vb *VB) fetchRuns(ctx context.Context, runs ConsecutiveBlocks, data []byte, extra int, extraSeqNums []uint64) error {
	if len(runs) == 0 {
		return nil
	}
	plain := runs
	if extra > 0 {
		plain = runs[:len(runs)-1]
	}
	if err := vb.fetchRunsBounded(ctx, plain, data); err != nil {
		return err
	}
	if extra > 0 {
		return vb.fetchRun(ctx, runs[len(runs)-1], extra, extraSeqNums, data)
	}
	return nil
}

// fetchRunsBounded reads runs in order on the caller. A sole read also gets up
// to requestFetchWorkers-1 extra workers, which stop taking runs once another
// read arrives. It returns after every worker stops, with the first failure.
func (vb *VB) fetchRunsBounded(ctx context.Context, runs ConsecutiveBlocks, data []byte) error {
	if len(runs) < 2 || vb.readsInFlight.Load() != 1 {
		for _, cb := range runs {
			if err := vb.fetchRun(ctx, cb, 0, nil, data); err != nil {
				return err
			}
		}
		return nil
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		next     atomic.Int64
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	fail := func(err error) {
		mu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		}
		mu.Unlock()
	}

	fetch := func(extra bool) {
		for {
			if extra && vb.readsInFlight.Load() > 1 {
				return
			}
			i := int(next.Add(1) - 1)
			if i >= len(runs) {
				return
			}
			if err := runCtx.Err(); err != nil {
				fail(err)
				return
			}
			if err := vb.fetchRun(runCtx, runs[i], 0, nil, data); err != nil {
				fail(err)
				return
			}
		}
	}
	// The caller owns the first run; extra workers claim from the second on.
	next.Store(1)
	for range min(len(runs), requestFetchWorkers) - 1 {
		wg.Go(func() { fetch(true) })
	}
	if err := vb.fetchRun(runCtx, runs[0], 0, nil, data); err != nil {
		fail(err)
	} else {
		fetch(false)
	}
	wg.Wait()

	return firstErr
}

// checkChunkMagic preflights the first 4 bytes of a chunk file before the
// body decrypt path runs, so a pre-encryption volume opened under
// EncryptionEnabled=true fails with a dedicated, actionable
// ErrPreEncryptionFormat instead of a generic ErrIntegrity from aead.Open on
// every read. The result is memoised in vb.chunkMagicChecked: hot read paths
// (coalesced consecutive runs) hit one extra 4-byte backend Read per chunk
// per process lifetime, not per run.
//
// volumeName parameterises the cache key so snapshot-clone reads of the
// source volume's chunks (fetchBaseBlocksFromBackend, ReadFrom path) don't
// collide with the local volume's entries. read is a function so the caller
// can pass the right backend method — Backend.Read for self, Backend.ReadFrom
// for source-volume reads.
func (vb *VB) checkChunkMagic(volumeName string, ref types.ChunkRef, read func(offset, length uint32) ([]byte, error)) error {
	if !vb.EncryptionEnabled {
		return nil
	}
	key := struct {
		volume string
		ref    types.ChunkRef
	}{volumeName, ref}
	objectID := ref.ID
	if _, ok := vb.chunkMagicChecked.Load(key); ok {
		return nil
	}
	header, err := read(0, 4)
	if err != nil {
		return fmt.Errorf("chunk magic preflight: read object %d: %w", objectID, err)
	}
	if len(header) < 4 {
		return fmt.Errorf("chunk magic preflight: short header on object %d (got %d bytes)", objectID, len(header))
	}
	preEncrypted := [4]byte{'V', 'B', 'C', 'H'}
	encrypted := [4]byte{'V', 'B', 'C', 'E'}
	if bytes.Equal(header[:4], preEncrypted[:]) {
		return fmt.Errorf("%w (volume=%q objectID=%d)", ErrPreEncryptionFormat, volumeName, objectID)
	}
	if !bytes.Equal(header[:4], encrypted[:]) {
		return fmt.Errorf("chunk magic preflight: object %d in volume %q has unknown magic %q", objectID, volumeName, header[:4])
	}
	vb.chunkMagicChecked.Store(key, struct{}{})
	return nil
}

// openChunkRun decrypts a coalesced run of N chunk blocks read from the
// backend at stride BlockSize+16. Each block's nonce is reconstructed from
// (cb.SeqNums[k], volumeUUID, DomainChunk) and AAD from (volumeNameHash,
// cb.StartBlock+k, cb.SeqNums[k]). On any AEAD-open failure we wrap
// ErrIntegrity and refuse to populate dst — fail-closed: a partial decrypt
// would let an attacker corrupt one block while leaving the rest readable.
// The dst slice must have length cb.NumBlocks*BlockSize; ciphertext must
// have length cb.NumBlocks*(BlockSize+16).
//
// volumeUUID + volumeNameHash are passed explicitly (not read off vb) so
// snapshot-clone reads can decrypt source-volume chunks under the source's
// identity, not the clone's.
func (vb *VB) openChunkRun(ciphertext []byte, cb ConsecutiveBlock, volumeUUID [4]byte, volumeNameHash [32]byte, dst []byte) error {
	bs := int(vb.BlockSize)
	sealedStride := bs + 16
	expected := int(cb.NumBlocks) * sealedStride
	if len(ciphertext) != expected {
		return fmt.Errorf("openChunkRun: short ciphertext for object %d offset %d run %d: got %d bytes, expected %d", cb.ObjectID, cb.ObjectOffset, cb.NumBlocks, len(ciphertext), expected)
	}
	if len(dst) != int(cb.NumBlocks)*bs {
		return fmt.Errorf("openChunkRun: dst length %d does not match run plaintext size %d", len(dst), int(cb.NumBlocks)*bs)
	}
	if len(cb.SeqNums) != int(cb.NumBlocks) {
		return fmt.Errorf("openChunkRun: SeqNums length %d does not match NumBlocks %d", len(cb.SeqNums), cb.NumBlocks)
	}
	var aad [AADLen]byte
	initAAD(&aad, volumeNameHash)
	for k := 0; k < int(cb.NumBlocks); k++ {
		seqNum := cb.SeqNums[k]
		blockNum := cb.StartBlock + uint64(k)
		nonce := makeNonce(seqNum, volumeUUID, DomainChunk)
		updateAAD(&aad, blockNum, seqNum)
		sealedStart := k * sealedStride
		sealedEnd := sealedStart + sealedStride
		dstStart := k * bs
		dstEnd := dstStart + bs
		if _, err := vb.aead.Open(dst[dstStart:dstStart:dstEnd], nonce[:], ciphertext[sealedStart:sealedEnd], aad[:]); err != nil {
			return fmt.Errorf("%w: chunk %d block %d (seqNum %d): %w", ErrIntegrity, cb.ObjectID, blockNum, seqNum, err)
		}
	}
	return nil
}

// LookupBlockToObject returns the persisted location of a block plus its
// chunk-write SeqNum. The SeqNum return drives nonce + AAD reconstruction on
// the decrypt path; on unencrypted volumes callers ignore it. Returns
// ErrZeroBlock when the block has never been written.
func (vb *VB) LookupBlockToObject(block uint64) (objectID uint64, objectOffset uint32, seqNum uint64, err error) {
	ref, offset, seq, err := vb.lookupChunk(block)
	return ref.ID, offset, seq, err
}

func (vb *VB) lookupChunk(block uint64) (types.ChunkRef, uint32, uint64, error) {
	vb.logger().Debug("LookupBlockToObject", "block", block)

	vb.BlocksToObject.mu.RLock()
	blockLookup, pos, ok := vb.BlocksToObject.resolveBlockLookup(block)
	stride := vb.blockStride()
	vb.BlocksToObject.mu.RUnlock()

	// Log the resolved scalars, not the BlockLookup struct: boxing a struct
	// into slog's any forces a heap alloc at the call site on every block
	// lookup, even at Info where this Debug line is dropped.
	vb.logger().Debug("\tLOOKUP BLOCK TO OBJECT:", "block", block, "objectID", blockLookup.ObjectID, "found", ok)

	if ok {
		return types.ChunkRef{Epoch: blockLookup.ChunkEpoch, ID: blockLookup.ObjectID}, blockLookup.offsetAt(pos, stride), blockLookup.seqNumAt(pos), nil
	} else {
		return types.ChunkRef{}, 0, 0, ErrZeroBlock
	}
}

// SaveState persists VBState to disk and to the backend.
//
// For encrypted volumes, the first call bootstraps the per-volume nonce
// subspace: if VolumeUUID is zero we mint it via crypto/rand and seed
// SeqNumHighWater = seqNumReservation. Subsequent calls preserve the existing
// UUID and advance StateSeqNum monotonically (the value is bound into the
// metadata HMAC). The local write is atomic — tmp file + fsync + rename +
// fsync parent dir — so a crash mid-persist cannot leave a torn config.json
// that would let reserveSeqNum re-hand-out values on restart.
func (vb *VB) SaveState() error {
	return vb.SaveStateCtx(context.Background())
}

// SaveStateCtx is SaveState with a caller-supplied context threaded through
// the backend state push.
func (vb *VB) SaveStateCtx(ctx context.Context) error {
	if vb.EncryptionEnabled {
		minted, err := vb.mintVolumeUUID()
		if err != nil {
			return fmt.Errorf("SaveState: %w", err)
		}
		if minted {
			vb.seqNumHighWater.Store(seqNumReservation)
		}
	}
	return vb.saveStateWithHighWater(ctx, vb.seqNumHighWater.Load())
}

// mintVolumeUUID seeds the per-volume nonce subspace via crypto/rand when it is
// still zero, returning true if it minted. VolumeUUID seeds every chunk/WAL
// AES-GCM nonce, so it must be non-zero before any block is sealed; minting it
// lazily and persisting a different value later makes read-back reconstruct a
// divergent nonce and fail tag verify. Callers persist the result durably in
// the same critical section. No-op (false) once VolumeUUID is set.
func (vb *VB) mintVolumeUUID() (bool, error) {
	var zero [4]byte
	if vb.VolumeUUID != zero {
		return false, nil
	}
	if _, err := rand.Read(vb.VolumeUUID[:]); err != nil {
		return false, fmt.Errorf("mint VolumeUUID: %w", err)
	}
	return true, nil
}

// EnsureVolumeUUID mints and durably persists the per-volume nonce subspace
// eagerly, before any block is sealed. Callers run it at Open while still
// single-threaded so a lazy mint cannot race lock-free VolumeUUID reads in the
// seal path (a torn read corrupts one block with a durable AEAD tag failure).
// Unlike SaveState, it never regresses SeqNumHighWater — clones inherit a high
// water mark, and reseeding it to seqNumReservation could re-issue SeqNums.
// No-op on unencrypted volumes or once the UUID is set.
func (vb *VB) EnsureVolumeUUID() error {
	if !vb.EncryptionEnabled {
		return nil
	}
	var zero [4]byte
	if vb.VolumeUUID != zero {
		return nil
	}
	vb.seqNumHighWaterMu.Lock()
	defer vb.seqNumHighWaterMu.Unlock()
	minted, err := vb.mintVolumeUUID()
	if err != nil {
		return fmt.Errorf("EnsureVolumeUUID: %w", err)
	}
	if !minted {
		return nil
	}
	// Keep a high water that already covers every issued SeqNum; advance in
	// whole reservation windows so it is never below the current SeqNum.
	hw := max(vb.seqNumHighWater.Load(), seqNumReservation)
	for hw < vb.SeqNum.Load() {
		hw += seqNumReservation
	}
	persisted, _, err := vb.persistStateLocal(hw)
	if err != nil {
		return fmt.Errorf("EnsureVolumeUUID: persistStateLocal: %w", err)
	}
	vb.seqNumHighWater.Store(hw)
	return vb.pushStateToBackend(context.Background(), persisted)
}

// saveStateWithHighWater persists VBState with an explicit SeqNumHighWater
// value rather than reading vb.seqNumHighWater. reserveSeqNum needs to durably
// commit a NEW high-water before publishing it via vb.seqNumHighWater.Store —
// publishing first and then persisting would race the lock-free fast path:
// concurrent writers observing the speculative in-memory value would issue
// SeqNums above the persisted high-water, and a crash before persist
// completion would let those values be re-issued on restart (catastrophic
// AES-GCM nonce reuse, NIST SP 800-38D §8.3).
func (vb *VB) saveStateWithHighWater(ctx context.Context, highWater uint64) error {
	persisted, seqNum, err := vb.persistStateLocal(highWater)
	if err != nil {
		return err
	}
	if err := vb.pushStateToBackend(ctx, persisted); err != nil {
		return err
	}
	// Advanced only once both copies name this counter. A host attaching the
	// volume with no local file reads the backend one, so a drain allowed to
	// skip after a local-only write could unlink the generation it came from.
	vb.statePersistedSeqNum.Store(seqNum)
	return nil
}

// persistStateLocal marshals VBState, seals it for encrypted volumes, and
// fsyncs the local config.json. Returns the persisted bytes and the SeqNum
// they name, so callers can push the same bytes to the backend without
// re-marshaling and record the counter once that lands. Crash-safety lives in
// this step: when it returns nil, the new state is durable on local disk.
func (vb *VB) persistStateLocal(highWater uint64) ([]byte, uint64, error) {
	vb.saveStateMu.Lock()
	defer vb.saveStateMu.Unlock()
	// A caller samples its high-water before taking the lock; a reservation
	// may have saved a higher one since, and a later generation must not
	// record a lower one.
	highWater = max(highWater, vb.seqNumHighWater.Load(), vb.savedHighWater)
	vb.savedHighWater = highWater

	walNum := vb.WAL.WallNum.Load()
	if vb.UseShardedWAL && vb.ShardedWAL != nil {
		walNum = vb.ShardedWAL.WallNum.Load()
	}

	state := VBState{
		VolumeName:          vb.VolumeName,
		VolumeSize:          vb.VolumeSize,
		BlockSize:           vb.BlockSize,
		ObjBlockSize:        vb.ObjBlockSize,
		SeqNum:              vb.SeqNum.Load(),
		ObjectNum:           vb.ObjectNum.Load(),
		WALNum:              walNum,
		BlockToObjectWALNum: vb.BlockToObjectWAL.WallNum.Load(),
		Version:             vb.Version,
		VolumeConfig:        vb.VolumeConfig,
		ShardedWAL:          vb.UseShardedWAL && !vb.EncryptionEnabled,
		SnapshotID:          vb.SnapshotID,
		SourceVolumeName:    vb.SourceVolumeName,
		EncryptionEnabled:   vb.EncryptionEnabled,
		VolumeUUID:          vb.VolumeUUID,
		SeqNumHighWater:     highWater,
		MapFormat:           vb.persistedMapFormat(),
		MapCommitted:        vb.mapChain.committed.Load(),
		MapCreationEpoch:    vb.MapCreationEpoch,
	}

	if vb.EncryptionEnabled {
		state.KeyFingerprint = vb.MasterKey.Fingerprint
	}

	state.StateSeqNum = vb.nextStateSeqNum.Add(1)

	jsonData, err := json.Marshal(state)
	if err != nil {
		return nil, 0, err
	}

	// Encrypted volumes append a 16-byte AES-GCM tag binding the JSON bytes to
	// (volumeNameHash, "vbstate", StateSeqNum). An attacker swapping volume
	// A's config.json into volume B's prefix is rejected at LoadStateRequest
	// because the AAD reconstruction uses vb.volumeNameHash (our own
	// identity), which differs from the seal-time hash for volume A.
	persisted := jsonData
	if vb.EncryptionEnabled {
		persisted = sealVBState(vb.aead, vb.volumeNameHash, vb.VolumeUUID, state.StateSeqNum, jsonData)
	}

	filename := fmt.Sprintf("%s/%s", vb.BaseDir, types.GetFilePath(types.FileTypeConfig, 0, vb.GetVolume()))
	if err := writeFileAtomic(filename, persisted, 0600); err != nil {
		return nil, 0, fmt.Errorf("SaveState: atomic write %s: %w", filename, err)
	}

	return persisted, state.SeqNum, nil
}

// sealVBState wraps VBState JSON in the metadata envelope. The nonce comes
// from stateSeqNum and volumeUUID, so each call needs a fresh stateSeqNum.
func sealVBState(aead cipher.AEAD, volumeNameHash [32]byte, volumeUUID [4]byte, stateSeqNum uint64, jsonData []byte) []byte {
	nonce := makeNonce(stateSeqNum, volumeUUID, DomainVBStateMeta)
	aad := makeMetaAAD(volumeNameHash, "vbstate", stateSeqNum)
	return sealMeta(aead, jsonData, aad, nonce)
}

// pushStateToBackend writes pre-marshaled VBState bytes to the backend (S3
// PUT for the S3 backend). Safe to call without seqNumHighWaterMu held —
// LoadState reconciles local vs backend by max(SeqNum), so a stale or
// in-flight backend write is non-fatal as long as the local fsync from
// persistStateLocal succeeded.
func (vb *VB) pushStateToBackend(ctx context.Context, persisted []byte) error {
	headers := []byte{}
	return vb.Backend.WriteCtx(ctx, types.FileTypeConfig, 0, &headers, &persisted)
}

// writeFileAtomic writes data to path atomically via tmp + fsync + rename +
// fsync(parent). On return without error, the file exists at path with the
// new contents fully durable on disk. A crash before return may leave a
// stale *.tmp-* file behind (caller-tolerable: next SaveState rewrites path;
// stale tmp siblings are otherwise inert).
//
// The parent dir is created if absent so a remount on a node that never held
// the volume locally (LoadState pulls authoritative state from the backend,
// then persists it locally) does not fail opening the tmp file with ENOENT.
//
// The tmp name is unique per call (os.CreateTemp, O_EXCL under the hood) so
// two concurrent writers of the same path -- e.g. independently-constructed
// *VB instances racing persistStateLocal for the same volume -- never share
// an inode. A fixed "path.tmp" name let one writer's O_TRUNC clobber the
// other's in-flight write, and one writer's rename delete the other's tmp,
// producing a torn file that fails AEAD authentication on the next load.
func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0750); err != nil {
		return err
	}
	base := filepath.Base(path)
	f, err := os.CreateTemp(dir, base+".tmp-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	// os.CreateTemp always creates with 0600; the caller's perm may differ.
	if err := f.Chmod(perm); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return fsyncDir(dir)
}

// fsyncDir fsyncs a directory entry so a preceding rename is durable. POSIX:
// without this, the rename may be lost on crash even if the file content was
// fsynced (the directory entry change is buffered separately).
func fsyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		_ = d.Close()
		return err
	}
	return d.Close()
}

// LoadState loads the block tracking state from disk.
func (vb *VB) LoadState() error {
	return vb.LoadStateCtx(context.Background())
}

// selectPersistedState fetches both copies of the volume's persisted state,
// picks the authoritative one and validates the encryption invariants against
// it. It mutates nothing on the VB, so it is also the whole of a read-only
// state load.
func (vb *VB) selectPersistedState(ctx context.Context) (VBState, error) {
	// Step 1. Query the state locally
	localPath := fmt.Sprintf("%s/%s", vb.BaseDir, types.GetFilePath(types.FileTypeConfig, 0, vb.GetVolume()))
	state, localErr := vb.LoadStateRequestCtx(ctx, localPath)
	if errors.Is(localErr, ErrIntegrity) || errors.Is(localErr, ErrEncryptionMismatch) {
		return VBState{}, fmt.Errorf("LoadState: local %s: %w", localPath, localErr)
	}
	if localErr != nil {
		vb.logger().InfoContext(ctx, "No state found in local file, using backend state", "error", localErr)
	}

	// Step 2. Query the state from the backend
	stateBackend, backendErr := vb.LoadStateRequestCtx(ctx, "")

	// A torn backend copy is a partial write, not tampering, and the local
	// copy is written first and fsynced (persistStateLocal) — so when local
	// loaded cleanly it is at least as new and is the authority. Failing the
	// open here instead is what makes an interrupted seal unrecoverable.
	// Tamper-shaped failures stay fatal, as does a torn copy with no local
	// fallback to fall back to.
	if errors.Is(backendErr, ErrStateTorn) && localErr == nil {
		vb.logger().WarnContext(ctx, "Backend state is torn, using the local copy",
			"volume", vb.GetVolume(), "local_state_seq", state.StateSeqNum, "err", backendErr)
		stateBackend, backendErr = VBState{}, nil
	} else if errors.Is(backendErr, ErrIntegrity) || errors.Is(backendErr, ErrEncryptionMismatch) {
		return VBState{}, fmt.Errorf("LoadState: backend: %w", backendErr)
	}
	// A volume opened for the first time has no state object yet, which the
	// classifier below reports on its own. Naming the volume matters either
	// way: without it a 404 cannot be tied to one.
	if backendErr != nil {
		if errors.Is(backendErr, os.ErrNotExist) {
			vb.logger().DebugContext(ctx, "No state in backend yet",
				"volume", vb.GetVolume(), "err", backendErr)
		} else {
			vb.logger().WarnContext(ctx, "Failed to load state from backend",
				"volume", vb.GetVolume(), "err", backendErr)
		}
	}

	if stateBackend.BlockSize == 0 && state.BlockSize == 0 {
		classified := classifyStateLoad(localErr, backendErr)
		if errors.Is(classified, ErrStateBackendUnavailable) {
			vb.logger().WarnContext(ctx, "LoadState: backend unavailable, retry recommended",
				"volume", vb.GetVolume(), "err", backendErr)
		} else {
			vb.logger().DebugContext(ctx, "LoadState: no state in local or backend",
				"volume", vb.GetVolume())
		}
		return VBState{}, classified
	}

	// Step 3. Compare the two states and select the authoritative copy.
	// StateSeqNum is the SaveState generation counter — bumped on every
	// persist whether or not data writes occurred — so it is the
	// strictly-monotonic tiebreak the rollback defense rests on (an attacker
	// who rolls the backend back to v1 loses to local v2 because v2's
	// StateSeqNum is strictly higher). When local failed to load (e.g. no
	// local file for a newly created volume), always prefer the backend
	// state regardless.
	if localErr != nil || stateBackend.StateSeqNum > state.StateSeqNum {
		state = stateBackend
	}

	// Step 4. Validate encryption invariants against the selected state
	// BEFORE mutating any vb.* field. A wrong-key open, a flag XOR mismatch,
	// or a key-fingerprint mismatch must leave the VB untouched so callers
	// that log the error and continue cannot operate on partially-loaded
	// state derived from the rejected blob.
	if vb.EncryptionEnabled != state.EncryptionEnabled {
		return VBState{}, fmt.Errorf("%w: runtime EncryptionEnabled=%v, persisted=%v (volume %s)",
			ErrEncryptionMismatch, vb.EncryptionEnabled, state.EncryptionEnabled, vb.VolumeName)
	}
	if vb.EncryptionEnabled {
		if vb.MasterKey == nil {
			return VBState{}, fmt.Errorf("%w: volume %s requires master key", ErrEncryptionMismatch, vb.VolumeName)
		}
		if state.KeyFingerprint != vb.MasterKey.Fingerprint {
			return VBState{}, fmt.Errorf("%w: volume %s sealed under key %s, supplied key is %s",
				ErrEncryptionMismatch, vb.VolumeName, state.KeyFingerprint, vb.MasterKey.Fingerprint)
		}
	}

	// Reconcile VolumeSize with VolumeConfig.SizeGiB (safety net for resize).
	// After ModifyVolume updates SizeGiB, VBState.VolumeSize may be stale.
	// The VolumeConfig's SizeGiB (set by ModifyVolume) takes precedence.
	configSizeBytes := state.VolumeConfig.VolumeMetadata.SizeGiB * 1024 * 1024 * 1024
	if configSizeBytes > 0 && configSizeBytes > state.VolumeSize {
		vb.logger().Info("LoadState: reconciling VolumeSize from VolumeConfig.SizeGiB",
			"oldSize", state.VolumeSize, "newSize", configSizeBytes,
			"sizeGiB", state.VolumeConfig.VolumeMetadata.SizeGiB)
		state.VolumeSize = configSizeBytes
	} else if configSizeBytes > 0 && configSizeBytes < state.VolumeSize {
		vb.logger().Warn("LoadState: VolumeConfig.SizeGiB < VBState.VolumeSize (shrink not supported, keeping current size)",
			"configSize", configSizeBytes, "stateSize", state.VolumeSize)
	}

	return state, nil
}

// ReadState fetches and verifies the volume's persisted state without opening
// the volume. Same envelope verification and same local-vs-backend selection
// as LoadState, but no VB field is set and no SeqNum window is claimed, so a
// reader writes nothing.
func (vb *VB) ReadState() (VBState, error) {
	return vb.ReadStateCtx(context.Background())
}

// ReadStateCtx is ReadState with a caller-supplied context threaded through
// the backend state fetch.
func (vb *VB) ReadStateCtx(ctx context.Context) (VBState, error) {
	return vb.selectPersistedState(ctx)
}

// InitBackendForRead prepares the backend for a read-only state fetch. Where
// the backend supports it this skips the reachability probe a read-write open
// pays for: the state read that follows fails the same way on an unusable
// backend, so the probe would be a round trip spent to learn nothing.
func (vb *VB) InitBackendForRead(ctx context.Context) error {
	if ro, ok := vb.Backend.(interface {
		InitReadOnlyCtx(context.Context) error
	}); ok {
		return ro.InitReadOnlyCtx(ctx)
	}
	return vb.Backend.InitCtx(ctx)
}

// LoadStateCtx is LoadState with a caller-supplied context threaded through
// the backend state fetch.
func (vb *VB) LoadStateCtx(ctx context.Context) error {
	return vb.loadStateCtx(ctx, false)
}

// LoadStateAndLiveCheckpointCtx loads the published map before startup can
// reserve nonces or persist a new volume UUID.
func (vb *VB) LoadStateAndLiveCheckpointCtx(ctx context.Context) error {
	return vb.loadStateCtx(ctx, true)
}

func (vb *VB) loadStateCtx(ctx context.Context, loadCheckpoint bool) error {
	state, err := vb.selectPersistedState(ctx)
	if err != nil {
		return err
	}
	if loadCheckpoint && state.MapFormat != MapFormatDelta {
		return fmt.Errorf("unsupported block-map format %d: expected %d", state.MapFormat, MapFormatDelta)
	}

	vb.VolumeName = state.VolumeName
	vb.VolumeSize = state.VolumeSize
	vb.BlockSize = state.BlockSize
	vb.ObjBlockSize = state.ObjBlockSize
	vb.SeqNum.Store(state.SeqNum)
	// statePersistedSeqNum is deliberately left at zero. The selected state
	// may be the local copy with the backend behind it, so the first drain
	// that can reclaim pays for one state write rather than trusting this one.
	vb.ObjectNum.Store(state.ObjectNum)
	vb.WAL.WallNum.Store(state.WALNum)
	vb.BlockToObjectWAL.WallNum.Store(state.BlockToObjectWALNum)

	// Restore the sharded WAL choice of an unencrypted volume. An encrypted
	// volume never persists it, so a build without sealed shards cannot
	// reopen one with the sharded WAL and write plaintext records.
	if state.ShardedWAL && !vb.EncryptionEnabled {
		vb.UseShardedWAL = true
		if vb.ShardedWAL == nil {
			vb.ShardedWAL = NewShardedWAL(vb.WAL.BaseDir, vb.WAL.WALMagic)
		}
		vb.ShardedWAL.WallNum.Store(state.WALNum)
	}

	vb.Version = state.Version
	vb.VolumeConfig = state.VolumeConfig
	if state.MapFormat == MapFormatDelta {
		vb.setMapDelta()
		vb.MapCreationEpoch = state.MapCreationEpoch
		if state.MapCommitted {
			vb.mapChain.committed.Store(true)
		}
	}

	vb.nextStateSeqNum.Store(state.StateSeqNum)

	// If this volume was created from a snapshot, restore the base block map
	// BEFORE the encrypted SeqNum bootstrap below. OpenFromSnapshot sets
	// SnapshotID/SourceVolumeName, and the encrypted bumpSeqNumHighWater
	// durably persists VBState. Restoring the snapshot link after that persist
	// would write a config.json with an empty SnapshotID, so the next open
	// loads no base map and serves an all-zeros disk. OpenFromSnapshot verifies
	// the snapshot under the source identity, independent of this volume's
	// VolumeUUID, so it is safe to run first.
	if state.SnapshotID != "" {
		if err := vb.OpenFromSnapshot(state.SnapshotID); err != nil {
			vb.logger().Error("Failed to load snapshot base map", "snapshotID", state.SnapshotID, "error", err)
			return fmt.Errorf("failed to load snapshot %s: %w", state.SnapshotID, err)
		}
	}

	// Encryption SeqNum bootstrap. On a successful Open of an existing
	// encrypted volume, restart SeqNum at the persisted high-water and
	// reserve the next window durably before any data write can hand out a
	// value. This is what makes nonce uniqueness crash-safe: a kill -9
	// before the next SaveState loses up to one reservation window of
	// values, but every value handed out before the crash sits below the
	// high-water we just persisted, so none can be re-issued.
	if vb.EncryptionEnabled {
		vb.VolumeUUID = state.VolumeUUID
		vb.SeqNum.Store(state.SeqNumHighWater)
		vb.seqNumHighWater.Store(state.SeqNumHighWater)
	}
	if loadCheckpoint {
		if err := vb.LoadLiveCheckpointCtx(ctx); err != nil {
			return err
		}
	}
	if vb.EncryptionEnabled {
		advanceAtomicTo(&vb.seqNumHighWater, vb.SeqNum.Load())
		if err := vb.bumpSeqNumHighWater(ctx); err != nil {
			return fmt.Errorf("LoadState: reserve initial SeqNum window: %w", err)
		}
	}

	vb.logger().DebugContext(ctx, "Loaded state", "state", state)

	return nil
}

// reserveSeqNum hands out n consecutive sequence numbers for the data path.
// Common path is lock-free atomic.Add; the high-water is checked after the
// fact and only when crossed do we take seqNumHighWaterMu and SaveState to
// advance it. Refuses past MaxSeqNum (56-bit nonce slot).
//
// Lock order: the slow path takes seqNumHighWaterMu then calls
// persistStateLocal, which acquires saveStateMu. saveStateMu must not be
// held when calling reserveSeqNum.
//
// Unencrypted volumes fall through to plain atomic.Add — the high-water is a
// nonce-uniqueness mechanism and is irrelevant when no nonce exists.
func (vb *VB) reserveSeqNum(ctx context.Context, n uint64) (start uint64, err error) {
	end := vb.SeqNum.Add(n)
	start = end - n
	if !vb.EncryptionEnabled {
		return start, nil
	}
	if end > MaxSeqNum {
		return 0, fmt.Errorf("viperblock: SeqNum %d exceeds 56-bit nonce limit, volume %s must be recreated", end, vb.VolumeName)
	}
	if end <= vb.seqNumHighWater.Load() {
		return start, nil
	}
	vb.seqNumHighWaterMu.Lock()
	// Re-check under the mutex: another caller may have advanced past us.
	hw := vb.seqNumHighWater.Load()
	if end <= hw {
		vb.seqNumHighWaterMu.Unlock()
		return start, nil
	}
	// Mint the per-volume nonce subspace before the first durable persist or
	// seal. The first encrypted write always reaches here (seqNumHighWater
	// starts at zero), so minting under this mutex guarantees VolumeUUID is
	// non-zero and persisted by persistStateLocal below before any block is
	// sealed under it. Without this, freshly-seeded volumes (EFI varstore, raw
	// imports) seal chunk 0 under the zero UUID while a later SaveState mints a
	// random one, breaking read-back with a tag-verify failure.
	if _, err := vb.mintVolumeUUID(); err != nil {
		vb.seqNumHighWaterMu.Unlock()
		return 0, fmt.Errorf("reserveSeqNum: %w", err)
	}
	for end > hw {
		hw += seqNumReservation
	}
	// Persist locally BEFORE publishing the new hw to vb.seqNumHighWater.
	// While we hold the mutex, concurrent fast-path callers checking
	// vb.seqNumHighWater see the OLD value: below it they proceed safely
	// within the already-persisted range; above it they take the slow path
	// and block here. Either way, no SeqNum above the durable hw is issued.
	// If persistStateLocal fails, hw is never published — recovery is just
	// "retry on next reserve."
	persisted, _, err := vb.persistStateLocal(hw)
	if err != nil {
		vb.seqNumHighWaterMu.Unlock()
		return 0, fmt.Errorf("reserveSeqNum: persistStateLocal: %w", err)
	}
	vb.seqNumHighWater.Store(hw)
	vb.seqNumHighWaterMu.Unlock()

	// Backend push happens outside the mutex — the S3 PUT can be tens to
	// hundreds of ms and would otherwise gate every reservation-window
	// crossing. Crash-safety lives in the local fsync above; LoadState picks
	// max(local, backend) SeqNum so a lagged or failed backend write is
	// recoverable on next SaveState.
	if perr := vb.pushStateToBackend(ctx, persisted); perr != nil {
		vb.logger().WarnContext(ctx, "reserveSeqNum: backend state push failed; local fsync is durable",
			"volume", vb.VolumeName, "highWater", hw, "err", perr)
	}
	return start, nil
}

// bumpSeqNumHighWater advances the persisted SeqNumHighWater by
// seqNumReservation and durably SaveStates. Called from LoadState's startup
// path to claim a fresh reservation window before any data write can issue a
// SeqNum that overlaps the pre-crash range.
func (vb *VB) bumpSeqNumHighWater(ctx context.Context) error {
	vb.seqNumHighWaterMu.Lock()
	newHW := vb.seqNumHighWater.Load() + seqNumReservation
	persisted, _, err := vb.persistStateLocal(newHW)
	if err != nil {
		vb.seqNumHighWaterMu.Unlock()
		return err
	}
	vb.seqNumHighWater.Store(newHW)
	vb.seqNumHighWaterMu.Unlock()

	if perr := vb.pushStateToBackend(ctx, persisted); perr != nil {
		vb.logger().WarnContext(ctx, "bumpSeqNumHighWater: backend state push failed; local fsync is durable",
			"volume", vb.VolumeName, "highWater", newHW, "err", perr)
	}
	return nil
}

// LoadStateRequest queries the local state from file or the backend.
func (vb *VB) LoadStateRequest(filename string) (state VBState, err error) {
	return vb.LoadStateRequestCtx(context.Background(), filename)
}

// stateReadMaxAttempts and stateReadInitialBackoff bound the backend-path
// retry in LoadStateRequestCtx: 5 attempts over ~1.5s of backoff, covering an
// observed ~1s backend warm-up with margin. The backoff is the default for
// vb.stateReadBackoff(), which tests override.
const stateReadMaxAttempts = 5

const stateReadInitialBackoff = 100 * time.Millisecond

// LoadStateRequestCtx is LoadStateRequest with a caller-supplied context
// threaded through the backend fetch. A local file read (filename != "") is
// single-shot — it is not racing anything. A backend read (filename == "")
// retries transport- and truncation-shaped failures with bounded backoff,
// since post-reboot recovery races the backend's own startup and a single
// unretried short read would otherwise be misclassified as permanent
// corruption. The final error keeps the same ErrIntegrity/ErrEncryptionMismatch
// contract existing callers match on.
func (vb *VB) LoadStateRequestCtx(ctx context.Context, filename string) (state VBState, err error) {
	if filename != "" {
		state, _, err = vb.loadStateAttemptCtx(ctx, filename)
		return state, err
	}

	backoff := vb.stateReadBackoff()
	var retryable bool
	for attempt := 1; attempt <= stateReadMaxAttempts; attempt++ {
		state, retryable, err = vb.loadStateAttemptCtx(ctx, "")
		if err == nil {
			return state, nil
		}
		if !retryable || attempt == stateReadMaxAttempts {
			return state, err
		}

		vb.logger().WarnContext(ctx, "LoadStateRequestCtx: transient VBState backend read failed, retrying",
			"volume", vb.GetVolume(), "attempt", attempt, "err", err)

		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return state, ctx.Err()
		case <-timer.C:
		}
		backoff *= 2
	}

	return state, err
}

// openVBState verifies a sealed VBState envelope and returns its payload.
// retryable reports a truncation-shaped failure; a key mismatch or a bad tag
// is not retryable.
func openVBState(aead cipher.AEAD, keyFingerprint, volumeName string, volumeNameHash [32]byte, blob []byte) (payload []byte, retryable bool, err error) {
	payload, tag, splitErr := splitEnvelope(blob)
	if splitErr != nil {
		// A malformed envelope is what a partially-served/truncated blob
		// looks like from here, not necessarily tampering — retryable.
		return nil, true, fmt.Errorf("%w: %w: VBState envelope: %w", ErrIntegrity, ErrStateTorn, splitErr)
	}
	var peek struct {
		VolumeUUID     [4]byte `json:"VolumeUUID"`
		StateSeqNum    uint64  `json:"StateSeqNum"`
		KeyFingerprint string  `json:"KeyFingerprint"`
	}
	if err := json.Unmarshal(payload, &peek); err != nil {
		// Same reasoning as the envelope split above: truncation-shaped.
		return nil, true, fmt.Errorf("%w: %w: VBState peek parse: %w", ErrIntegrity, ErrStateTorn, err)
	}
	if peek.KeyFingerprint != keyFingerprint {
		return nil, false, fmt.Errorf("%w: volume %s sealed under key %s, supplied key is %s",
			ErrEncryptionMismatch, volumeName, peek.KeyFingerprint, keyFingerprint)
	}
	nonce := makeNonce(peek.StateSeqNum, peek.VolumeUUID, DomainVBStateMeta)
	aad := makeMetaAAD(volumeNameHash, "vbstate", peek.StateSeqNum)
	if err := verifyMeta(aead, payload, tag, aad, nonce); err != nil {
		// A genuine tag-verify failure is fail-closed, not retried.
		return nil, false, fmt.Errorf("%w: VBState tag verify: %w", ErrIntegrity, err)
	}
	return payload, false, nil
}

// loadStateAttemptCtx performs a single VBState read-and-parse attempt,
// either from filename (if non-empty) or from vb.Backend, and reports
// whether a failure is transient/truncation-shaped and therefore safe to
// retry. Object-not-found, a wrong-key KeyFingerprint, and a tag-verify
// failure are never retryable: they are either genuinely missing state or a
// fail-closed crypto failure, not a race with a warming-up backend.
func (vb *VB) loadStateAttemptCtx(ctx context.Context, filename string) (state VBState, retryable bool, err error) {
	var jsonData []byte

	// Read from file
	if filename != "" {
		jsonData, err = os.ReadFile(filename)
		if err != nil {
			return state, false, err
		}
	} else {
		jsonData, err = vb.Backend.ReadCtx(ctx, types.FileTypeConfig, 0, 0, 0)
		if err != nil {
			retryable = !errors.Is(err, os.ErrNotExist) && !errors.Is(err, types.ErrBackendNonRetryable)
			return state, retryable, err
		}
	}

	// Encrypted volumes wrap the JSON in a metaEnvelope whose authtag binds
	// the payload to (volumeNameHash, "vbstate", StateSeqNum). The nonce +
	// structured AAD reconstruction needs StateSeqNum + VolumeUUID, both of
	// which live in the payload — split the envelope, extract them via a
	// minimal peek struct over the verbatim payload, then verify before
	// unmarshalling the full state. The peek's VolumeUUID is the nonce
	// subspace identifier (binds the seal-time nonce); vb.volumeNameHash is
	// the trusted volume identity (caller-supplied at New, untouched by the
	// parsed JSON) — splicing in another volume's blob is rejected because
	// the AAD's volumeNameHash differs. KeyFingerprint is checked pre-verify
	// so a wrong-key open surfaces as ErrEncryptionMismatch (with both
	// fingerprints in the error) rather than the generic "tag verify failed".
	if vb.EncryptionEnabled {
		payload, retryable, err := openVBState(vb.aead, vb.MasterKey.Fingerprint, vb.VolumeName, vb.volumeNameHash, jsonData)
		if err != nil {
			return state, retryable, err
		}
		jsonData = payload
	}

	// StateBody strips the envelope so a plain-mode runtime reading an
	// encrypted blob still decodes the inner payload (which carries
	// EncryptionEnabled=true) — LoadState's flag-mismatch check then surfaces
	// the misconfig as ErrEncryptionMismatch rather than silently decoding the
	// envelope wrapper into a zero-valued state. For the encrypted path
	// jsonData is already the verified payload, so StateBody is a no-op.
	err = json.NewDecoder(bytes.NewReader(StateBody(jsonData))).Decode(&state)

	// On a plain volume nothing above inspects the payload, so a truncated
	// blob first surfaces here as a JSON error — the same truncation shape
	// the envelope split catches for encrypted volumes, so retry it too.
	// Deliberately not wrapped in ErrIntegrity: there is no tag to fail, and
	// promoting a plain decode error to an integrity fault would make it fatal.
	if err != nil {
		return state, true, fmt.Errorf("%w: VBState body: %w", ErrStateTorn, err)
	}
	return state, false, nil
}

// Private function to read a block from the storage backend, use ReadAt for public access.
func (vb *VB) read(ctx context.Context, block uint64, blockLen uint64) (data []byte, err error) {
	// Use optimized BlockStore path if enabled
	if vb.UseBlockStore {
		return vb.readBlockStore(ctx, block, blockLen, nil)
	}

	// Check blockLen a multiple of a blocksize
	if blockLen%uint64(vb.BlockSize) != 0 {
		return nil, ErrRequestBlockSize
	}

	var zeroBlockErr error
	data = make([]byte, blockLen)

	// Preprocess latest writes - pre-allocate map to avoid rehashing
	vb.Writes.mu.RLock()
	writesLen := len(vb.Writes.Blocks)
	writesCopy := make([]Block, writesLen)
	copy(writesCopy, vb.Writes.Blocks)
	vb.Writes.mu.RUnlock()

	latestWrites := make(BlocksMap, writesLen) // Pre-allocate with capacity
	for _, wr := range writesCopy {
		if prev, ok := latestWrites[wr.Block]; !ok || wr.SeqNum > prev.SeqNum {
			latestWrites[wr.Block] = wr
		}
	}

	// Preprocess pending writes (after WAL write to backend upload success/completion)
	vb.PendingBackendWrites.mu.RLock()
	pendingLen := len(vb.PendingBackendWrites.Blocks)
	pendingWritesCopy := make([]Block, pendingLen)
	copy(pendingWritesCopy, vb.PendingBackendWrites.Blocks)
	vb.PendingBackendWrites.mu.RUnlock()

	latestPendingWrites := make(BlocksMap, pendingLen) // Pre-allocate with capacity
	for _, wr := range pendingWritesCopy {
		latestPendingWrites[wr.Block] = wr
	}

	blockRequests := blockLen / uint64(vb.BlockSize)

	var consecutiveBlocks ConsecutiveBlocks
	var baseConsecutiveBlocks ConsecutiveBlocks
	ancestorConsBlocks := make([]ConsecutiveBlocks, len(vb.ancestors))

	for i := range blockRequests {
		currentBlock := block + i
		start := i * uint64(vb.BlockSize)
		end := start + uint64(vb.BlockSize)

		// If matched in our HOT writes, copy the data
		if wr, ok := latestWrites[currentBlock]; ok {
			//vb.logger().Info("[READ] HOT BLOCK:", "block", wr.Block, "seqnum", wr.SeqNum)

			copy(data[start:end], bytes.Clone(wr.Data))
			continue
		}

		// Next, check the pending backend writes buffer
		if lp, ok := latestPendingWrites[currentBlock]; ok {
			//vb.logger().Info("[READ] PENDING BLOCK:", "block", lp.Block, "seqnum", lp.SeqNum)

			copy(data[start:end], bytes.Clone(lp.Data))
			continue
		}

		// Next, fetch which object and offset the block is within. This is
		// resolved before consulting the cache, not after, because the cache
		// is validated against the block's current sequence number -- without
		// it a block that was overwritten and re-persisted would be served
		// from its stale cached copy.
		ref, objectOffset, seqNum, err := vb.lookupChunk(currentBlock)
		if err != nil {
			if !errors.Is(err, ErrZeroBlock) {
				return nil, fmt.Errorf("LookupBlockToObject block %d: %w", currentBlock, err)
			}
			// Block not in our own map -- check snapshot base map
			if vb.BaseBlockMap != nil {
				baseRef, baseObjectOffset, baseSeqNum, baseErr := vb.lookupBaseChunk(currentBlock)
				if baseErr == nil {
					block := ConsecutiveBlock{
						BlockPosition: i,
						StartBlock:    currentBlock,
						NumBlocks:     1,
						OffsetStart:   start,
						OffsetEnd:     end,
						ObjectID:      baseRef.ID,
						ChunkEpoch:    baseRef.Epoch,
						ObjectOffset:  baseObjectOffset,
						SeqNum:        baseSeqNum,
					}
					if blockRequests == 1 && vb.Cache.Config.Size != 0 {
						return vb.readInheritedBlock(ctx, vb.SourceVolumeName, vb.SourceVolumeUUID, vb.sourceVolumeNameHash, block, data)
					}
					baseConsecutiveBlocks = append(baseConsecutiveBlocks, block)
					continue
				}
			}
			// Base map miss — check ancestor layers
			ancFound := false
			for ai := range vb.ancestors {
				vb.ancestors[ai].blocks.mu.RLock()
				lookup, pos, ok := vb.ancestors[ai].blocks.resolveBlockLookup(currentBlock)
				vb.ancestors[ai].blocks.mu.RUnlock()
				if ok {
					block := ConsecutiveBlock{
						BlockPosition: i,
						StartBlock:    currentBlock,
						NumBlocks:     1,
						OffsetStart:   start,
						OffsetEnd:     end,
						ObjectID:      lookup.ObjectID,
						ChunkEpoch:    lookup.ChunkEpoch,
						ObjectOffset:  lookup.offsetAt(pos, vb.blockStride()),
						SeqNum:        lookup.seqNumAt(pos),
					}
					if blockRequests == 1 && vb.Cache.Config.Size != 0 {
						ancestor := vb.ancestors[ai]
						return vb.readInheritedBlock(ctx, ancestor.sourceVolumeName, ancestor.sourceVolumeUUID, ancestor.sourceVolumeNameHash, block, data)
					}
					ancestorConsBlocks[ai] = append(ancestorConsBlocks[ai], block)
					ancFound = true
					break
				}
			}
			if ancFound {
				continue
			}
			zeroBlockErr = ErrZeroBlock
			vb.logger().Debug("[READ] ZERO BLOCK:", "block", currentBlock)

			copy(data[start:end], make([]byte, vb.BlockSize)) // zero
			continue
		}

		vb.logger().Debug("[READ] OBJECT ID:", "objectID", ref.ID, "objectOffset", objectOffset)

		if cachedData, ok := vb.Cache.get(currentBlock, seqNum); ok {
			copy(data[start:end], cachedData)
			continue
		}

		consecutiveBlocks = append(consecutiveBlocks, ConsecutiveBlock{
			BlockPosition: i,
			StartBlock:    currentBlock,
			NumBlocks:     1,
			OffsetStart:   start,
			OffsetEnd:     end,
			ObjectID:      ref.ID,
			ChunkEpoch:    ref.Epoch,
			ObjectOffset:  objectOffset,
			SeqNum:        seqNum,
		})
	}

	// Loop through all consecutive blocks that are required to fetch from the backend
	var consecutiveBlocksToRead ConsecutiveBlocks

	for i := 0; i < len(consecutiveBlocks); {
		vb.logger().Debug("[READ] CONSECUTIVE BLOCK:", "startBlock", consecutiveBlocks[i].StartBlock, "numBlocks", consecutiveBlocks[i].NumBlocks, "offsetStart", consecutiveBlocks[i].OffsetStart, "offsetEnd", consecutiveBlocks[i].OffsetEnd, "objectID", consecutiveBlocks[i].ObjectID, "objectOffset", consecutiveBlocks[i].ObjectOffset)

		// Extend the run while blocks stay contiguous within one chunk, then
		// resume from its end. Advancing the index is what stops an absorbed
		// block starting a run of its own, so no seen-set is needed.
		j := i + 1
		for j < len(consecutiveBlocks) &&
			consecutiveBlocks[j].StartBlock == consecutiveBlocks[j-1].StartBlock+1 &&
			consecutiveBlocks[j].ObjectID == consecutiveBlocks[j-1].ObjectID &&
			consecutiveBlocks[j].ChunkEpoch == consecutiveBlocks[j-1].ChunkEpoch {
			j++
		}
		numBlocks := j - i

		// Carry per-block SeqNums for the run so the encrypted decrypt loop
		// below can reconstruct each block's nonce + AAD. Unused on
		// unencrypted reads.
		var seqNums []uint64
		if vb.EncryptionEnabled {
			seqNums = make([]uint64, numBlocks)
			for k := range numBlocks {
				seqNums[k] = consecutiveBlocks[i+k].SeqNum
			}
		}

		consecutiveBlocksToRead = append(consecutiveBlocksToRead, ConsecutiveBlock{
			BlockPosition: consecutiveBlocks[i].BlockPosition,
			StartBlock:    consecutiveBlocks[i].StartBlock,
			NumBlocks:     safecast.IntToUint16(numBlocks),
			OffsetStart:   consecutiveBlocks[i].OffsetStart,
			OffsetEnd:     consecutiveBlocks[i].OffsetEnd,
			ObjectID:      consecutiveBlocks[i].ObjectID,
			ChunkEpoch:    consecutiveBlocks[i].ChunkEpoch,
			ObjectOffset:  consecutiveBlocks[i].ObjectOffset,
			SeqNums:       seqNums,
		})
		i = j
	}

	// Readahead applies to the final run only, since that is the one a
	// continuing stream reads off the end of.
	readAheadExtra, readAheadSeqNums, readAheadTicket := vb.planReadAhead(block, blockRequests, consecutiveBlocksToRead, len(consecutiveBlocksToRead) > 0)
	defer vb.readAhead.end(readAheadTicket)

	// Next, read our consecutive blocks from the backend
	for idx, cb := range consecutiveBlocksToRead {
		vb.logger().Debug("[READ] READING CONSECUTIVE BLOCK:", "startBlock", cb.StartBlock, "numBlocks", cb.NumBlocks, "offsetStart", cb.OffsetStart, "offsetEnd", cb.OffsetEnd, "objectID", cb.ObjectID, "objectOffset", cb.ObjectOffset)

		extra, extraSeqNums := 0, []uint64(nil)
		if idx == len(consecutiveBlocksToRead)-1 {
			extra, extraSeqNums = readAheadExtra, readAheadSeqNums
		}

		if err := vb.readRunAt(ctx, cb, extra, extraSeqNums, data); err != nil {
			return nil, err
		}
	}

	// Fetch blocks from the source volume's backend (snapshot fallback)
	if len(baseConsecutiveBlocks) > 0 {
		err := vb.fetchBaseBlocksFromBackend(ctx, vb.SourceVolumeName, vb.SourceVolumeUUID, vb.sourceVolumeNameHash, baseConsecutiveBlocks, data)
		if err != nil {
			return nil, err
		}
	}

	// Fetch blocks from ancestor snapshot layers
	for ai, anc := range vb.ancestors {
		if len(ancestorConsBlocks[ai]) == 0 {
			continue
		}
		if err := vb.fetchBaseBlocksFromBackend(ctx, anc.sourceVolumeName, anc.sourceVolumeUUID, anc.sourceVolumeNameHash, ancestorConsBlocks[ai], data); err != nil {
			return nil, err
		}
	}

	vb.cacheFetched(data, consecutiveBlocks)

	return data, zeroBlockErr
}

func (vb *VB) ReadAt(offset uint64, length uint64) ([]byte, error) {
	return vb.ReadAtCtx(context.Background(), offset, length)
}

// ReadAtCtx is ReadAt with a caller-supplied context that flows through
// backend chunk fetches for trace propagation.
func (vb *VB) ReadAtCtx(ctx context.Context, offset uint64, length uint64) ([]byte, error) {
	return vb.readAtCtx(ctx, offset, length, nil)
}

// ReadAtInto fills dst synchronously and retains no reference to it.
// ErrZeroBlock accompanies valid data with zero-filled holes. Discard dst
// on any other error.
func (vb *VB) ReadAtInto(offset uint64, dst []byte) error {
	_, err := vb.readAtCtx(context.Background(), offset, uint64(len(dst)), dst)
	return err
}

func (vb *VB) readAtCtx(ctx context.Context, offset, length uint64, dst []byte) ([]byte, error) {
	// First check the block exists in our volume size
	if offset > vb.GetVolumeSize() {
		return nil, ErrRequestTooLarge
	}

	if length > vb.GetVolumeSize()-offset {
		return nil, ErrRequestOutOfRange
	}

	blockSize := uint64(vb.BlockSize)

	// Calculate first and last block numbers
	firstBlock := offset / blockSize
	lastBlock := (offset + length - 1) / blockSize
	blockCount := lastBlock - firstBlock + 1

	// Read entire range of needed blocks
	vb.readsInFlight.Add(1)
	defer vb.readsInFlight.Add(-1)
	if dst != nil && vb.UseBlockStore && length > 0 && offset%blockSize == 0 && length%blockSize == 0 {
		return vb.readBlockStore(ctx, firstBlock, length, dst)
	}
	fullData, err := vb.read(ctx, firstBlock, blockCount*blockSize)

	if err != nil && !errors.Is(err, ErrZeroBlock) {
		return nil, err
	}

	// Compute offset within the first block
	innerOffset := offset % blockSize

	// read() always returns a full-length buffer when err is nil or ErrZeroBlock
	// (it only returns nil data alongside a genuine error), so this guard is
	// belt-and-suspenders — it encodes that invariant rather than dereferencing blind.
	if fullData == nil {
		return nil, err
	}
	data := fullData[innerOffset : innerOffset+length]
	if dst != nil {
		copy(dst, data)
	}
	return data, err
}

// Close runs CloseCtx with a background context, so every non-shutdown
// caller keeps its existing unbounded behaviour.
func (vb *VB) Close() error {
	return vb.CloseCtx(context.Background())
}

// CloseCtx is Close with a caller-supplied context threaded through the
// backend WAL upload, checkpoint sweep and state saves. Flush and
// RemoveLocalFiles stay context-free: the local WAL fsync must never be
// cancellable, since it is what makes an aborted CloseCtx safe to recover from.
func (vb *VB) CloseCtx(ctx context.Context) error {
	vb.logger().Info("VB Close, flushing block state to disk")

	// Deferred so a Close that fails still reports the release: the background
	// goroutines are stopped either way, and callers release the volume lock
	// regardless of the error. An engine still counted as holding a volume it
	// has stopped writing to would read as a dual-open on the next opener.
	defer vb.releaseEngine()

	if vb.readCache != nil {
		vb.logger().Info(vb.readCache.close(), "volume", vb.VolumeName)
	}

	// Stop background goroutines before flushing
	vb.StopChunkGC()
	vb.StopChunkUploader()
	vb.StopWALSyncer()
	// No background base or delete outlives Close, and none starts after it,
	// so a reconnect never shares a head number with this engine.
	vb.stopMapBackground()

	flushErr := vb.Flush()
	if flushErr != nil {
		vb.logger().Error("failed to flush during Close", "error", flushErr)
	}

	var walErr, mapErr error
	if vb.UseShardedWAL {
		walErr = vb.WriteShardedWALToChunkCtx(ctx, true)
	} else {
		walErr = vb.WriteWALToChunkCtx(ctx, true)
	}
	if walErr != nil {
		vb.logger().Error("Could not Write WAL to Chunk during Close, proceeding to save block state", "err", walErr)
	} else {
		// Chunk uploads no longer refresh the live checkpoint per-chunk (that
		// was a parallel-upload hazard, see createChunkFile). Refresh it once
		// here so a subsequent Open's LoadLiveCheckpoint (which is always
		// preferred over the numbered checkpoint saved below) reflects the
		// chunks just uploaded during this Close. Non-fatal: SaveBlockState
		// below still persists the same map to the numbered checkpoint.
		// No sweep here: a detach never waits for reclaim work, and the
		// next open's GC deletes what this one left.
		if cpErr := vb.persistMapCtx(ctx); cpErr != nil {
			vb.logger().Warn("Close: SaveLiveCheckpoint failed", "err", cpErr)
			if vb.IsMapDelta() {
				mapErr = cpErr
			}
		}
	}

	path := fmt.Sprintf("%s/%s", vb.BlockToObjectWAL.BaseDir, vb.GetVolume())

	vb.logger().Debug("Saving Close state to", "path", path)

	// Whatever the flush and WAL upload above failed to move to the backend
	// still exists only in the local files, so those failures have to survive
	// to the RemoveLocalFiles gate below.
	firstErr := flushErr
	if firstErr == nil {
		firstErr = walErr
	}
	if firstErr == nil {
		firstErr = mapErr
	}

	// A format-2 volume whose map commit failed writes no VBState: for a new
	// volume its presence would report a creation whose map is not durable.
	if vb.IsMapDelta() && firstErr != nil {
		vb.logger().Error("Close: writes not durable, VBState not saved", "err", firstErr)
	} else if err := vb.SaveStateCtx(ctx); err != nil {
		vb.logger().Error("Could not save state", "err", err)
		if firstErr == nil {
			firstErr = err
		}
	}

	// Always attempt to save the block checkpoint even if SaveState or WAL
	// flush failed — in-memory BlockLookup may reflect successfully flushed
	// writes from earlier Flush calls and must not be lost.
	// A format-2 volume never writes the numbered checkpoint: its key holds
	// the fence stub, and its map is the committed chain.
	if !vb.IsMapDelta() {
		if err := vb.SaveBlockStateCtx(ctx); err != nil {
			vb.logger().Error("Could not save block state", "err", err)
			if firstErr == nil {
				firstErr = err
			}
		}
	}

	// Deleting now would destroy the only copy of the un-uploaded writes. Keep
	// the files so the next Open recovers them from the local WAL.
	if firstErr != nil {
		vb.logger().Error("Close failed, keeping local files for recovery", "err", firstErr)
		return firstErr
	}

	// Remove local WAL and block state files, upload/sync in prior steps.
	err := vb.RemoveLocalFiles()
	if err != nil {
		vb.logger().Error("Failed to remove local files", "err", err)
	}

	return nil
}

// RemoveLocalFiles removes local WAL and block state files; close the connection first.
func (vb *VB) RemoveLocalFiles() (err error) {
	localPath := filepath.Join(vb.BaseDir, vb.GetVolume())

	vb.logger().Info("Removing local files", "path", localPath)

	vb.WAL.mu.Lock()
	err = os.RemoveAll(localPath)
	vb.WAL.mu.Unlock()

	// WAL, BlockToObjectWAL, and ShardedWAL all resolve to the same base dir
	// (see New), which may live on a device separate from BaseDir. Its
	// volume tree is otherwise never cleaned up.
	if vb.WAL.BaseDir != "" && vb.WAL.BaseDir != vb.BaseDir {
		walPath := filepath.Join(vb.WAL.BaseDir, vb.GetVolume())
		if rmErr := os.RemoveAll(walPath); rmErr != nil && err == nil {
			err = rmErr
		}
	}

	return err
}

func (vb *VB) GetVolumeSize() uint64 {
	return vb.VolumeSize
}

func (vb *VB) GetVolume() string {
	return vb.VolumeName
}

// ownsWAL returns true if this VB instance has open WAL files.
// A VB that never called OpenWAL/OpenShardedWAL (e.g. viperblockd's snapshot
// VB) does not own the WAL and must not flush or consolidate.
func (vb *VB) ownsWAL() bool {
	if vb.UseShardedWAL && vb.ShardedWAL != nil {
		for i := range NumShards {
			vb.ShardedWAL.Shards[i].mu.RLock()
			open := vb.ShardedWAL.Shards[i].DB != nil
			vb.ShardedWAL.Shards[i].mu.RUnlock()
			if open {
				return true
			}
		}
		return false
	}
	return len(vb.WAL.DB) > 0
}

func (vb *VB) Reset() error {
	// Reset re-issues ObjectID 0 below, violating the "chunk IDs are never
	// reused" invariant GC's refcount/floor reasoning depends on — a reused
	// ID could alias a chunk GC already deleted. Latch GC off permanently
	// rather than trying to reconcile GC state across the reset.
	if vb.GCEnabled {
		vb.gcLatchedOff.Store(true)
	}

	vb.BlocksToObject.mu.Lock()
	vb.BlocksToObject.lookup.clear()
	vb.BlocksToObject.changes = nil
	vb.BlocksToObject.replaced = true
	vb.BlocksToObject.dirty.Store(true)
	vb.BlocksToObject.mu.Unlock()

	vb.Writes.mu.Lock()
	vb.Writes.Blocks = make([]Block, 0)
	vb.Writes.mu.Unlock()

	vb.PendingBackendWrites.mu.Lock()
	vb.PendingBackendWrites.Blocks = make([]Block, 0)
	vb.PendingBackendWrites.mu.Unlock()

	vb.pendingBytes.Store(0)

	vb.Cache.purge()

	// Reset BlockStore if enabled
	if vb.BlockStore != nil {
		vb.BlockStore.Clear()
		vb.BlockStore.SetSeqNum(0)
	}

	// Reset SeqNum and ObjectNum
	vb.SeqNum.Store(0)
	vb.ObjectNum.Store(0)

	// Reset WAL
	vb.WAL.mu.Lock()
	vb.WAL.WallNum.Store(0)
	vb.WAL.mu.Unlock()

	// Reset ShardedWAL if enabled
	if vb.ShardedWAL != nil {
		for i := range NumShards {
			shard := vb.ShardedWAL.Shards[i]
			shard.mu.Lock()
			if shard.DB != nil {
				if err := shard.DB.Close(); err != nil {
					vb.logger().Warn("failed to close shard during reset", "shard", i, "error", err)
				}
				shard.DB = nil
			}
			shard.dirty.Store(false)
			shard.mu.Unlock()
		}
		vb.ShardedWAL.WallNum.Store(0)
	}

	// Reset BlockWAL
	vb.BlockToObjectWAL.mu.Lock()
	vb.BlockToObjectWAL.WallNum.Store(0)
	vb.BlockToObjectWAL.mu.Unlock()

	return nil
}

// Read reads a block from the storage backend for desired length

func (vb *VB) WALHeader() []byte {
	header := make([]byte, vb.WALHeaderSize())
	copy(header[:len(vb.WAL.WALMagic)], vb.WAL.WALMagic[:])
	binary.BigEndian.PutUint16(header[4:6], vb.Version)
	binary.BigEndian.PutUint32(header[6:10], vb.BlockSize)
	binary.BigEndian.PutUint64(header[10:18], safecast.Int64ToUint64(time.Now().Unix()))
	return header
}

// WALHeaderSize returns the size of the WAL header in bytes.
func (vb *VB) WALHeaderSize() int {
	// Magic bytes (4) + Version (2) + BlockSize (4) + Timestamp (8)
	return len(vb.WAL.WALMagic) + binary.Size(vb.Version) + binary.Size(vb.BlockSize) + binary.Size(time.Now().Unix())
}

func (vb *VB) BlockToObjectWALHeader() []byte {
	header := make([]byte, vb.BlockToObjectWALHeaderSize())

	vb.logger().Debug("Writing BlockToObjectWALHeader", "header", header, "size", vb.BlockToObjectWALHeaderSize())
	copy(header[:len(vb.BlockToObjectWAL.WALMagic)], vb.BlockToObjectWAL.WALMagic[:])
	binary.BigEndian.PutUint16(header[4:6], vb.Version)
	binary.BigEndian.PutUint64(header[6:14], safecast.Int64ToUint64(time.Now().Unix()))
	return header
}

func (vb *VB) BlockToObjectWALHeaderSize() int {
	// Magic bytes (4) + Version (2) + Timestamp (8)
	return blockCheckpointHeaderSize
}

func (vb *VB) ChunkHeader() []byte {
	header := make([]byte, vb.ChunkHeaderSize())
	copy(header[:len(vb.ChunkMagic)], vb.ChunkMagic[:])
	binary.BigEndian.PutUint16(header[4:6], vb.Version)
	binary.BigEndian.PutUint32(header[6:10], vb.BlockSize)
	return header
}

func (vb *VB) ChunkHeaderSize() int {
	return len(vb.ChunkMagic) + binary.Size(vb.Version) + binary.Size(vb.BlockSize)
}

func GenerateVolumeID(voltype, name, bucket string, timestamp int64) string {
	// Combine the fields
	input := fmt.Sprintf("%-s-%s-%s-%d", voltype, name, bucket, timestamp)

	// Create SHA-256 hash
	hash := sha256.Sum256([]byte(input))

	// Convert first 17 characters of hex
	shortHash := hex.EncodeToString(hash[:])[:17]

	return fmt.Sprintf("%s-%s", voltype, shortHash)
}

// FindFreePort allocates a free TCP port from the OS.
func FindFreePort() (string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer l.Close()
	return l.Addr().String(), nil
}

// EnableBlockStore enables the unified block store for O(1) lookups.
func (vb *VB) EnableBlockStore() {
	vb.UseBlockStore = true
	vb.logger().Info("BlockStore enabled")
}

// DisableBlockStore disables the unified block store and uses legacy data structures.
func (vb *VB) DisableBlockStore() {
	vb.UseBlockStore = false
	vb.logger().Info("BlockStore disabled")
}

// readBlockStore is the optimized read path using UnifiedBlockStore
// Provides O(1) lookups instead of O(n) map rebuilding per read.
func (vb *VB) readBlockStore(ctx context.Context, block uint64, blockLen uint64, data []byte) (_ []byte, err error) {
	// Check blockLen is a multiple of blocksize
	if blockLen%uint64(vb.BlockSize) != 0 {
		return nil, ErrRequestBlockSize
	}

	var zeroBlockErr error
	provided := data != nil
	if !provided {
		data = make([]byte, blockLen)
	}
	blockRequests := blockLen / uint64(vb.BlockSize)

	stream := &streamRequest{block: block, blockRequests: blockRequests}

	var consecutiveBlocks ConsecutiveBlocks
	var baseConsecutiveBlocks ConsecutiveBlocks
	ancestorConsBlocks := make([]ConsecutiveBlocks, len(vb.ancestors))

	// Resolve the whole request against the block store in one call. A single
	// atomically-captured snapshot per block (state + data + persisted
	// location together) -- NOT ReadSingle followed by a separate ReadBlock
	// call, which would leave a window for a concurrent rewrite to change the
	// entry between the two reads and hand back a torn (stale-state,
	// fresh-location) pair. See ReadEntryRun's doc comment.
	entries := make([]BlockEntry, blockRequests)
	resolved := make([]bool, blockRequests)
	vb.BlockStore.readEntryRun(block, blockRequests, entries, resolved, true)

	// Ancestor layers are probed under one lock each rather than one lock per
	// block per ancestor, which on a 1 MiB read with two ancestors was 512
	// acquisitions.
	ancestorLocked := false

	for i := range blockRequests {
		currentBlock := block + i
		start := i * uint64(vb.BlockSize)
		end := start + uint64(vb.BlockSize)

		entry := entries[i]
		state := entry.State
		if !resolved[i] {
			state = BlockStateEmpty
		}

		switch state {
		case BlockStateHot, BlockStatePending, BlockStateCached:
			// Data is available in memory: a cache hit.
			telemetry.RecordCacheLookup(ctx, true)
			copy(data[start:end], entry.Data)

		case BlockStatePersisted:
			// The index resolved a location; the plaintext may still be in the
			// bounded cache, in which case no backend round trip is needed.
			if cachedData, ok := vb.Cache.get(currentBlock, entry.SeqNum); ok {
				telemetry.RecordCacheLookup(ctx, true)
				copy(data[start:end], cachedData)
				continue
			}

			// Need to fetch from backend: a cache miss.
			telemetry.RecordCacheLookup(ctx, false)

			consecutiveBlocks = append(consecutiveBlocks, ConsecutiveBlock{
				BlockPosition: i,
				StartBlock:    currentBlock,
				NumBlocks:     1,
				OffsetStart:   start,
				OffsetEnd:     end,
				ObjectID:      entry.ObjectID,
				ChunkEpoch:    entry.ChunkEpoch,
				ObjectOffset:  entry.ObjectOffset,
				SeqNum:        entry.SeqNum,
			})

		case BlockStateEmpty:
			// Block not in our own map -- check snapshot base map
			if vb.BaseBlockMap != nil {
				baseRef, objectOffset, baseSeqNum, baseErr := vb.lookupBaseChunk(currentBlock)
				if baseErr == nil {
					block := ConsecutiveBlock{
						BlockPosition: i,
						StartBlock:    currentBlock,
						NumBlocks:     1,
						OffsetStart:   start,
						OffsetEnd:     end,
						ObjectID:      baseRef.ID,
						ChunkEpoch:    baseRef.Epoch,
						ObjectOffset:  objectOffset,
						SeqNum:        baseSeqNum,
					}
					if blockRequests == 1 && vb.Cache.Config.Size != 0 {
						return vb.readInheritedBlock(ctx, vb.SourceVolumeName, vb.SourceVolumeUUID, vb.sourceVolumeNameHash, block, data)
					}
					baseConsecutiveBlocks = append(baseConsecutiveBlocks, block)
					continue
				}
			}
			// Base map miss -- check ancestor layers
			if !ancestorLocked && len(vb.ancestors) > 0 {
				for ai := range vb.ancestors {
					vb.ancestors[ai].blocks.mu.RLock()
				}
				ancestorLocked = true
			}
			ancFound := false
			for ai := range vb.ancestors {
				lookup, pos, ok := vb.ancestors[ai].blocks.resolveBlockLookup(currentBlock)
				if ok {
					block := ConsecutiveBlock{
						BlockPosition: i,
						StartBlock:    currentBlock,
						NumBlocks:     1,
						OffsetStart:   start,
						OffsetEnd:     end,
						ObjectID:      lookup.ObjectID,
						ChunkEpoch:    lookup.ChunkEpoch,
						ObjectOffset:  lookup.offsetAt(pos, vb.blockStride()),
						SeqNum:        lookup.seqNumAt(pos),
					}
					if blockRequests == 1 && vb.Cache.Config.Size != 0 {
						for ai := range vb.ancestors {
							vb.ancestors[ai].blocks.mu.RUnlock()
						}
						ancestor := vb.ancestors[ai]
						return vb.readInheritedBlock(ctx, ancestor.sourceVolumeName, ancestor.sourceVolumeUUID, ancestor.sourceVolumeNameHash, block, data)
					}
					ancestorConsBlocks[ai] = append(ancestorConsBlocks[ai], block)
					ancFound = true
					break
				}
			}
			if ancFound {
				continue
			}
			// ReadEntryRun's unresolved blocks correspond to "no own-volume,
			// base-map, or ancestor data for this block".
			zeroBlockErr = ErrZeroBlock
			if provided {
				clear(data[start:end])
			}
		}
	}

	if ancestorLocked {
		for ai := range vb.ancestors {
			vb.ancestors[ai].blocks.mu.RUnlock()
		}
	}

	// Fetch consecutive blocks from our own backend
	if len(consecutiveBlocks) > 0 {
		var ticket readAheadTicket
		ticket, err = vb.fetchConsecutiveBlocksFromBackend(ctx, consecutiveBlocks, data, stream)
		defer vb.readAhead.end(ticket)
		if err != nil {
			return nil, err
		}
	} else {
		// Served without touching the backend. The stream position still has to
		// advance, or the cached stretch looks like the end of the stream and
		// the request after it starts over.
		_, _, ticket := vb.planReadAhead(stream.block, stream.blockRequests, nil, false)
		defer vb.readAhead.end(ticket)
	}

	// Fetch blocks from the source volume's backend (snapshot fallback)
	if len(baseConsecutiveBlocks) > 0 {
		err = vb.fetchBaseBlocksFromBackend(ctx, vb.SourceVolumeName, vb.SourceVolumeUUID, vb.sourceVolumeNameHash, baseConsecutiveBlocks, data)
		if err != nil {
			return nil, err
		}
	}

	// Fetch blocks from ancestor snapshot layers
	for ai, anc := range vb.ancestors {
		if len(ancestorConsBlocks[ai]) == 0 {
			continue
		}
		if err = vb.fetchBaseBlocksFromBackend(ctx, anc.sourceVolumeName, anc.sourceVolumeUUID, anc.sourceVolumeNameHash, ancestorConsBlocks[ai], data); err != nil {
			return nil, err
		}
	}

	vb.cacheFetched(data, consecutiveBlocks)

	return data, zeroBlockErr
}

// fetchConsecutiveBlocksFromBackend fetches blocks from backend storage
// Used by both legacy and BlockStore read paths.
// stream, when set, names the guest request being served so the final run can
// be widened; see planReadAhead. Only the own-volume fetch passes it — a
// snapshot base or ancestor layer comes through here too, but is not where a
// guest's stream lives.
func (vb *VB) fetchConsecutiveBlocksFromBackend(ctx context.Context, consecutiveBlocks ConsecutiveBlocks, data []byte, stream *streamRequest) (ticket readAheadTicket, err error) {
	var consecutiveBlocksToRead ConsecutiveBlocks
	for i := 0; i < len(consecutiveBlocks); {
		// Extend the run while blocks stay contiguous within one chunk, then
		// resume from its end. Advancing the index is what stops an absorbed
		// block starting a run of its own, so no seen-set is needed.
		j := i + 1
		for j < len(consecutiveBlocks) &&
			consecutiveBlocks[j].StartBlock == consecutiveBlocks[j-1].StartBlock+1 &&
			consecutiveBlocks[j].ObjectID == consecutiveBlocks[j-1].ObjectID &&
			consecutiveBlocks[j].ChunkEpoch == consecutiveBlocks[j-1].ChunkEpoch {
			j++
		}
		numBlocks := j - i

		var seqNums []uint64
		if vb.EncryptionEnabled {
			seqNums = make([]uint64, numBlocks)
			for k := range numBlocks {
				seqNums[k] = consecutiveBlocks[i+k].SeqNum
			}
		}

		consecutiveBlocksToRead = append(consecutiveBlocksToRead, ConsecutiveBlock{
			BlockPosition: consecutiveBlocks[i].BlockPosition,
			StartBlock:    consecutiveBlocks[i].StartBlock,
			NumBlocks:     safecast.IntToUint16(numBlocks),
			OffsetStart:   consecutiveBlocks[i].OffsetStart,
			OffsetEnd:     consecutiveBlocks[i].OffsetEnd,
			ObjectID:      consecutiveBlocks[i].ObjectID,
			ChunkEpoch:    consecutiveBlocks[i].ChunkEpoch,
			ObjectOffset:  consecutiveBlocks[i].ObjectOffset,
			SeqNums:       seqNums,
		})
		i = j
	}

	readAheadExtra, readAheadSeqNums := 0, []uint64(nil)
	ticket = readAheadTicket{slot: -1}
	if stream != nil {
		readAheadExtra, readAheadSeqNums, ticket = vb.planReadAhead(stream.block, stream.blockRequests, consecutiveBlocksToRead, true)
	}

	return ticket, vb.fetchRuns(ctx, consecutiveBlocksToRead, data, readAheadExtra, readAheadSeqNums)
}

// readInheritedBlock serves a single resolved source block without fragmenting larger reads.
func (vb *VB) readInheritedBlock(ctx context.Context, volume string, uuid [4]byte, nameHash [32]byte, block ConsecutiveBlock, dst []byte) ([]byte, error) {
	origin := inheritedCacheOrigin{
		volume: volume, uuid: uuid, nameHash: nameHash,
		objectID: block.ObjectID, chunkEpoch: block.ChunkEpoch, offset: block.ObjectOffset,
	}
	data, ok := vb.Cache.getFrom(block.StartBlock, block.SeqNum, &origin)
	_, _, ticket := vb.planReadAhead(block.StartBlock, 1, nil, !ok)
	defer vb.readAhead.end(ticket)
	if ok {
		copy(dst, data)
		return dst, nil
	}
	if err := vb.fetchBaseBlocksFromBackend(ctx, volume, uuid, nameHash, ConsecutiveBlocks{block}, dst); err != nil {
		return nil, err
	}
	storedOrigin := origin
	vb.Cache.putFrom(block.StartBlock, block.SeqNum, dst, &storedOrigin)
	return dst, nil
}

// readBaseRun checks the chunk header and reads one run from a source volume
// into use, stopping before either call once ctx is done.
func (vb *VB) readBaseRun(ctx context.Context, sourceVolume string, cb ConsecutiveBlock, length uint32, use func([]byte) error) error {
	ref := types.ChunkRef{Epoch: cb.ChunkEpoch, ID: cb.ObjectID}
	if err := vb.checkChunkMagic(sourceVolume, ref, func(off, l uint32) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return vb.readChunkHeader(ctx, sourceVolume, ref, off, l)
	}); err != nil {
		return fmt.Errorf("ReadFrom source %s: %w", sourceVolume, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var used bool
	err := vb.readChunkVerified(ctx, sourceVolume, ref, cb.ObjectOffset, length, func(b []byte) error {
		used = true
		return use(b)
	})
	if err != nil && !used {
		return fmt.Errorf("ReadFrom source %s object %d: %w", sourceVolume, ref.ID, err)
	}
	return err
}

// fetchBaseBlocksFromBackend fetches blocks from the source volume's backend storage.
// Used by clone volumes to read blocks from the base or an ancestor snapshot layer.
// uuid and nameHash carry the encryption identity of the source volume; ignored on
// unencrypted volumes.
func (vb *VB) fetchBaseBlocksFromBackend(ctx context.Context, sourceVolume string, uuid [4]byte, nameHash [32]byte, consecutiveBlocks ConsecutiveBlocks, data []byte) error {
	if sourceVolume == "" {
		return fmt.Errorf("fetchBaseBlocksFromBackend: sourceVolume is empty")
	}
	var consecutiveBlocksToRead ConsecutiveBlocks
	for i := 0; i < len(consecutiveBlocks); {
		// Extend the run while blocks stay contiguous within one chunk, then
		// resume from its end. Advancing the index is what stops an absorbed
		// block starting a run of its own, so no seen-set is needed.
		j := i + 1
		for j < len(consecutiveBlocks) &&
			consecutiveBlocks[j].StartBlock == consecutiveBlocks[j-1].StartBlock+1 &&
			consecutiveBlocks[j].ObjectID == consecutiveBlocks[j-1].ObjectID &&
			consecutiveBlocks[j].ChunkEpoch == consecutiveBlocks[j-1].ChunkEpoch {
			j++
		}
		numBlocks := j - i

		var seqNums []uint64
		if vb.EncryptionEnabled {
			seqNums = make([]uint64, numBlocks)
			for k := range numBlocks {
				seqNums[k] = consecutiveBlocks[i+k].SeqNum
			}
		}

		consecutiveBlocksToRead = append(consecutiveBlocksToRead, ConsecutiveBlock{
			BlockPosition: consecutiveBlocks[i].BlockPosition,
			StartBlock:    consecutiveBlocks[i].StartBlock,
			NumBlocks:     safecast.IntToUint16(numBlocks),
			OffsetStart:   consecutiveBlocks[i].OffsetStart,
			OffsetEnd:     consecutiveBlocks[i].OffsetEnd,
			ObjectID:      consecutiveBlocks[i].ObjectID,
			ChunkEpoch:    consecutiveBlocks[i].ChunkEpoch,
			ObjectOffset:  consecutiveBlocks[i].ObjectOffset,
			SeqNums:       seqNums,
		})
		i = j
	}

	stride := vb.BlockSize
	if vb.EncryptionEnabled {
		stride += 16
	}

	for _, cb := range consecutiveBlocksToRead {
		vb.logger().DebugContext(ctx, "[READ] READING BASE BLOCK:", "startBlock", cb.StartBlock, "numBlocks", cb.NumBlocks, "sourceVolume", sourceVolume)

		consecutiveBlockOffset := uint32(cb.NumBlocks) * stride
		start := cb.BlockPosition * uint64(vb.BlockSize)
		end := start + uint64(cb.NumBlocks)*uint64(vb.BlockSize)

		if err := vb.readBaseRun(ctx, sourceVolume, cb, consecutiveBlockOffset, func(blockData []byte) error {
			expectedLen := int(consecutiveBlockOffset)
			if len(blockData) != expectedLen {
				return fmt.Errorf("ReadFrom source %s object %d: short read: got %d bytes, expected %d", sourceVolume, cb.ObjectID, len(blockData), expectedLen)
			}
			if vb.EncryptionEnabled {
				if err := vb.openChunkRun(blockData, cb, uuid, nameHash, data[start:end]); err != nil {
					return fmt.Errorf("base chunk decrypt source %s: %w", sourceVolume, err)
				}
				return nil
			}
			copy(data[start:end], blockData)
			return nil
		}); err != nil {
			return err
		}
	}

	return nil
}

// WriteBlockStore writes a block using the unified block store.
func (vb *VB) WriteBlockStore(block uint64, data []byte) (err error) {
	blockLen := uint64(len(data))

	if block*uint64(vb.BlockSize) > vb.GetVolumeSize() {
		return ErrRequestTooLarge
	}

	if block*uint64(vb.BlockSize)+blockLen > vb.GetVolumeSize() {
		return ErrRequestOutOfRange
	}

	if blockLen%uint64(vb.BlockSize) != 0 {
		return ErrRequestBlockSize
	}

	blockRequests := blockLen / uint64(vb.BlockSize)

	for i := range blockRequests {
		currentBlock := block + i
		start := i * uint64(vb.BlockSize)
		end := start + uint64(vb.BlockSize)

		// Write to BlockStore (returns seqNum)
		seqNum := vb.BlockStore.Write(currentBlock, data[start:end])

		// Also update main SeqNum for compatibility
		for {
			current := vb.SeqNum.Load()
			if seqNum <= current {
				break
			}
			if vb.SeqNum.CompareAndSwap(current, seqNum) {
				break
			}
		}

		// Also write to legacy Writes buffer for WAL compatibility
		vb.Writes.mu.Lock()
		blockCopy := make([]byte, vb.BlockSize)
		copy(blockCopy, data[start:end])
		vb.Writes.Blocks = append(vb.Writes.Blocks, Block{
			SeqNum: seqNum,
			Block:  currentBlock,
			Data:   blockCopy,
		})
		vb.Writes.mu.Unlock()
	}

	return nil
}

// FlushBlockStore flushes hot blocks using the BlockStore path.
func (vb *VB) FlushBlockStore() error {
	// Get all hot blocks from BlockStore
	hotBlocks := vb.BlockStore.GetHotBlocks()

	if len(hotBlocks) == 0 {
		return nil
	}

	flushed := make(map[uint64]uint64) // block -> seqnum
	successCount := 0

	for _, block := range hotBlocks {
		if err := vb.WriteWAL(block); err != nil {
			vb.logger().Error("ERROR FLUSHING:", "block", block.Block, "error", err)
			break
		}

		successCount++
		flushed[block.Block] = block.SeqNum
		// Transition to Pending in BlockStore
		vb.BlockStore.MarkPending(block.Block, block.SeqNum)
	}

	// Also update legacy Writes buffer for compatibility
	if len(flushed) > 0 {
		vb.Writes.mu.Lock()
		remaining := make([]Block, 0)
		for _, b := range vb.Writes.Blocks {
			if _, ok := flushed[b.Block]; !ok {
				remaining = append(remaining, b)
			}
		}
		vb.Writes.Blocks = remaining
		vb.Writes.mu.Unlock()

		// Append to pending backend writes for legacy compatibility
		vb.PendingBackendWrites.mu.Lock()
		vb.PendingBackendWrites.Blocks = append(vb.PendingBackendWrites.Blocks, hotBlocks...)
		vb.PendingBackendWrites.mu.Unlock()
	}

	if successCount < len(hotBlocks) {
		return fmt.Errorf("partial flush: %d of %d records flushed", successCount, len(hotBlocks))
	}

	return nil
}

// SyncBlockStoreFromLegacy synchronizes BlockStore state from legacy data structures
// Used during migration or recovery.
func (vb *VB) SyncBlockStoreFromLegacy() {
	// Sync from Writes
	vb.Writes.mu.RLock()
	for _, block := range vb.Writes.Blocks {
		vb.BlockStore.WriteWithSeqNum(block.Block, block.Data, block.SeqNum)
	}
	vb.Writes.mu.RUnlock()

	// Sync from PendingBackendWrites
	vb.PendingBackendWrites.mu.RLock()
	for _, block := range vb.PendingBackendWrites.Blocks {
		vb.BlockStore.WriteWithSeqNum(block.Block, block.Data, block.SeqNum)
		vb.BlockStore.MarkPending(block.Block, block.SeqNum)
	}
	vb.PendingBackendWrites.mu.RUnlock()

	// Sync from BlocksToObject. Each entry may cover a coalesced run of
	// several blocks; SetPersistedRange installs the whole run as one
	// extent instead of reverting it to one BlockStore entry per block.
	// seqNum 0 for every block is a pre-existing quirk of this legacy sync
	// path, kept as-is here.
	vb.BlocksToObject.mu.RLock()
	stride := vb.blockStride()
	vb.BlocksToObject.lookup.scan(func(lookup BlockLookup) bool {
		blocks := make([]uint64, lookup.NumBlocks)
		seqNums := make([]uint64, lookup.NumBlocks)
		for i := range blocks {
			blocks[i] = lookup.StartBlock + uint64(i)
		}
		vb.BlockStore.setPersistedRangeRef(blocks, types.ChunkRef{Epoch: lookup.ChunkEpoch, ID: lookup.ObjectID}, lookup.ObjectOffset, stride, seqNums)
		return true
	})
	vb.BlocksToObject.mu.RUnlock()

	// Sync sequence number
	vb.BlockStore.SetSeqNum(vb.SeqNum.Load())

	vb.logger().Info("BlockStore synchronized from legacy data structures",
		"blocks", vb.BlockStore.Count())
}

// GetBlockStoreStats returns statistics from the BlockStore.
func (vb *VB) GetBlockStoreStats() (reads, writes, cacheHits, cacheMiss uint64) {
	if vb.BlockStore == nil {
		return 0, 0, 0, 0
	}
	return vb.BlockStore.GetStats()
}
