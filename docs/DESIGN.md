# Viperblock Architecture

Viperblock is a high-performance, WAL-backed block storage engine that provides EBS-compatible volumes for [Spinifex](https://github.com/mulgadc/spinifex). It combines an in-memory write buffer, a write-ahead log on fast local storage, and batched chunk uploads to a pluggable backend (local filesystem, S3, or [Predastore](https://github.com/mulgadc/predastore)). Volumes are exposed to QEMU/KVM virtual machines via an nbdkit plugin over the NBD protocol.

---

## Table of Contents

1. [High-Level Architecture](#1-high-level-architecture)
2. [Data Model](#2-data-model)
3. [Write Path](#3-write-path)
4. [Read Path](#4-read-path)
5. [Write-Ahead Log (WAL)](#5-write-ahead-log-wal)
6. [Sharded WAL](#6-sharded-wal)
7. [Chunk Storage](#7-chunk-storage)
8. [Block Mapping](#8-block-mapping)
9. [Unified Block Store](#9-unified-block-store)
10. [Snapshots and Clones](#10-snapshots-and-clones)
11. [Storage Backends](#11-storage-backends)
12. [NBD Plugin](#12-nbd-plugin)
13. [NATS Integration](#13-nats-integration)
14. [Memory Management](#14-memory-management)
15. [Binary Formats](#15-binary-formats)
16. [Configuration Reference](#16-configuration-reference)
17. [File Structure](#17-file-structure)
18. [Encryption at Rest](#18-encryption-at-rest)
19. [References](#19-references)

---

# 1. High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                       QEMU/KVM Virtual Machine                              │
│                                                                             │
│   Guest OS sees /dev/vda (or /dev/sda) — a normal block device              │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      │ NBD Protocol
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                       nbdkit + viperblock plugin                            │
│                                                                             │
│   lib/nbdkit-viperblock-plugin.so                                           │
│   • PRead / PWrite / Zero / Trim / Flush                                    │
│   • Translates NBD requests into Viperblock Read/Write/Flush calls          │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                         Viperblock Engine                                    │
│                                                                             │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌───────────────┐   │
│  │ Write Buffer │  │  BlockStore  │  │  LRU Cache   │  │ Block Mapping │   │
│  │ (in-memory)  │  │ (16 shards)  │  │              │  │ (extents)     │   │
│  └──────┬───────┘  └──────────────┘  └──────────────┘  └───────────────┘   │
│         │                                                                   │
│  ┌──────▼───────┐  ┌──────────────┐                                        │
│  │     WAL      │  │ Sharded WAL  │   NVMe / fast local storage            │
│  │  (single)    │  │ (16 shards)  │                                        │
│  └──────┬───────┘  └──────┬───────┘                                        │
│         │                 │                                                 │
│  ┌──────▼─────────────────▼──┐                                             │
│  │   Chunk Consolidation     │   Dedup → Sort → Pack into 4 MB chunks      │
│  └──────────────┬────────────┘                                             │
│                 ▼                                                           │
│  ┌──────────────────────────────────────────────────────────────────┐       │
│  │                    Storage Backend                               │       │
│  │  ┌──────────┐   ┌──────────┐   ┌──────────────────────────┐     │       │
│  │  │   File   │   │  Memory  │   │  S3 (Predastore / AWS)   │     │       │
│  │  └──────────┘   └──────────┘   └──────────────────────────┘     │       │
│  └──────────────────────────────────────────────────────────────────┘       │
└─────────────────────────────────────────────────────────────────────────────┘
```

## Component Overview

| Component | Purpose |
|-----------|---------|
| **Write Buffer** | In-memory block cache for fast write acknowledgment |
| **WAL** | Durability layer on fast local storage (NVMe recommended) |
| **Chunk Consolidation** | Deduplicates and packs WAL entries into 4 MB chunk files |
| **Block Mapping** | Extent-based index mapping logical blocks to chunk file + offset |
| **Unified Block Store** | O(1) sharded index tracking block state across all lifecycle phases |
| **LRU Cache** | Caches clean blocks read from the backend. Split into up to 64 shards by block, each with its own recency, so eviction is approximately LRU across the cache |
| **Storage Backend** | Pluggable durable storage (file, memory, S3) |
| **NBD Plugin** | Exposes volumes as network block devices for QEMU/KVM |

---

# 2. Data Model

## Constants

| Constant | Value | Description |
|----------|-------|-------------|
| Block size | 4 KB (4,096 bytes) | Standard filesystem/disk alignment |
| Chunk size | 4 MB (4,194,304 bytes) | Batched upload unit (`ObjBlockSize`) |
| Flush interval | 5 seconds | Write buffer → WAL flush period |
| Flush size | 64 MB | Write buffer → WAL flush threshold |
| WAL sync interval | 200 ms | Periodic `fsync` for WAL durability |
| Index shards | 16 | Block store sharding factor (power of 2) |
| Arena slab size | 4 MB | Bump-pointer allocator slab |

## Block Lifecycle

Every block passes through a well-defined state machine:

```
                Write()
                  │
                  ▼
┌─────────┐   ┌─────────┐   Flush()    ┌─────────────┐   Consolidate   ┌─────────────┐
│  Empty  │──▶│   Hot   │────────────▶│   Pending   │──────────────▶│  Persisted  │
│ (never  │   │ (memory │              │ (WAL'd,     │               │ (on backend │
│ written)│   │  only)  │              │  awaiting   │               │  storage)   │
└─────────┘   └─────────┘              │  upload)    │               └──────┬──────┘
                                       └─────────────┘                      │
                                                                     Read from
                                                                      backend
                                                                            │
                                                                     ┌──────▼──────┐
                                                                     │   Cached    │
                                                                     │ (LRU copy)  │
                                                                     └─────────────┘
```

| State | Description |
|-------|-------------|
| `Empty` | Block has never been written; reads return zeros |
| `Hot` | In the write buffer, not yet WAL'd |
| `Pending` | Flushed to WAL, awaiting chunk consolidation and backend upload |
| `Persisted` | Stored on the backend; block mapping records its location |
| `Cached` | Clean copy loaded from backend into the LRU cache |

---

# 3. Write Path

```
Client Write(block, data)
        │
        ▼
┌─────────────────────────────────────────────┐
│  1. Assign monotonic sequence number        │
│  2. Store in BlockStore as Hot              │
│  3. Return immediately (fast ack)           │
└──────────────────┬──────────────────────────┘
                   │
           FlushInterval (5s)
           or FlushSize (64 MB)
                   │
                   ▼
┌─────────────────────────────────────────────┐
│  4. Flush(): write Hot blocks to WAL        │
│     - Write WAL header + block records      │
│     - Mark blocks as Pending                │
│  5. WAL syncer fsyncs every 200ms           │
└──────────────────┬──────────────────────────┘
                   │
            WAL accumulates
                   │
                   ▼
┌─────────────────────────────────────────────┐
│  6. WriteWALToChunk(): consolidate          │
│     - Read WAL file, validate checksums     │
│     - Deduplicate (highest SeqNum wins)     │
│     - Sort blocks by block number           │
│     - Pack into 4 MB chunk files            │
│     - Upload chunks to backend              │
│     - Update BlocksToObject mapping         │
│     - Mark blocks as Persisted              │
└─────────────────────────────────────────────┘
```

The write path prioritizes latency: writes are acknowledged as soon as data reaches the in-memory buffer. Durability is layered — the WAL ensures crash recovery, and chunk consolidation moves data to durable backend storage.

---

# 4. Read Path

```
Client Read(block)
        │
        ▼
┌─────────────────────────────────────────────┐
│  1. Check UnifiedBlockStore (O(1) lookup)   │
│     ├─ Hot/Pending/Cached → return data     │
│     └─ Persisted → need backend fetch       │
└──────────────────┬──────────────────────────┘
                   │ (Persisted)
                   ▼
┌─────────────────────────────────────────────┐
│  2. Lookup BlocksToObject                   │
│     → ObjectID + ObjectOffset               │
│                                             │
│  3. If not found, check BaseBlockMap        │
│     (for snapshot clones — reads fall       │
│      through to source volume)              │
└──────────────────┬──────────────────────────┘
                   │
                   ▼
┌─────────────────────────────────────────────┐
│  4. Backend.Read(objectID, offset, length)  │
│  5. Cache result in LRU (Cached state)      │
│  6. Return data                             │
└─────────────────────────────────────────────┘
```

Reads check the fastest storage tier first (memory), then fall through to the backend. For snapshot clones, an additional `BaseBlockMap` lookup provides copy-on-write semantics without duplicating data.

---

# 5. Write-Ahead Log (WAL)

The WAL provides crash durability for writes that have left the in-memory buffer but have not yet been consolidated into chunk files on the backend.

## WAL File Format

```
┌───────────────────────────────────────────────────────────────┐
│                        WAL Header (18 bytes)                   │
├───────────┬───────────┬────────────┬──────────────────────────┤
│ Magic (4) │ Version(2)│ BlockSize(4)│ Timestamp (8)           │
│  "VBWL"   │ uint16 BE │ uint32 BE  │ uint64 BE (Unix seconds)│
└───────────┴───────────┴────────────┴──────────────────────────┘
┌───────────────────────────────────────────────────────────────┐
│                   Block Record (28 bytes + data)               │
├──────────────┬──────────────┬──────────────┬──────────────────┤
│ SeqNum (8)   │ BlockNum (8) │ BlockLen (8) │ CRC32 (4)        │
│ uint64 BE    │ uint64 BE    │ uint64 BE    │ uint32 BE        │
├──────────────┴──────────────┴──────────────┴──────────────────┤
│                     Block Data (BlockLen bytes)                │
└───────────────────────────────────────────────────────────────┘
│                         ... more block records                 │
```

All multi-byte fields are big-endian. Each block record includes a CRC32 checksum for integrity verification during WAL replay and chunk consolidation.

## WAL Lifecycle

1. **Open**: A new WAL file for `{volume}/wal/chunks/wal.{walNum:08d}.bin` is built in `wal/chunks/.staging/`. Its header is written and synced there, then it is linked to its final name, which fails if the name exists; the staged name is removed and the staging directory synced, and the WAL directory is synced. On the first open of a volume, stale staging files are removed first, and every directory that holds an entry on the resolved path to the WAL directory is synced too. A failed step fails the open and removes the names it made
2. **Write**: `Flush()` appends block records from the write buffer
3. **Sync**: A background goroutine calls `fsync` every 200ms if the dirty flag is set
4. **Rotate**: `WriteWALToChunk()` syncs the current file, then opens the next generation as in step 1 (the WAL directory only). A failed step fails the rotation and keeps the current generation active; if removing the new name also fails, later rotations are refused until a restart, whose recovery removes the leftover header-only file
5. **Consolidate**: The rotated-out generation is read, deduplicated, and packed into chunks
6. **Reclaim**: Once a durable map naming the generation's blocks exists, and the sequence counter that numbered them is durable, its local file is unlinked. For a format-1 volume that map is the live checkpoint; for a format-2 volume it is the newest committed head, its base and the deltas it names (see "Format 2: heads, deltas and bases" below)

Step 6 waits for the checkpoint rather than following the upload directly.
Consolidation makes a block's *data* durable as a backend chunk; it does not make the *map* from logical block to chunk durable, and during normal operation the live checkpoint is the only durable copy of that map.
Between the two the local WAL is the only record of where the block went, so unlinking there leaves the chunk intact on the backend with nothing pointing at it, and the block reads back as never written.

The counter is the second condition because the generation recorded it too.
`parseBlockCheckpoint` raises `SeqNum` to the highest the checkpoint names, so a current reader needs nothing else, but a reader that takes the counter from `VBState` alone would reissue numbers the reclaimed generation had already used, and `classifyRun` discards a re-numbered write as superseded.
Unencrypted volumes therefore persist `VBState` before the unlink, skipping it when the counter has not moved since the last state that reached both the local file and the backend.
A host attaching the volume with no local copy reads the backend one, so a push that failed has to be retried by the next drain rather than skipped.
Encrypted volumes do not: `LoadState` restarts them at the persisted high-water and `reserveSeqNum` commits each new window durably before publishing it, so their counter already outlives any generation.

## WAL Recovery

On startup, `RecoverLocalWALs()` scans for unconsolidated WAL files:

1. Read each WAL file, validate headers and checksums
2. Replay valid block records into the block store
3. Rebuild the in-memory state from recovered blocks
4. Resume normal operation with consolidated state

A format-2 volume commits the replay as a delta and head, and removes the replayed files only once that commit is durable; a failed commit fails the open and keeps them.

A record that cannot be read in full, or that fails its AEAD or CRC check, fails recovery and keeps every WAL file.
There is one exception, and only the NBD plugin open uses it, through `RecoverLocalWALsCutTornTail()`, because it holds the volume lock.
A kill of the writer during an append leaves a part of one record at the end of the newest WAL generation, and no flush that covers that record returned.
After recovery has read every file, it truncates such a file to its last record boundary, logs a warning with the volume, file, record index, sequence and bytes cut, and replays the whole records.
The newest generation is the highest number among the files that are not shorter than the header; each shard of that generation is eligible.
A partial record in an older generation, a bad record in any position and a bad header stay fatal, and `RecoverLocalWALs()` stays strict for every other caller.

---

# 6. Sharded WAL

The sharded WAL reduces write contention by splitting the WAL into 16 independent files, each with its own mutex. This eliminates lock contention when concurrent writes target different blocks.

```
                      Write(blockNum, data)
                              │
                              ▼
                    shardID = blockNum & 0xF
                              │
               ┌──────────────┼──────────────┐
               ▼              ▼              ▼
        ┌──────────┐   ┌──────────┐   ┌──────────┐
        │ Shard 0  │   │ Shard 1  │   │ Shard N  │
        │ (mutex)  │   │ (mutex)  │   │ (mutex)  │
        │ wal.shard│   │ wal.shard│   │ wal.shard│
        │ _00.bin  │   │ _01.bin  │   │ _15.bin  │
        └──────────┘   └──────────┘   └──────────┘
               │              │              │
               └──────────────┼──────────────┘
                              ▼
                   Consolidation merges all
                   shards into unified 4 MB
                   chunk files
```

| Property | Value |
|----------|-------|
| Shard count | 16 (matches UnifiedBlockStore shard count) |
| Shard routing | `blockNum & 0xF` (bitwise AND with mask) |
| Lock granularity | Per-shard mutex (zero contention between shards) |
| Dirty tracking | Per-shard dirty flag for selective `fsync`; a flush skips a shard that is clean, has no sync in flight and no failed rollback |
| Flush scheduling | Shard groups append in parallel and the kept shards sync in parallel; the last of each runs on the caller. A flush with one shard group starts no append goroutine; one with at most one kept shard starts no sync goroutine |
| File path | `{volume}/wal/chunks/wal.{walNum:08d}.shard_{shardID:02d}.bin` |

During consolidation, `WriteShardedWALToChunk()` reads all 16 shards, merges them, deduplicates by sequence number, and produces unified chunk files identical to the single-file WAL path.

A shard record is the single-file WAL record (`VBWE`, AEAD-sealed, on an encrypted volume; `VBWL` with a CRC32 otherwise), and drain and recovery decode both with the same reader. Three rules keep an acknowledged write recoverable:

- **Torn append.** A short or failed shard append is truncated back to the last record boundary. If the truncate fails, the shard refuses every later append and every flush.
- **Rotation.** Rotation holds the flush lock, syncs every shard of the current generation, creates and headers every file of the next one (exclusively; a leftover file that holds records fails the rotation), syncs the directory path up to the WAL base, and only then swaps the generation in. Any failure leaves the current generation installed.
- **Encrypted volumes.** The `ShardedWAL` flag is never persisted for an encrypted volume, and a persisted one is ignored, so the plugin's `shardwal` setting is the only choice. **Rollback:** before an older build starts on a host, set `shardwal = false` and reopen each volume once with this build, which replays the shards into chunks.

---

# 7. Chunk Storage

WAL entries are consolidated into 4 MB chunk files for efficient backend storage.

## Chunk File Format

```
┌───────────────────────────────────────────────────────────────┐
│                      Chunk Header (10 bytes)                   │
├───────────┬───────────┬───────────────────────────────────────┤
│ Magic (4) │ Version(2)│ BlockSize (4)                          │
│  "VBCH"   │ uint16 BE │ uint32 BE                              │
└───────────┴───────────┴───────────────────────────────────────┘
┌───────────────────────────────────────────────────────────────┐
│                Block Data (sequential, packed)                  │
│                                                                │
│  Block 0 data (4096 bytes)                                     │
│  Block 1 data (4096 bytes)                                     │
│  Block 2 data (4096 bytes)                                     │
│  ...                                                           │
│  Block N data (4096 bytes)                                     │
│                                                                │
│  Total ≤ 4 MB (ObjBlockSize)                                   │
└───────────────────────────────────────────────────────────────┘
```

## Consolidation Process

1. **Read WAL**: Parse all block records, validate CRC32 checksums
2. **Deduplicate**: For blocks written multiple times, the highest sequence number wins
3. **Sort**: Order blocks by block number for sequential access patterns
4. **Pack**: Fill 4 MB chunk buffers with sorted block data
5. **Upload**: Write chunk files to the backend via `Backend.Write()`
6. **Index**: Update `BlocksToObject` mapping with extent entries

Chunk files are stored at `{volume}/chunks/chunk.{objectId:08d}.bin` and are immutable once written.

## Chunk Garbage Collection

A chunk holds many blocks (`ObjBlockSize`, multi-MB) behind one `BlockLookup` entry per logical block (`ObjectID` field). Overwriting a block repoints its map entry at a new chunk; the old chunk is left on the backend. A chunk is **wholly unreferenced** once no live map entry names its `ObjectID` anywhere — every block it ever held has been superseded. Because chunk IDs are minted from a monotonic counter (`vb.ObjectNum`) and never reused, once a chunk is wholly unreferenced it stays that way for the rest of the volume's life: no future write can ever re-reference it. Chunk GC deletes exactly this class of object. A chunk that is only partly live is not deleted; compaction (below) moves its live blocks out, so a later sweep can delete it.

**Reference tracking.** `VB` maintains `gcRefcount map[uint64]uint64`, one entry per chunk `ObjectID` currently named by at least one `BlockLookup`, counting how many block entries name it. `createChunkFile` increments the new chunk's count and decrements the superseded chunk's count for every block it repoints; a count reaching zero marks the chunk swept-candidate (the entry is left in the map at zero rather than deleted, so a sweep can find it). `parseBlockCheckpoint` rebuilds this table from scratch on every checkpoint load, so it is always derivable from the current live map and needs no separate persistence. Only maintained when `GCEnabled` is true.

**Sweep timing.** (A format-2 volume adds the deferral and the higher-epoch check described under "Format 2: heads, deltas and bases".) Deleting a chunk is only safe once the durable checkpoint that stops referencing it has landed — otherwise a crash regresses recovery to an older checkpoint that still points at a now-deleted chunk. The sweep therefore only ever runs immediately after a successful `SaveLiveCheckpointCtx` (as the last step of `DrainToBackendCtx`), never from `createChunkFile` (which runs under the parallel chunk-upload pool and cannot see a checkpoint-durable, coalesced view of the map — the same reason per-chunk live-checkpoint writes were removed from that path). It runs from the existing chunk-uploader goroutine on its own `GCInterval` ticker (default 5 minutes, decoupled from the 30-second `ChunkUploadInterval`; `<= 0` disables the periodic sweep). `Close` does not sweep: a detach never waits for reclaim work, and the next open's GC deletes what this one left. Every GC loop checks its context, so `StopChunkGC` waits for at most one backend request. A sweep deletes at most `DefaultGCDeletesPerSweep` (10,000) chunks and logs the rest as `deferred` for the next sweep.

**Compaction.** After a sweep that is allowed to delete, the same GC pass compacts. It selects chunks under a quarter live (`compactLiveDivisor`) and older than `compactMinAge` (1 hour), walking block addresses from a cursor. It reads their live blocks, packs them into new chunks, and paces the work at `CompactMaxBytesPerSec` (plugin key `compact_max_bytes_per_sec`, default 1 MiB/s). It drops a final partial chunk under a quarter full, unless that chunk empties at least two sources.
- Each new chunk is written create-only (`If-None-Match: *`), only while this instance owns the volume's head, and the pass checks for a newer lease holder after each write.
- Each block moves by compare-and-set: if a write repointed the block during the pass, the write wins and the copy is dropped (`lostRace`).
- The sources then have refcount zero, and a later sweep deletes them under all the guards below. Compaction never deletes anything itself.

**Watermark clamp.** A sweep captures `watermark := vb.ObjectNum.Load()` once, at mark time, and only considers `ObjectID < watermark`. A chunk minted after that point is structurally excluded, without needing a mutex between writers and the sweep: unreferenced-is-terminal means a chunk that was live at mark time is still correctly excluded (nonzero refcount) at sweep time, and a chunk minted after mark time fails the watermark check outright.

**The snapshot-ancestry hazard.** Snapshots do not copy data — `CreateSnapshot` freezes a checkpoint that references the source volume's existing chunks in place, and clone reads fetch those chunks directly from the source volume's prefix. A GC that only consults the live map would delete exactly the chunks a snapshot (or any clone/AMI descended from it) still needs the moment the source volume supersedes them — silent, cross-volume data loss. These guards close this:

- **Own-prefix only, structurally.** `Backend.Delete` has no `DeleteTo`/`DeleteFrom` cross-volume form; the interface makes it impossible for a volume to delete another volume's chunk, by construction.
- **Snapshot view.** A sweep lists every top-level `snap-*` prefix (snapshots are not nested under the source volume's prefix) and reads each `config.json` (via `StateBody`, which needs no decryption key) to compare `SourceVolumeName` (`gcSnapshotPins`). The view is rebuilt on the first sweep, when this instance takes a snapshot, and when the volume marker moves; snapshot IDs already read are not read again. A read or parse failure skips the sweep and caches nothing.
- **Intent record and volume marker.** `CreateSnapshot` and `CopySnapshotMeta` write `snap-<id>/snapshots.marker` (the intent record, naming the source volume) and then `{volumeName}/snapshots.marker`, both *before* they read the map they freeze. A prefix with no `config.json` whose intent record names this volume is a snapshot in progress: the sweep skips. A volume marker with no `SourceVolumeName` field comes from a writer that writes no intent record; if the snapshot it names has no `config.json`, the sweep skips too. A non-owning instance (the daemon) loads the live map again after the marker, so the frozen map is newer than the marker. Two calls for one snapshot ID are serialised, and the second returns the first.
- **Last check.** Just before the deletes, the sweep reads the volume marker again and stops if it moved. A snapshot is only endangered if it freezes a map *older* than the live checkpoint the candidates came from; such a snapshot wrote its intent record and marker before it read that map. If the marker write came after the sweep's view was built, this check sees it; if before, the view's listing saw the intent record. A chunk absent from the live map never returns to it, so a snapshot that freezes a newer map cannot name a candidate.

What a sweep does with a snapshot of this volume depends on `VB.GCSnapshotReclaim` (plugin key `gc_snapshot_reclaim`, default off):
- **Off:** any committed snapshot of the volume, or a moved marker, latches GC off for the instance. Turn reclaim on only when every snapshot writer of the volume writes the intent record.
- **On:** the sweep reads each own snapshot's checkpoint once and never deletes a chunk its own section names; a moved marker makes the next sweep rebuild the view. Pins only grow within a process: a deleted snapshot stops pinning when the volume is next opened. A snapshot of a clone can name this volume's chunks through its flat section; those chunks are also in the snapshot the clone came from, which pins them while it exists.

**Snapshot chains: the caller contract.** A clone, a snapshot of that clone and every level below it read chunks of each ancestor volume. GC keeps them safe only if the caller keeps two rules. Spinifex refuses the deletes that break them (`InvalidSnapshot.InUse` and `VolumeInUse`), but two races can still break them there: a snapshot of a volume that is already being deleted, and a clone created while its source snapshot is being deleted.
- A snapshot stays while a volume made from it exists.
- A volume stays while it has snapshots.

Together these delete a chain from the bottom up, so while any node below a volume exists, a committed snapshot of that volume exists and names every chunk the node inherits from it: GC on the volume is latched off (reclaim off) or pins those chunks (reclaim on). A caller that breaks either rule loses data, with GC or without it: a deleted volume takes its chunks with it, and a deleted base snapshot leaves its clones unable to open. `TestSnapshotChainGC_*` proves the rules for a three-deep chain in both modes.

`VB.GCEnabled` remains opt-in for a caller that builds a `VB` directly; the nbdkit plugin's `gc_enabled` defaults to `true`, and Spinifex always passes it explicitly.

**Numbered-checkpoint floor.** `LoadLiveCheckpointCtx` falls back to the older, numbered checkpoint (`checkpoints/blocks.%08d.bin`) when the live checkpoint is unreadable. That numbered checkpoint references chunks that may already be zero-refcount in the current live map. `ensureGCFloor` reads the current `WallNum`'s numbered checkpoint once per process lifetime and sets `GCFloor` to one past its highest referenced `ObjectID`, so GC never deletes anything that fallback path could still need. Net candidate predicate: **`GCFloor <= ObjectID < watermark` AND `refcount == 0`**.

`Reset()` (which re-issues `ObjectID` 0) latches GC off permanently for the instance it runs on, since it breaks the rule that chunk IDs are never reused.

---

# 8. Block Mapping

Viperblock uses an extent-based block mapping inspired by ext4 extents. Instead of storing a separate entry per block, consecutive blocks in the same chunk are merged into a single extent.

```go
type BlockLookup struct {
    StartBlock   uint64  // First logical block in the extent
    NumBlocks    uint16  // Number of consecutive blocks
    ObjectID     uint64  // Chunk file containing the data
    ObjectOffset uint32  // Byte offset within the chunk file
}
```

## Extent Example

If blocks 100–109 are stored consecutively starting at offset 10 in chunk 5:

```
BlockLookup{
    StartBlock:   100,
    NumBlocks:    10,
    ObjectID:     5,
    ObjectOffset: 10,
}
```

A single extent entry replaces 10 individual block entries, reducing memory usage and improving lookup efficiency.

## Format 2: heads, deltas and bases

A volume whose `VBState` records `MapFormat: 2` persists its map as a chain rather than one checkpoint object. Every volume this build creates is format 2; a format-1 volume converts while it runs ("Conversion" below). `VBState` decides the format, so an open reads nothing extra to choose a loader:

| Object | Written | Holds |
| --- | --- | --- |
| `map/delta.<epoch>.<id>` | Every drain that installed a run | Only the runs that drain installed, in install order |
| `map/base.<epoch>.<id>` | In the background, once the deltas above the last base reach its size (at least 256 KiB), 512 deltas accumulate, or an hour passes with any delta | The whole map, from a copy-on-write snapshot taken in the same critical section as the delta it covers |
| `map/head.<epoch>.<n>` | After each delta or base, as the commit point; never overwritten | The base and the exact deltas above it, each with its size and CRC32C |

Runs are varint-encoded against the previous record, and every block keeps its own sequence number. Each object carries its kind, volume name, epoch and id under one CRC32C.

- **Epochs.** `epoch` is the launch's lease epoch, passed to nbdkit as `lease_epoch`. An open fails if the newest head's epoch is not below its own, and it commits `head.<epoch>.0` over the loaded map before recovery or guest IO.
- **Commit.** A failed or ambiguous delta or head write commits nothing; the batch merges into the next commit under new names.
- **Open.** The newest head by `(epoch, n)` is found by listing `map/` and then probing forward with single-key reads. A missing or corrupt object fails the open; an older head is never used instead.
- **Deletes.** Pruning after a base keeps one generation back. A dropped map object, or a chunk GC finds at zero references, is deleted no sooner than `2 × volumeLeaseTTL` (90 s) later, and only after a listing finds no head of a higher epoch. A writer that finds one deletes nothing, fences itself and fails further writes.
- **v1 keys.** Both `blocks.live.bin` and the numbered checkpoint at the volume's `BlockToObjectWALNum` hold a stub with magic `VBMF`, which every v1 parser rejects, so a build that does not read format 2 fails closed. Format 2 never writes either key again, never writes a local numbered checkpoint, and does not read them on open.
- **Conversion.** A format-1 volume opened with a lease epoch converts by its own writer. An ordinary drain snapshots the map copy-on-write and writes it in the background as a base and `head.<epoch>.0`, while v1 drains continue. The next ordinary drain after that is durable, never a close's final drain, flips: it writes the installs since the snapshot as a delta and head instead of a v1 checkpoint, then `VBState` with `MapFormat: 2`, which is the flip. That write is retried while unacknowledged, and until it lands every commit fails and keeps its WAL; the engine never writes a v1 checkpoint again. The stubs follow. A failure before the `VBState` write leaves the volume format 1. A v1 loader that finds the stub at `blocks.live.bin` under a `VBState` saying format 1 loads format 2 and the claim rewrites `VBState`. Every open logs its map format; the flip logs `map converted to format 2`.
- **Creation.** A volume is created once `VBState` records `MapCommitted`, which is set only after a head is durable; an encrypted volume writes `VBState` earlier, when it reserves sequence numbers, so `VBState` alone does not mean created. A seeded create publishes no head until its seed commits as the base. Every head carries the creation epoch `VBState` records as `MapCreationEpoch`, and an open whose newest head carries another fails closed.
- **Reconnect.** A later connection to the same nbdkit process resumes its epoch's heads, starting its counters at the previous connection's, so a write that connection sent is never renumbered.
- **Stopping.** Close and Detach cancel background bases, prunes and deletes without waiting; publication and deletes check for it under the commit lock, so nothing is published after they return.

## Format 1: the block checkpoint

A format-1 volume persists the whole map as one checkpoint object, `checkpoints/blocks.live.bin` after every drain and `checkpoints/blocks.{n:08d}.bin` at Close:

```
┌───────────────────────────────────────────────────────────────┐
│              Checkpoint Header (14 bytes)                      │
├───────────┬────────────┬──────────────────────────────────────┤
│ Magic (4) │ Version (2)│ Timestamp (8)                         │
│  "VBWB"   │ uint16 BE  │ uint64 BE, Unix seconds               │
└───────────┴────────────┴──────────────────────────────────────┘
┌───────────────────────────────────────────────────────────────┐
│              Record (34 bytes, one per mapped block)           │
├────────────┬────────────┬───────────┬───────────┬──────────┬──┤
│StartBlock 8│NumBlocks 2 │ObjectID 8 │ObjOffset 4│ SeqNum 8 │CRC32 4│
│ uint64 BE  │ always 1   │ uint64 BE │ uint32 BE │uint64 BE │IEEE│
└────────────┴────────────┴───────────┴───────────┴──────────┴──┘
```

Runs are expanded on write, so the checkpoint is 34 bytes per mapped block whatever was written. On open, `LoadLiveCheckpoint()` parses it to rebuild the `BlocksToObject` index, falling back to the numbered checkpoint when no live one exists.

---

# 9. Unified Block Store

The `UnifiedBlockStore` provides O(1) block lookups with 16-way sharded locking. It consolidates all block state tracking into a single data structure, replacing separate maps for hot, pending, persisted, and cached blocks.

```
┌─────────────────────────────────────────────────────────────────┐
│                    UnifiedBlockStore                             │
│                                                                 │
│  shardID = blockNum & 0xF                                       │
│                                                                 │
│  ┌──────────┐ ┌──────────┐ ┌──────────┐     ┌──────────┐      │
│  │ Shard 0  │ │ Shard 1  │ │ Shard 2  │ ... │ Shard 15 │      │
│  │ (RWMutex)│ │ (RWMutex)│ │ (RWMutex)│     │ (RWMutex)│      │
│  │          │ │          │ │          │     │          │      │
│  │ map[     │ │ map[     │ │ map[     │     │ map[     │      │
│  │  uint64  │ │  uint64  │ │  uint64  │     │  uint64  │      │
│  │  ]*Block │ │  ]*Block │ │  ]*Block │     │  ]*Block │      │
│  │  Entry   │ │  Entry   │ │  Entry   │     │  Entry   │      │
│  └──────────┘ └──────────┘ └──────────┘     └──────────┘      │
│                                                                 │
│  Atomic counters: Reads, Writes, CacheHits, CacheMiss,         │
│                   HotReads, PendReads, BackendReads              │
└─────────────────────────────────────────────────────────────────┘
```

Each `BlockEntry` tracks:

```go
type BlockEntry struct {
    SeqNum       uint64     // Monotonic write sequence number
    State        BlockState // Empty | Hot | Pending | Persisted | Cached
    Data         []byte     // Block data (nil for Persisted state)
    ObjectID     uint64     // Chunk file ID (Persisted state)
    ObjectOffset uint32     // Offset within chunk (Persisted state)
}
```

State transitions are explicit: `Write()` → Hot, `MarkPending()` → Pending, `MarkPersisted()` → Persisted, `Cache()` → Cached. The block store never allows backward transitions.

---

# 10. Snapshots and Clones

Viperblock supports point-in-time snapshots and copy-on-write volume clones, enabling EBS-compatible `CreateSnapshot` and `CreateVolume` (from snapshot) operations.

## CreateSnapshot

```
CreateSnapshot(snapshotID)
        │
        ▼
┌─────────────────────────────────────────────┐
│  1. Flush all Hot blocks to WAL             │
│  2. Consolidate WAL → chunk files           │
│  3. Serialize BlocksToObject mapping        │
│     → checkpoint file on backend            │
│  4. Write SnapshotState metadata            │
│     → config.json on backend                │
│  5. Return SnapshotState                    │
└─────────────────────────────────────────────┘
```

No data is copied. The snapshot records a frozen reference to the source volume's existing chunk files plus a block-to-object checkpoint.

```go
type SnapshotState struct {
    SnapshotID       string
    SourceVolumeName string
    SeqNum           uint64
    ObjectNum        uint64
    BlockSize        uint32
    ObjBlockSize     uint32
    BlockCount       uint64
    CreatedAt        time.Time
}
```

## Copy-on-Write Clones

`OpenFromSnapshot()` creates a new volume backed by the snapshot's block map:

```
Clone Volume Read(block)
        │
        ▼
  ┌─ Check clone's own BlocksToObject
  │   (writes since clone creation)
  │
  ├─ Found → read from clone's chunks
  │
  └─ Not found → check BaseBlockMap
                   (frozen snapshot mapping)
                        │
                        ▼
              Read from source volume's
              chunk files (no data copy)
```

Writes always go to the clone's own storage. Only blocks that have been overwritten since cloning consume additional space.

---

# 11. Storage Backends

All backends implement the `Backend` interface:

```go
type Backend interface {
    Init() error
    Open(fname string) error
    Read(fileType FileType, objectId uint64, offset uint32, length uint32) ([]byte, error)
    Write(fileType FileType, objectId uint64, headers *[]byte, data *[]byte) error
    ReadFrom(volumeName string, fileType FileType, objectId uint64, offset uint32, length uint32) ([]byte, error)
    WriteTo(volumeName string, fileType FileType, objectId uint64, headers *[]byte, data *[]byte) error
    Sync()
    GetBackendType() string
    SetConfig(config any)
}
```

`ReadFrom` / `WriteTo` enable cross-volume operations required for snapshot clones (reading the source volume's chunks from a different volume context).

## File Backend

Local filesystem storage. Chunks are stored as individual files:

```
{baseDir}/{volumeName}/chunks/chunk.00000001.bin
{baseDir}/{volumeName}/wal/chunks/wal.00000001.bin
{baseDir}/{volumeName}/checkpoints/blocks.00000001.bin
{baseDir}/{volumeName}/config.json
```

Suitable for development, testing, and single-node deployments.

## Memory Backend

In-memory storage for unit tests and benchmarks. All data is lost on process exit.

## S3 Backend

Stores chunks in any S3-compatible object storage. Designed to work with [Predastore](https://github.com/mulgadc/predastore) as part of the Spinifex stack, but compatible with AWS S3 or other implementations.

A chunk PUT carries the CRC64NVME of its body in `x-amz-checksum-crc64nvme` and the header `X-Spinifex-Ebs: true`, on a plain body with `UNSIGNED-PAYLOAD`. Predastore then checks the chunk with that checksum and computes no MD5, because nothing reads a chunk's ETag; its ETag is not an MD5. Any endpoint must accept both headers: AWS S3 verifies the checksum and ignores the second header. Checkpoints, snapshot markers and config are sent without either.

Key optimizations:
- **HTTP/2**: Connection multiplexing reduces TLS handshake overhead
- **Connection pooling**: 200 max idle connections per host, 120s idle timeout
- **TLS session resumption**: LRU cache of 256 sessions
- **Timeouts**: TLS handshake 10s, response header 60s, expect-continue 1s
- **Self-signed cert support**: For on-premise Predastore deployments

---

# 12. NBD Plugin

Viperblock volumes are exposed to QEMU/KVM via an [nbdkit](https://gitlab.com/nbdkit/nbdkit) plugin compiled as a CGO shared library.

```
QEMU VM
  │
  │ NBD protocol (TCP or Unix socket)
  ▼
nbdkit server
  │
  │ Plugin API
  ▼
lib/nbdkit-viperblock-plugin.so
  │
  │ Go function calls
  ▼
Viperblock engine
```

The plugin implements the full nbdkit interface:

| Operation | Description |
|-----------|-------------|
| `PRead` | Read data at offset → `vb.ReadAt()` |
| `PWrite` | Write data at offset → `vb.WriteAt()` |
| `Flush` | Flush write buffer + WAL → `vb.Flush()` |
| `Zero` | Write zeros to a range |
| `Trim` | Discard a block range |

### Plugin Configuration Parameters

| Parameter | Description |
|-----------|-------------|
| `size` | Volume size in bytes |
| `volume` | Volume name |
| `bucket` | S3 bucket name |
| `region` | AWS region |
| `access_key` / `secret_key` | S3 credentials |
| `host` | S3 endpoint URL |
| `base_dir` | Local storage directory |
| `cache_size` | LRU cache size (percentage of system memory) |
| `shardwal` | Enable sharded WAL (`true`/`false`) |
| `lease_epoch` | This launch's lease epoch; orders a format-2 volume's map heads above every earlier launch's |
| `gc_enabled` | Enable chunk garbage collection (`true`/`false`, default `true`) |
| `gc_snapshot_reclaim` | Reclaim chunks on a volume that has snapshots, keeping every chunk its snapshots name (`true`/`false`, default `false`) |

---

# 13. NATS Integration

When deployed with [Spinifex](https://github.com/mulgadc/spinifex), Viperblock is served by viperblockd, Spinifex's EBS provider, which lives in `spinifex/providers/ebs/viperblock`.
Viperblock itself subscribes to no NATS subject.

viperblockd serves the versioned `ebs.provider.v1.*` provider contract defined in `spinifex/providers/ebs`.
Volume lifecycle requests (create, describe, expand, delete, snapshot) arrive on that contract, and the node-addressed `ebs.provider.v1.<node>.mount` and `ebs.provider.v1.<node>.unmount` subjects carry `PublishVolume` and `UnpublishVolume`.

On `PublishVolume`, viperblockd starts an nbdkit process with the plugin and replies with the NBD export, whose URI QEMU uses to back a virtual disk.
On `UnpublishVolume`, it stops nbdkit and seals the volume's state to the backend, or drops the export unsealed when the request sets `no_seal`.

---

# 14. Memory Management

## Arena Allocator

The arena allocator reduces GC pressure for write-path allocations by using bump-pointer allocation within fixed-size slabs.

```
┌──────────────────────────────────────┐
│            Arena                      │
│                                      │
│  ┌────────────────────────────────┐  │
│  │ Active Slab (4 MB)            │  │
│  │ [████████████░░░░░░░░░░░░░░░] │  │
│  │  ↑ allocated    ↑ free        │  │
│  └────────────────────────────────┘  │
│  ┌────────────────────────────────┐  │
│  │ Full Slab (4 MB)              │  │
│  │ [████████████████████████████] │  │
│  │  refs: 847                    │  │
│  └────────────────────────────────┘  │
│                                      │
│  Compact() removes slabs with        │
│  zero references                     │
└──────────────────────────────────────┘
```

| Property | Value |
|----------|-------|
| Slab size | 4 MB (configurable) |
| Allocation | O(1) bump pointer |
| Lifecycle | Reference-counted slabs |
| Cleanup | `Compact()` frees empty slabs |

## LRU Cache

An LRU cache (`github.com/hashicorp/golang-lru`) stores clean blocks read from the backend. The cache can be sized by:

- **Fixed count**: Specific number of blocks
- **System memory percentage**: Auto-sizes based on available RAM

---

# 15. Binary Formats

## Magic Bytes

| Format | Magic | ASCII | Notes |
|--------|-------|-------|-------|
| Chunk data (plaintext) | `0x56 0x42 0x43 0x48` | `VBCH` | Pre-encryption layout |
| Chunk data (encrypted) | `0x56 0x42 0x43 0x45` | `VBCE` | AES-256-GCM sealed per block, see §18 |
| WAL data (plaintext) | `0x56 0x42 0x57 0x4C` | `VBWL` | Unencrypted volumes, single-file and sharded WAL |
| WAL data (encrypted) | `0x56 0x42 0x57 0x45` | `VBWE` | AES-256-GCM sealed per record, single-file and sharded WAL |
| Block mapping WAL | `0x56 0x42 0x57 0x42` | `VBWB` | Plaintext + CRC32 in both modes (metadata, not FCI) |

Volumes are mode-locked at creation: an encrypted volume never sees `VBCH`/`VBWL`, and an unencrypted volume never sees `VBCE`/`VBWE`. A magic mismatch on read is a migration error — there is no in-place upgrade path.

## File Types and Storage Paths

| FileType | Path Pattern |
|----------|--------------|
| Config | `{volume}/config.json` |
| Chunk | `{volume}/chunks/chunk.{objectId:08d}.bin` |
| Block Checkpoint | `{volume}/checkpoints/blocks.{objectId:08d}.bin` |
| WAL Chunk | `{volume}/wal/chunks/wal.{walNum:08d}.bin` |
| WAL Block Map | `{volume}/wal/blocks/blocks.{walNum:08d}.bin` |
| Sharded WAL | `{volume}/wal/chunks/wal.{walNum:08d}.shard_{shardID:02d}.bin` |

---

# 16. Configuration Reference

## VBState (Persisted Volume State)

| Field | Type | Description |
|-------|------|-------------|
| `VolumeName` | string | Unique volume identifier |
| `VolumeSize` | uint64 | Volume size in bytes |
| `BlockSize` | uint32 | Block size (default 4096) |
| `ObjBlockSize` | uint32 | Chunk size (default 4 MB) |
| `SeqNum` | uint64 | Next sequence number |
| `ObjectNum` | uint64 | Next chunk object number |
| `WALNum` | uint64 | Current WAL file number |
| `Version` | uint16 | Format version |
| `ShardedWAL` | bool | Whether sharded WAL is enabled |
| `SnapshotID` | string | Source snapshot ID (if cloned) |
| `SourceVolumeName` | string | Source volume (if cloned) |
| `EncryptionEnabled` | bool | Volume is sealed under the operator master key (see §18) |
| `VolumeUUID` | [4]byte | Per-volume nonce subspace, minted via `crypto/rand` on first SaveState |
| `SeqNumHighWater` | uint64 | Crash-safe nonce-uniqueness reservation; SeqNum resumes here on Open |
| `StateSeqNum` | uint64 | Monotonic SaveState generation, bound into the VBState metadata HMAC |
| `KeyFingerprint` | string | 16 hex chars of the master key fingerprint; mismatched key fails Open |

## Volume Metadata (EBS-compatible)

| Field | Description |
|-------|-------------|
| `VolumeID` | AWS-compatible volume ID (vol-xxxxx) |
| `SizeGiB` | Volume size in GiB |
| `State` | available, in-use, creating, deleting |
| `VolumeType` | gp2, io1, etc. |
| `AvailabilityZone` | Placement zone |
| `AttachedInstance` | EC2 instance ID |
| `SnapshotID` | Source snapshot |

---

# 17. File Structure

```
viperblock/
├── viperblock/              # Core library
│   ├── viperblock.go        # VB struct, New(), Write, Read, Flush, state management
│   ├── blockstore.go        # UnifiedBlockStore (16-shard O(1) index)
│   ├── wal.go               # WAL and ShardedWAL operations
│   ├── snapshot.go          # CreateSnapshot, OpenFromSnapshot, LoadSnapshotBlockMap
│   ├── arena.go             # Bump-pointer allocator (Arena, PooledArena)
│   ├── cache.go             # LRU cache wrapper
│   └── backends/            # Storage backend implementations
│       ├── file/file.go     # Local filesystem backend
│       ├── memory/memory.go # In-memory backend (testing)
│       └── s3/s3.go         # S3-compatible backend
├── types/                   # Shared type definitions, Backend interface, FileType
├── nbd/                     # nbdkit plugin (CGO shared library)
│   └── viperblock.go        # Plugin entry point, PRead/PWrite/Flush
├── cmd/
│   ├── sfs/                 # Simple File System demo
│   └── vblock/              # Volume management CLI
└── tests/                   # Integration test suites
```

---

# 18. Encryption at Rest

Viperblock seals every byte of FCI to its live code paths under AES-256-GCM using a node-shared master key, and HMACs `VBState` and `SnapshotState` metadata so a backend writer cannot pivot one volume onto another's blocks. This closes the CMMC L1 practices MP.L1-3.8.3 (cryptographic erase at node-decommission granularity), SI.L1-3.14.2 (chunk + WAL integrity via the 16-byte AEAD tag), and SC.L1-3.13.1 (backend payload is opaque ciphertext).

## Scope

In scope: the single-file and the sharded WAL, chunk write/read, `VBState` / `SnapshotState` metadata HMAC. A shard record is the single-file `VBWE` record, sealed with the same nonce `(SeqNum, VolumeUUID, 0x01)` and AAD; SeqNum is one counter per volume, so records in different shards never share a nonce. `WriteBlockWAL` (the block-to-object streaming path) is a dead stub and is not encrypted. The block-to-object checkpoint stays plaintext (it is metadata, not FCI).

## Master key

The master key is a 32-byte raw key file, loaded via `predastore/pkg/masterkey.LoadShared` (group-readable 0640 OK, world-accessible refused). The same file serves predastore and viperblock under different unix users via a shared group. Viperblock receives the file path at startup (`-encryption-key-file` / `ENCRYPTION_KEY_FILE`); raw key bytes are never retained — `LoadShared` returns `*Key{AEAD, Fingerprint}` and viperblock caches the AEAD on `VB.aead` for the hot path.

**Crypto-erase granularity is the node, not the volume.** Destroying the master key file renders every viperblock volume and every predastore object on that node unrecoverable. Per-volume `DeleteVolume` is a logical delete; whole-node decommission is the operator path for MP.L1-3.8.3. Per-volume crypto-erase via envelope encryption is a follow-up.

## Nonce construction

GCM nonces are 12 bytes (96 bits). Reuse with the same key is catastrophic (NIST SP 800-38D §8.3), so the construction uses three disjoint subspaces under the shared master key:

```
nonce[0:7]   = BE(SeqNum)         56 bits of monotonic counter
nonce[7:11]  = VolumeUUID         4 random bytes per volume, persisted in VBState
nonce[11]    = domain             0x00 chunk | 0x01 WAL | 0x02 vbstate-meta | 0x03 snapshot-meta
```

The 56-bit SeqNum gives ~2,283 years at 1M writes/sec per volume; `reserveSeqNum` refuses past `MaxSeqNum = (1<<56)-1`. `VolumeUUID` is minted via `crypto/rand` on first `SaveState` of an encrypted volume and persisted before `Open` returns. The domain byte keeps a WAL record sealed at `(SeqNum=N, VolumeUUID=V)` from colliding with the chunk block built from it at the same SeqNum / UUID after consolidation.

`SeqNumHighWater` is the crash-safe nonce-uniqueness mechanism: `reserveSeqNum` hands out values lock-free until the high-water is crossed, then takes a mutex, advances by `seqNumReservation = 2^20`, and `SaveState`s before releasing. A kill -9 loses up to one reservation window of values, but every SeqNum handed out before the crash sits below the persisted high-water and cannot be re-issued.

## AAD construction

Data-domain AAD is 48 bytes — `SHA256(VolumeName) || BE(blockNum_8) || BE(seqNum_8)`. The volume hash defeats cross-volume swap; the blockNum defeats positional shuffle; the seqNum defeats in-place rollback.

Metadata AAD substitutes a domain tag for the block slot: `SHA256(VolumeName) || domainTag || BE(StateSeqNum_8)`, where `domainTag` is `"vbstate"` for `VBState` and `"snap:"||snapshotID` for `SnapshotState`. The literal separator stops a snapshot blob from being accepted as a `VBState` blob and vice versa.

## Encrypted WAL record (single-file and sharded WAL, magic `VBWE`)

```
[SeqNum(8) | BlockNum(8) | BlockLen(8) | ciphertext(BlockLen) | tag(16)]
= 40 + BlockLen bytes per record
```

CRC32 is deleted; the 16-byte GCM tag subsumes it. Nonce: `(SeqNum, VolumeUUID, 0x01)`. AAD: `(volumeNameHash, BlockNum, SeqNum)`. The WAL file header is `[VBWE(4) | version(2) | BlockSize(4) | timestamp(8)]` — same 18-byte shape as `VBWL`.

## Encrypted chunk block (chunk magic `VBCE`)

```
[Chunk header(10): VBCE(4) | version(2) | BlockSize(4)]
[block 0 ciphertext(BlockSize) | tag(16)]
[block 1 ciphertext(BlockSize) | tag(16)]
...
```

Stride = `BlockSize + 16` = 4112 bytes at default 4 KiB. Per-block nonce: `(block.SeqNum, VolumeUUID, 0x00)`. AAD: `(volumeNameHash, block.Block, block.SeqNum)`. No on-disk SeqNum, no on-disk nonce — both reconstructible from `BlockLookup.SeqNum` (which Stage 2 added to the persisted checkpoint) and `vb.VolumeUUID`.

`BlockLookup` grew from 22 + 4 (CRC32) = 26 bytes per entry to 30 + 4 = 34 bytes to carry the SeqNum needed for nonce reconstruction.

## Metadata HMAC — AES-GCM as MAC

`VBState` and `SnapshotState` ship plaintext-readable on disk (operators can `cat config.json`) but gain a 16-byte trailing tag. `sealMeta` calls `aead.Seal(nil, nonce, nil, aad || jsonBytes)` — the JSON content is part of the covered AAD even though it ships in the clear, so any byte modification breaks verification.

```
saveMeta:
  jsonBytes := json.Marshal(state)
  nonce := makeNonce(StateSeqNum, VolumeUUID, 0x02 or 0x03)
  aad   := makeMetaAAD(volumeNameHash, "vbstate" or "snap:"||snapshotID, StateSeqNum)
  tag   := aead.Seal(nil, nonce, nil, aad || jsonBytes)
  write: jsonBytes || tag

loadMeta:
  blob := read
  jsonBytes, tag := blob[:len-16], blob[len-16:]
  peek StateSeqNum + VolumeUUID from jsonBytes (and KeyFingerprint for clear errors)
  nonce, aad := reconstruct
  aead.Open(nil, nonce, tag, aad || jsonBytes)  → ErrIntegrity on mismatch
```

Rollback protection composes with the existing `LoadState` tie-break (highest `SeqNum` between local-fsync and backend wins): HMAC blocks cross-volume substitution and bit-flips, the SeqNum comparison blocks replay of an older authentic backend blob. The local copy is written atomically via tmp + fsync + rename + fsync(parent dir).

## Snapshot identity

`CreateSnapshot` persists the source volume's `VolumeUUID` (hex string, 8 chars) and `volumeNameHash` (hex string, 64 chars) into `SnapshotState`, plus the snapshot's own `StateSeqNum` for the snapshot-meta HMAC nonce. `OpenFromSnapshot` decodes these into `vb.SourceVolumeUUID` and `vb.sourceVolumeNameHash`; `fetchBaseBlocksFromBackend` uses them (not the clone's own identity) when decrypting source chunks. The clone's own writes seal under the clone's identity. This makes snapshots self-describing: a snapshot is readable as long as the source's chunks exist on the backend, independent of whether the source volume's `VBState` is still loadable.

## Threat model

**In scope:** confidentiality of guest block data against an attacker reading raw chunk files on the backend or raw WAL files on local NVMe; integrity/authenticity of WAL records and chunk blocks against an attacker who can modify them in place; cross-volume metadata pivot (a `VBState` or `SnapshotState` blob authentic for volume B spliced into volume A's location); within-volume positional shuffle; in-place rollback.

**Out of scope:** compromise of a running viperblock host with the master key resident in memory; per-volume cryptographic erase (envelope encryption is the follow-up); migration of existing unencrypted volumes (hard cutover); encryption of the block-to-object checkpoint (metadata, not FCI); encryption of `VBState`/`SnapshotState` JSON itself (HMAC only — operators must still be able to `cat config.json`); inbound NBD authentication.

## Migration

There is no in-place upgrade. A post-cutover binary refuses to open a volume with `VBCH` chunk magic or `VBWL` WAL magic under `EncryptionEnabled=true` (magic-mismatch error, then a migration message). Operators convert by creating a new encrypted volume, copying data across via guest-side tooling (`dd`, filesystem clone), and deleting the old volume. The decision is per-volume — an encrypted volume is encrypted end-to-end; an unencrypted volume runs the pre-encryption code path unchanged.

---

# 19. References

The following research aided the design and implementation of Viperblock:

- Hajkazemi, Mohammad Hossein, et al. "Beating the I/O bottleneck: a case for log-structured virtual disks." *Proceedings of the Seventeenth European Conference on Computer Systems.* 2022. https://doi.org/10.1145/3492321.3524271
- Zhou, Diyu, et al. "Enabling high-performance and secure userspace NVM file systems with the trio architecture." *Proceedings of the 29th Symposium on Operating Systems Principles.* 2023. https://doi.org/10.1145/3600006.3613171
- Li, Huiba, et al. "Ursa: Hybrid block storage for cloud-scale virtual disks." *Proceedings of the Fourteenth EuroSys Conference 2019.* 2019. https://doi.org/10.1145/3302424.3303967
