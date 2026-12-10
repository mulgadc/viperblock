package viperblock

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"testing/iotest"

	"github.com/mulgadc/bluebottle/pkg/masterkey"
	"github.com/mulgadc/viperblock/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// tornTailVolume is a format-2 volume whose flushed blocks are only in its
// local WAL files, as after a kill of the writer.
type tornTailVolume struct {
	volume     *mapVolume
	walNames   []string // one for each generation, oldest first
	want       []byte   // the flushed blocks, from block 0
	headerSize int
	recordSize int
	lastSeq    uint64
}

// newTornTailVolume writes perFile[i] blocks to generation i through the
// engine and flushes each generation, then detaches the writer.
func newTornTailVolume(t *testing.T, encrypted bool, perFile ...int) *tornTailVolume {
	t.Helper()
	var key *masterkey.Key
	if encrypted {
		key = testKey(t, 0x5a)
	}
	fx := &tornTailVolume{volume: newMapVolume(t, 128<<20, key)}
	writer, _ := fx.volume.create(t, 1)
	t.Cleanup(func() { detachConsolidationVolume(writer) })
	blockSize := int(writer.BlockSize)
	fx.headerSize = writer.WALHeaderSize()
	fx.recordSize = 28 + blockSize
	if encrypted {
		fx.recordSize = 40 + blockSize
	}
	block := 0
	for i, count := range perFile {
		if i > 0 {
			next := types.GetFilePath(types.FileTypeWALChunk, writer.WAL.WallNum.Add(1), writer.GetVolume())
			require.NoError(t, writer.OpenWAL(&writer.WAL, filepath.Join(writer.WAL.BaseDir, next)))
		}
		for range count {
			data := make([]byte, blockSize)
			for j := range data {
				data[j] = byte(block*31 + j)
			}
			binary.BigEndian.PutUint64(data, uint64(block)+1)
			require.NoError(t, writer.WriteAt(uint64(block)*uint64(blockSize), data))
			fx.want = append(fx.want, data...)
			block++
		}
		require.NoError(t, writer.Flush())
		name := writer.WAL.DB[len(writer.WAL.DB)-1].Name()
		info, err := os.Stat(name)
		require.NoError(t, err)
		require.Equal(t, int64(fx.headerSize+count*fx.recordSize), info.Size(), "generation %d must hold whole records only", i)
		fx.walNames = append(fx.walNames, name)
		if count > 0 {
			last := make([]byte, 8)
			f, err := os.Open(name)
			require.NoError(t, err)
			_, err = f.ReadAt(last, info.Size()-int64(fx.recordSize))
			require.NoError(t, err)
			require.NoError(t, f.Close())
			fx.lastSeq = max(fx.lastSeq, binary.BigEndian.Uint64(last))
		}
	}
	detachConsolidationVolume(writer)
	return fx
}

// partialRecord returns the first n bytes of a record that follows the last
// flushed record: the bytes a killed append leaves in the file.
func (fx *tornTailVolume) partialRecord(n int) []byte {
	record := make([]byte, fx.recordSize)
	for i := range record {
		record[i] = byte(i*7 + 3)
	}
	binary.BigEndian.PutUint64(record[0:8], fx.lastSeq+1)
	binary.BigEndian.PutUint64(record[8:16], 9000)
	binary.BigEndian.PutUint64(record[16:24], uint64(fx.recordSize))
	return record[:n]
}

func appendToFile(t *testing.T, name string, data []byte) []byte {
	t.Helper()
	f, err := os.OpenFile(name, os.O_APPEND|os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.Write(data)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	all, err := os.ReadFile(name)
	require.NoError(t, err)
	return all
}

// reader loads the volume under epoch up to the point where an open calls
// recovery, with a chunk-write counter and a log capture.
func (fx *tornTailVolume) reader(t *testing.T, epoch uint64) (*VB, *mapFaultBackend, *scanChunkWrites, *syncBuffer) {
	t.Helper()
	reader, fb := fx.volume.engine(t, epoch)
	logs := &syncBuffer{buf: &bytes.Buffer{}}
	reader.log = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	require.NoError(t, reader.LoadState())
	require.NoError(t, reader.LoadLiveCheckpoint())
	require.NoError(t, reader.ClaimMapCtx(t.Context()))
	writes := &scanChunkWrites{Backend: reader.Backend}
	reader.Backend = writes
	return reader, fb, writes, logs
}

func (fx *tornTailVolume) checkFlushedBlocks(t *testing.T, reader *VB) {
	t.Helper()
	blockSize := int(reader.BlockSize)
	got := readBlocks(t, reader, 0, len(fx.want)/blockSize)
	for i := 0; i < len(fx.want); i += blockSize {
		require.Equal(t, fx.want[i:i+blockSize], got[i:i+blockSize], "flushed block %d", i/blockSize)
	}
}

// Verifies: ADR-0003:S7. A kill of the writer during a WAL append leaves a
// partial last record. The next open must succeed and return every flushed
// write, for each length the partial record can have.
func TestS7_PartialLastWALRecordNeverMakesAVolumeUnmountable(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		recordSize := 28 + int(DefaultBlockSize)
		if encrypted {
			recordSize = 40 + int(DefaultBlockSize)
		}
		for _, cut := range []int{1, 7, 8, 23, 24, 39, 40, recordSize / 2, recordSize - 1} {
			t.Run(fmt.Sprintf("encrypted=%t/partial=%d", encrypted, cut), func(t *testing.T) {
				fx := newTornTailVolume(t, encrypted, 2, 3)
				newest := fx.walNames[1]
				appendToFile(t, newest, fx.partialRecord(cut))

				reopened, _, _, _ := fx.reader(t, 2)
				require.NoError(t, reopened.RecoverLocalWALsCutTornTail(), "ADR-0003:S7: a partial last record must not stop the open")
				_, err := os.Stat(newest)
				require.ErrorIs(t, err, os.ErrNotExist, "a replayed WAL is removed once the map is durable")
				openMapWALs(t, reopened)
				t.Cleanup(func() { detachConsolidationVolume(reopened) })
				fx.checkFlushedBlocks(t, reopened)
			})
		}
	}
}

func TestRecoveryCutsPartialLastRecordOfNewestWAL(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypted=%t", encrypted), func(t *testing.T) {
			fx := newTornTailVolume(t, encrypted, 2, 3)
			older, newest := fx.walNames[0], fx.walNames[1]
			olderBytes, err := os.ReadFile(older)
			require.NoError(t, err)
			whole, err := os.ReadFile(newest)
			require.NoError(t, err)
			cut := fx.recordSize / 2
			appendToFile(t, newest, fx.partialRecord(cut))

			// The map commit fails, so recovery stops after the cut and the
			// replay, and keeps the files: the state a second kill leaves.
			reader, fb, _, logs := fx.reader(t, 2)
			fb.failHead.Store(true)
			err = reader.RecoverLocalWALsCutTornTail()
			require.Error(t, err)
			require.NotErrorIs(t, err, ErrIntegrity)
			checkWALRetained(t, newest, whole)
			checkWALRetained(t, older, olderBytes)
			line := logs.String()
			assert.Contains(t, line, "level=WARN")
			assert.Contains(t, line, "volume="+reader.VolumeName)
			assert.Contains(t, line, "file="+filepath.Base(newest))
			assert.Contains(t, line, "record=3")
			assert.Contains(t, line, fmt.Sprintf("seq=%d", fx.lastSeq+1))
			assert.Contains(t, line, fmt.Sprintf("bytes_cut=%d", cut))
			reader.Detach()

			// The second recovery finds whole records only, and cuts nothing.
			second, _, writes, logs := fx.reader(t, 3)
			require.NoError(t, second.RecoverLocalWALsCutTornTail())
			assert.Positive(t, writes.count.Load())
			assert.NotContains(t, logs.String(), "bytes_cut")
			fx.checkFlushedBlocks(t, second)
			for _, name := range fx.walNames {
				assert.NoFileExists(t, name)
			}

			// A third recovery has nothing to replay and reads the same data.
			third, _, writes, _ := fx.reader(t, 4)
			require.NoError(t, third.RecoverLocalWALsCutTornTail())
			assert.Zero(t, writes.count.Load())
			fx.checkFlushedBlocks(t, third)
		})
	}
}

// A partial record shorter than its sequence number is cut with no sequence
// in the warning.
func TestRecoveryCutsPartialRecordShorterThanItsSequence(t *testing.T) {
	fx := newTornTailVolume(t, true, 2)
	appendToFile(t, fx.walNames[0], fx.partialRecord(7))
	reader, _, _, logs := fx.reader(t, 2)
	require.NoError(t, reader.RecoverLocalWALsCutTornTail())
	fx.checkFlushedBlocks(t, reader)
	assert.Contains(t, logs.String(), "bytes_cut=7")
	assert.Contains(t, logs.String(), "record=2")
	assert.NotContains(t, logs.String(), "seq=")
}

// refused runs recovery and requires an integrity failure that uploads
// nothing and leaves every WAL file byte for byte.
func (fx *tornTailVolume) refused(t *testing.T, kept map[string][]byte) error {
	t.Helper()
	reader, _, writes, logs := fx.reader(t, 2)
	err := reader.RecoverLocalWALsCutTornTail()
	require.ErrorIs(t, err, ErrIntegrity)
	for name, want := range kept {
		checkWALRetained(t, name, want)
	}
	assert.Zero(t, writes.count.Load(), "a refused recovery must not upload chunks")
	assert.NotContains(t, logs.String(), "bytes_cut")
	return err
}

func TestRecoveryRefusesFullSizeBadRecordAtEndOfNewestWAL(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypted=%t", encrypted), func(t *testing.T) {
			fx := newTornTailVolume(t, encrypted, 3)
			damaged := appendToFile(t, fx.walNames[0], fx.partialRecord(fx.recordSize))
			err := fx.refused(t, map[string][]byte{fx.walNames[0]: damaged})
			require.NotErrorIs(t, err, io.ErrUnexpectedEOF)
		})
	}
}

func TestRecoveryRefusesDamagedMidFileRecordBeforePartialTail(t *testing.T) {
	damage := map[string]func(fx *tornTailVolume, data []byte) []byte{
		// One byte of the second record's payload changes.
		"corrupt": func(fx *tornTailVolume, data []byte) []byte {
			data[fx.headerSize+fx.recordSize+100] ^= 0xff
			return append(data, fx.partialRecord(fx.recordSize/2)...)
		},
		// The second record loses 100 bytes, so the file also ends off a
		// record boundary.
		"shortened": func(fx *tornTailVolume, data []byte) []byte {
			at := fx.headerSize + fx.recordSize + 200
			return append(data[:at:at], data[at+100:]...)
		},
	}
	for name, apply := range damage {
		for _, encrypted := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/encrypted=%t", name, encrypted), func(t *testing.T) {
				fx := newTornTailVolume(t, encrypted, 4)
				data, err := os.ReadFile(fx.walNames[0])
				require.NoError(t, err)
				damaged := apply(fx, data)
				require.NotZero(t, (len(damaged)-fx.headerSize)%fx.recordSize, "the file must also end in a partial record")
				require.NoError(t, os.WriteFile(fx.walNames[0], damaged, 0o600))
				err = fx.refused(t, map[string][]byte{fx.walNames[0]: damaged})
				require.NotErrorIs(t, err, io.ErrUnexpectedEOF)
			})
		}
	}
}

func TestRecoveryRefusesPartialRecordInOlderWAL(t *testing.T) {
	// The newest generation holds records in one case and only its header in
	// the other: a rotation publishes the header before any record.
	for name, newestRecords := range map[string]int{"newerHasRecords": 2, "newerIsHeaderOnly": 0} {
		t.Run(name, func(t *testing.T) {
			fx := newTornTailVolume(t, true, 2, newestRecords)
			older, newest := fx.walNames[0], fx.walNames[1]
			damaged := appendToFile(t, older, fx.partialRecord(fx.recordSize/2))
			newestBytes, err := os.ReadFile(newest)
			require.NoError(t, err)
			err = fx.refused(t, map[string][]byte{older: damaged, newest: newestBytes})
			require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		})
	}
}

// A kill during the create of the next generation leaves a file shorter than
// the WAL header. It holds no record and does not stop the open.
func TestRecoveryRemovesPartialHeaderOfNewestWAL(t *testing.T) {
	fx := newTornTailVolume(t, true, 3)
	stub := filepath.Join(filepath.Dir(fx.walNames[0]), "wal.00000099.bin")
	require.NoError(t, os.WriteFile(stub, make([]byte, fx.headerSize-1), 0o600))

	reader, _, _, _ := fx.reader(t, 2)
	require.NoError(t, reader.RecoverLocalWALsCutTornTail())
	fx.checkFlushedBlocks(t, reader)
	_, err := os.Stat(stub)
	require.ErrorIs(t, err, os.ErrNotExist)
}

// newTornShardVolume flushes two blocks to a sharded cleartext volume and
// returns the names of the two shard files that hold them.
func newTornShardVolume(t *testing.T) (*tornTailVolume, string, string) {
	t.Helper()
	volume := newMapVolume(t, 128<<20, nil)
	writer, _ := volume.engine(t, 1)
	require.NoError(t, writer.InitMapDeltaCtx(t.Context(), true))
	require.NoError(t, writer.SaveState())
	writer.UseShardedWAL = true
	writer.ShardedWAL = NewShardedWAL(writer.WAL.BaseDir, writer.WAL.WALMagic)
	require.NoError(t, writer.OpenShardedWAL())
	closeShards := func() {
		writer.Detach()
		for _, shard := range writer.ShardedWAL.Shards {
			_ = shard.DB.Close()
		}
	}
	t.Cleanup(closeShards)
	fx := &tornTailVolume{
		volume: volume, want: bytes.Repeat([]byte{0x3c}, 2*int(writer.BlockSize)),
		headerSize: writer.WALHeaderSize(), recordSize: 28 + int(writer.BlockSize),
	}
	require.NoError(t, writer.WriteAt(0, fx.want))
	require.NoError(t, writer.Flush())
	first, second := writer.ShardedWAL.Shards[0].DB.Name(), writer.ShardedWAL.Shards[1].DB.Name()
	closeShards()
	return fx, first, second
}

// Each shard of the newest sharded generation can end in a partial record,
// because one flush appends to the shards in parallel.
func TestRecoveryCutsPartialRecordInAShardOfTheNewestGeneration(t *testing.T) {
	fx, first, _ := newTornShardVolume(t)
	appendToFile(t, first, fx.partialRecord(fx.recordSize/2))

	reader, _, _, logs := fx.reader(t, 2)
	require.NoError(t, reader.RecoverLocalWALsCutTornTail())
	fx.checkFlushedBlocks(t, reader)
	assert.Contains(t, logs.String(), "file="+filepath.Base(first))
}

// A torn shard is not cut when a sibling shard of the generation is refused:
// recovery changes no file before it has read them all.
func TestRecoveryCutsNothingWhenASiblingShardIsRefused(t *testing.T) {
	fx, torn, sibling := newTornShardVolume(t)
	tornBytes := appendToFile(t, torn, fx.partialRecord(fx.recordSize/2))
	damaged, err := os.ReadFile(sibling)
	require.NoError(t, err)
	damaged[len(damaged)-1] ^= 0x80
	require.NoError(t, os.WriteFile(sibling, damaged, 0o600))

	err = fx.refused(t, map[string][]byte{torn: tornBytes, sibling: damaged})
	require.NotErrorIs(t, err, io.ErrUnexpectedEOF)
}

// A failed rotation can leave a stub shorter than the header under a higher
// number, while the appends continue in the generation below it.
func TestRecoveryCutsPartialRecordBelowAHigherNumberedStub(t *testing.T) {
	fx := newTornTailVolume(t, true, 3)
	stub := filepath.Join(filepath.Dir(fx.walNames[0]), "wal.00000099.bin")
	require.NoError(t, os.WriteFile(stub, make([]byte, fx.headerSize-1), 0o600))
	appendToFile(t, fx.walNames[0], fx.partialRecord(fx.recordSize/2))

	reader, _, _, logs := fx.reader(t, 2)
	require.NoError(t, reader.RecoverLocalWALsCutTornTail())
	fx.checkFlushedBlocks(t, reader)
	assert.Contains(t, logs.String(), "bytes_cut")
	assert.NoFileExists(t, stub)
}

// The recovery that does not hold the volume lock keeps the strict rule.
func TestStrictRecoveryRefusesPartialLastRecordOfNewestWAL(t *testing.T) {
	fx := newTornTailVolume(t, true, 3)
	damaged := appendToFile(t, fx.walNames[0], fx.partialRecord(fx.recordSize/2))
	reader, _, writes, logs := fx.reader(t, 2)
	err := reader.RecoverLocalWALs()
	require.ErrorIs(t, err, ErrIntegrity)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	checkWALRetained(t, fx.walNames[0], damaged)
	assert.Zero(t, writes.count.Load())
	assert.NotContains(t, logs.String(), "bytes_cut")
}

// A read error at the partial record is not an end of file inside a record,
// so it stays fatal and the partial record stays in the file.
func TestRecoveryCutsNothingOnAReadErrorAtThePartialRecord(t *testing.T) {
	fx := newTornTailVolume(t, true, 3)
	damaged := appendToFile(t, fx.walNames[0], fx.partialRecord(fx.recordSize/2))
	reader, _, writes, logs := fx.reader(t, 2)
	failedRead := errors.New("injected WAL read error")
	whole := damaged[fx.headerSize : fx.headerSize+3*fx.recordSize]
	err := reader.recoverLocalWALs(func(path string) ([]Block, uint64, error) {
		return reader.readWALRecoveryRecords(io.MultiReader(bytes.NewReader(whole), iotest.ErrReader(failedRead)), path)
	}, true)
	require.ErrorIs(t, err, ErrIntegrity)
	require.ErrorIs(t, err, failedRead)
	checkWALRetained(t, fx.walNames[0], damaged)
	assert.Zero(t, writes.count.Load())
	assert.NotContains(t, logs.String(), "bytes_cut")
}

// A file whose length does not agree with the records that recovery read is
// not the file that was read, so it is refused and not cut.
func TestRecoveryCutsNothingWhenTheFileChangedAfterItsRead(t *testing.T) {
	fx := newTornTailVolume(t, true, 3)
	walBytes, err := os.ReadFile(fx.walNames[0])
	require.NoError(t, err)
	reader, _, writes, logs := fx.reader(t, 2)
	// The reader sees two records and a partial one; the file holds three.
	short := walBytes[fx.headerSize : fx.headerSize+2*fx.recordSize+100]
	err = reader.recoverLocalWALs(func(path string) ([]Block, uint64, error) {
		return reader.readWALRecoveryRecords(bytes.NewReader(short), path)
	}, true)
	require.ErrorIs(t, err, ErrIntegrity)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	checkWALRetained(t, fx.walNames[0], walBytes)
	assert.Zero(t, writes.count.Load())
	assert.NotContains(t, logs.String(), "bytes_cut")
}

// The geometry of a WAL that a kill left on a production host: 6481 whole
// records of 4136 bytes, then 2886 bytes of the next record.
func TestRecoveryOfAWALWithTheShapeOfAKilledProductionAppend(t *testing.T) {
	const records, partial, size = 6481, 2886, 26808320
	fx := newTornTailVolume(t, true, records)
	require.Equal(t, 4136, fx.recordSize)
	torn := appendToFile(t, fx.walNames[0], fx.partialRecord(partial))
	require.Len(t, torn, size)

	reader, _, _, logs := fx.reader(t, 2)
	require.NoError(t, reader.RecoverLocalWALsCutTornTail())
	fx.checkFlushedBlocks(t, reader)
	assert.Contains(t, logs.String(), fmt.Sprintf("record=%d", records))
	assert.Contains(t, logs.String(), fmt.Sprintf("bytes_cut=%d", partial))
}
