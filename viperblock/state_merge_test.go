package viperblock

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/mulgadc/bluebottle/pkg/masterkey"
	"github.com/mulgadc/viperblock/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mergeInputs returns two sealed states of one volume. The later one has the
// higher SeqNumHighWater and StateSeqNum, and other fields differ.
func mergeInputs(t *testing.T) (older, newer []byte) {
	t.Helper()
	vb := newFileBackedVB(t, "vol-merge", testKey(t, 0x42))
	vb.BlockSize = DefaultBlockSize
	require.NoError(t, vb.SaveState())
	older, err := vb.Backend.Read(types.FileTypeConfig, 0, 0, 0)
	require.NoError(t, err)

	vb.ObjectNum.Store(77)
	vb.VolumeSize *= 2
	require.NoError(t, vb.saveStateWithHighWater(context.Background(), 5*seqNumReservation))
	require.NoError(t, vb.SaveState())
	newer, err = vb.Backend.Read(types.FileTypeConfig, 0, 0, 0)
	require.NoError(t, err)

	o, n := mustState(t, older), mustState(t, newer)
	require.Less(t, o.SeqNumHighWater, n.SeqNumHighWater)
	require.Less(t, o.StateSeqNum, n.StateSeqNum)
	require.NotEqual(t, o.VolumeSize, n.VolumeSize)
	return older, newer
}

func mustState(t *testing.T, blob []byte) VBState {
	t.Helper()
	var s VBState
	require.NoError(t, json.Unmarshal(StateBody(blob), &s))
	return s
}

func TestMergeRestoredState_Counters(t *testing.T) {
	older, newer := mergeInputs(t)
	key := testKey(t, 0x42)

	cases := map[string]struct{ restored, existing []byte }{
		"existing higher": {older, newer},
		"restored higher": {newer, older},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			out, err := MergeRestoredState("vol-merge", key, tc.restored, tc.existing)
			require.NoError(t, err)

			r, e, got := mustState(t, tc.restored), mustState(t, tc.existing), mustState(t, out)
			assert.Equal(t, max(r.SeqNumHighWater, e.SeqNumHighWater), got.SeqNumHighWater)
			assert.Greater(t, got.StateSeqNum, r.StateSeqNum)
			assert.Greater(t, got.StateSeqNum, e.StateSeqNum)

			want := r
			want.SeqNumHighWater = got.SeqNumHighWater
			want.StateSeqNum = got.StateSeqNum
			assert.Equal(t, want, got, "all other fields come from the restored state")

			nameHash := computeVolumeNameHash("vol-merge")
			_, _, err = openVBState(key.AEAD, key.Fingerprint, "vol-merge", nameHash, out)
			require.NoError(t, err, "output verifies under the nonce its own StateSeqNum names")
			outNonce := makeNonce(got.StateSeqNum, got.VolumeUUID, DomainVBStateMeta)
			assert.NotEqual(t, makeNonce(r.StateSeqNum, r.VolumeUUID, DomainVBStateMeta), outNonce)
			assert.NotEqual(t, makeNonce(e.StateSeqNum, e.VolumeUUID, DomainVBStateMeta), outNonce)
		})
	}
}

func TestMergeRestoredState_EngineIssuesHigherSeqNums(t *testing.T) {
	older, newer := mergeInputs(t)
	key := testKey(t, 0x42)
	out, err := MergeRestoredState("vol-merge", key, older, newer)
	require.NoError(t, err)

	vb := newFileBackedVB(t, "vol-merge", key)
	vb.BlockSize = DefaultBlockSize
	headers := []byte{}
	require.NoError(t, vb.Backend.Write(types.FileTypeConfig, 0, &headers, &out))
	require.NoError(t, vb.LoadState())
	afterOpen := readSealedState(t, vb, key)

	start, err := vb.reserveSeqNum(context.Background(), 1)
	require.NoError(t, err)
	require.NoError(t, vb.SaveState())
	afterSave := readSealedState(t, vb, key)

	// The seal nonce is makeNonce(StateSeqNum, VolumeUUID), so a strictly higher
	// persisted StateSeqNum with the same VolumeUUID gives a new nonce.
	o, n, m := mustState(t, older), mustState(t, newer), mustState(t, out)
	prev := m
	for _, seal := range []VBState{afterOpen, afterSave} {
		assert.Equal(t, m.VolumeUUID, seal.VolumeUUID)
		assert.Greater(t, seal.StateSeqNum, prev.StateSeqNum)
		assert.Greater(t, seal.StateSeqNum, o.StateSeqNum)
		assert.Greater(t, seal.StateSeqNum, n.StateSeqNum)
		prev = seal
	}
	for _, s := range []VBState{o, n} {
		assert.GreaterOrEqual(t, start, s.SeqNumHighWater)
	}
}

// readSealedState reads the persisted config.json and checks that it opens
// under its own StateSeqNum before it returns the decoded state.
func readSealedState(t *testing.T, vb *VB, key *masterkey.Key) VBState {
	t.Helper()
	blob, err := vb.Backend.Read(types.FileTypeConfig, 0, 0, 0)
	require.NoError(t, err)
	_, _, err = openVBState(key.AEAD, key.Fingerprint, vb.VolumeName, computeVolumeNameHash(vb.VolumeName), blob)
	require.NoError(t, err)
	return mustState(t, blob)
}

func TestMergeRestoredState_Rejects(t *testing.T) {
	older, newer := mergeInputs(t)
	key := testKey(t, 0x42)

	flipped := bytes.Clone(older)
	i := bytes.Index(flipped, []byte(`"VolumeSize":`)) + len(`"VolumeSize":`)
	flipped[i] ^= 0x01

	cases := map[string]struct {
		name               string
		restored, existing []byte
		keySeed            byte
	}{
		"wrong key":            {"vol-merge", older, newer, 0x07},
		"wrong volume":         {"vol-other", older, newer, 0x42},
		"tampered restored":    {"vol-merge", flipped, newer, 0x42},
		"tampered existing":    {"vol-merge", older, flipped, 0x42},
		"truncated existing":   {"vol-merge", older, newer[:len(newer)/2], 0x42},
		"unencrypted restored": {"vol-merge", StateBody(older), newer, 0x42},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := MergeRestoredState(tc.name, testKey(t, tc.keySeed), tc.restored, tc.existing)
			require.Error(t, err)
		})
	}
	_, err := MergeRestoredState("vol-merge", nil, older, newer)
	require.Error(t, err)
	_, err = MergeRestoredState("vol-merge", key, older, newer)
	require.NoError(t, err)
}
