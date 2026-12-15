package viperblock

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/mulgadc/bluebottle/pkg/masterkey"
)

// MergeRestoredState returns the restored sealed config.json with the counters
// raised above the existing one. SeqNumHighWater is the larger of the two and
// StateSeqNum is one above both, so no block or state nonce is used again.
func MergeRestoredState(volumeName string, key *masterkey.Key, restored, existing []byte) ([]byte, error) {
	if key == nil {
		return nil, errors.New("merge state: master key required")
	}
	nameHash := computeVolumeNameHash(volumeName)

	open := func(label string, blob []byte) (VBState, error) {
		var state VBState
		payload, _, err := openVBState(key.AEAD, key.Fingerprint, volumeName, nameHash, blob)
		if err != nil {
			return state, fmt.Errorf("merge state: %s: %w", label, err)
		}
		if err := json.Unmarshal(payload, &state); err != nil {
			return state, fmt.Errorf("merge state: %s: %w", label, err)
		}
		return state, nil
	}
	merged, err := open("restored", restored)
	if err != nil {
		return nil, err
	}
	current, err := open("existing", existing)
	if err != nil {
		return nil, err
	}

	merged.SeqNumHighWater = max(merged.SeqNumHighWater, current.SeqNumHighWater)
	merged.StateSeqNum = max(merged.StateSeqNum, current.StateSeqNum) + 1

	jsonData, err := json.Marshal(merged)
	if err != nil {
		return nil, fmt.Errorf("merge state: %w", err)
	}
	return sealVBState(key.AEAD, nameHash, merged.VolumeUUID, merged.StateSeqNum, jsonData), nil
}
