//go:build integration

package viperblock

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestDatabaseLoadSoak: six simulated days of the prod database volume's
// write shape at 1/100 scale, encrypted. Stored chunk bytes stay at or
// below twice live bytes at the end of every day.
func TestDatabaseLoadSoak(t *testing.T) {
	load := dbLoad{
		journal: 8192, veryHot: 4096, warm: 88000, cold: 128000,
		tickBlocks: 8192, ticksPerDay: 32,
		journalShare: 0.10, veryHotShare: 0.25,
	}
	for day, ratio := range runDBLoad(t, load, 6, rigKey(t)) {
		t.Logf("day %d: stored/live %.2f", day+1, ratio)
		assert.LessOrEqual(t, ratio, 2.0, "day %d: stored/live", day+1)
	}
}
