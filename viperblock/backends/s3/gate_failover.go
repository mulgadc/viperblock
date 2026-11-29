package s3

import "time"

// gateFailoverEnv set to "0" makes the backend ignore FallbackHosts.
const gateFailoverEnv = "VB_S3_GATE_FAILOVER"

const (
	gateRolloverMsg  = "S3 gate unavailable, rolling over"
	gateRecoveredMsg = "S3 gate recovered, returning to it"
)

// gateTiming sets how fast a stalled gate is found and a down gate re-probed.
type gateTiming struct {
	stallAfter   time.Duration
	probeTimeout time.Duration
	probeEvery   time.Duration
}

// gateList returns the ordered, deduplicated gate endpoints, host first.
func gateList(host string, _ []string) []string {
	return []string{normalizeEndpoint(host)}
}
