package model

import (
	"testing"

	"github.com/clnv/tengen/metrics"
)

func TestDisconnectedPayloadCoalescingIsBounded(t *testing.T) {
	pending := MetricPayload{}
	delta := MetricPayload{Phases: []PhaseMetrics{{Index: 0, Metrics: metrics.Snapshot{Series: []metrics.Series{{Name: "completed", Kind: metrics.CounterKind, Counter: 1}}}}}}
	for range 10_000 {
		if err := pending.Merge(delta); err != nil {
			t.Fatal(err)
		}
	}
	if len(pending.Phases) != 1 || len(pending.Phases[0].Metrics.Series) != 1 {
		t.Fatalf("payload grew with operation count: %+v", pending)
	}
	if got := pending.Phases[0].Metrics.Series[0].Counter; got != 10_000 {
		t.Fatalf("counter = %v", got)
	}
}
