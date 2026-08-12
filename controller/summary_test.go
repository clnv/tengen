package controller

import (
	"testing"
	"time"

	"github.com/clnv/tengen"
	"github.com/clnv/tengen/load"
	"github.com/clnv/tengen/metrics"
)

func TestSortedPhaseSummariesRetainsPlannedPhasesWithoutMetrics(t *testing.T) {
	got := sortedPhaseSummaries(map[int]metrics.Snapshot{1: {Overflow: 3}}, 3)
	if len(got) != 3 || got[0].Index != 0 || got[1].Index != 1 || got[2].Index != 2 || got[1].Metrics.Overflow != 3 {
		t.Fatalf("summaries = %#v", got)
	}
}

func TestPhaseMetadataNormalizesLegacyStages(t *testing.T) {
	test := tengen.Test{Load: load.Model{Open: &load.OpenModel{Stages: []load.RateStage{{Duration: time.Second, From: 1, To: 1}}}}}
	name, role, duration := phaseMetadata(test, 0)
	if name != "stage-1" || role != load.RoleMeasurement || duration != time.Second {
		t.Fatalf("metadata = %q, %q, %s", name, role, duration)
	}
}
