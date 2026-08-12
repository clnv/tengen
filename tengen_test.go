package tengen

import (
	"testing"
	"time"

	"github.com/clnv/tengen/load"
	"github.com/clnv/tengen/workload"
)

func TestTestDefaultsAndValidation(t *testing.T) {
	test := Test{
		Name: "smoke", Workload: workload.Ref{Name: "noop", Version: "v1", Config: []byte("{}")},
		Load: load.Model{Closed: &load.ClosedModel{Stages: []load.VUStage{{Duration: time.Second, From: 1, To: 1}}}},
	}
	if err := test.Validate(); err != nil {
		t.Fatal(err)
	}
	got := test.WithDefaults()
	if got.FinalizeTimeout != 5*time.Minute || got.Placement.MinAgents != 1 {
		t.Fatalf("unexpected defaults: %+v", got)
	}
}
