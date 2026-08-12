package placement

import (
	"testing"
	"time"

	"github.com/clnv/tengen"
	"github.com/clnv/tengen/load"
	"github.com/clnv/tengen/workload"
)

func compatible(id string, capacity tengen.Capacity) Agent {
	return Agent{ID: id, SessionID: id + "-session", Connected: true, Capacity: capacity, Workloads: map[string]string{"noop": "v1"}}
}

func TestWeightedOpenAllocationPreservesTotals(t *testing.T) {
	test := tengen.Test{
		Name: "open", Workload: workload.Ref{Name: "noop", Version: "v1", Config: []byte("{}")},
		Load: load.Model{Open: &load.OpenModel{MaxInFlight: 9, Stages: []load.RateStage{{Name: "measured ramp", Role: load.RoleMeasurement, Duration: time.Second, From: 900, To: 1800}}}},
	}
	agents := []Agent{
		compatible("a", tengen.Capacity{MaxVUs: 10, MaxInFlight: 3, RateWeight: 1}),
		compatible("b", tengen.Capacity{MaxVUs: 10, MaxInFlight: 10, RateWeight: 2}),
	}
	allocations, err := SelectAndAllocate(test, agents)
	if err != nil {
		t.Fatal(err)
	}
	if got := allocations[0].Test.Load.Open.MaxInFlight + allocations[1].Test.Load.Open.MaxInFlight; got != 9 {
		t.Fatalf("max in flight total = %d", got)
	}
	if got := allocations[0].Test.Load.Open.Stages[0].To + allocations[1].Test.Load.Open.Stages[0].To; got != 1800 {
		t.Fatalf("rate total = %v", got)
	}
	for _, allocation := range allocations {
		stage := allocation.Test.Load.Open.Stages[0]
		if stage.Name != "measured ramp" || stage.Role != load.RoleMeasurement {
			t.Fatalf("stage metadata was not preserved: %#v", stage)
		}
	}
}

func TestClosedAllocationHonorsCapacity(t *testing.T) {
	test := tengen.Test{
		Name: "closed", Workload: workload.Ref{Name: "noop", Version: "v1", Config: []byte("{}")},
		Load: load.Model{Closed: &load.ClosedModel{Stages: []load.VUStage{{Name: "warm-up", Role: load.RoleWarmup, Duration: time.Second, From: 5, To: 5}, {Name: "measure", Role: load.RoleMeasurement, Duration: time.Second, From: 5, To: 5}}}},
	}
	agents := []Agent{
		compatible("a", tengen.Capacity{MaxVUs: 2, MaxInFlight: 2, RateWeight: 1}),
		compatible("b", tengen.Capacity{MaxVUs: 10, MaxInFlight: 10, RateWeight: 1}),
	}
	allocations, err := SelectAndAllocate(test, agents)
	if err != nil {
		t.Fatal(err)
	}
	if got := allocations[0].Test.Load.Closed.Stages[0].From; got > 2 {
		t.Fatalf("first agent exceeds capacity: %d", got)
	}
	if got := allocations[0].Test.Load.Closed.Stages[0].From + allocations[1].Test.Load.Closed.Stages[0].From; got != 5 {
		t.Fatalf("VU total = %d", got)
	}
	for _, allocation := range allocations {
		stages := allocation.Test.Load.Closed.Stages
		if stages[0].Name != "warm-up" || stages[0].Role != load.RoleWarmup || stages[1].Name != "measure" || stages[1].Role != load.RoleMeasurement {
			t.Fatalf("stage metadata was not preserved: %#v", stages)
		}
	}
}
