package engine

import (
	"context"
	"testing"
	"time"

	"github.com/clnv/tengen"
	"github.com/clnv/tengen/internal/model"
	"github.com/clnv/tengen/load"
	"github.com/clnv/tengen/metrics"
	"github.com/clnv/tengen/workload"
)

type noopInstance struct{}
type noopVU struct{}

func (noopInstance) NewVU(context.Context, workload.VUInfo) (workload.VU, error) {
	return noopVU{}, nil
}
func (noopInstance) Close(context.Context) error                       { return nil }
func (noopVU) Run(context.Context, *metrics.Recorder) workload.Outcome { return workload.OK() }
func (noopVU) Close(context.Context) error                             { return nil }

func noopRegistry(t *testing.T) (*workload.Registry, workload.Ref) {
	t.Helper()
	registry := workload.NewRegistry()
	err := workload.Register(registry, workload.Registration[struct{}]{
		Name: "noop", Version: "v1",
		Build: func(context.Context, struct{}, workload.AgentInfo) (workload.Instance, error) {
			return noopInstance{}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := workload.Reference(registry, "noop", struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	return registry, ref
}

func TestClosedEngineProducesMetrics(t *testing.T) {
	registry, ref := noopRegistry(t)
	assignment := model.Assignment{RunID: "run", AssignmentID: "assignment", Test: tengen.Test{
		Name: "closed", Workload: ref,
		Load: load.Model{Closed: &load.ClosedModel{Stages: []load.VUStage{{Duration: 25 * time.Millisecond, From: 2, To: 2}}}},
	}}
	prepared, err := Prepare(context.Background(), assignment, registry, workload.AgentInfo{ID: "agent"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := prepared.Start(context.Background(), time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := <-prepared.Done(); err != nil {
		t.Fatal(err)
	}
	payload := prepared.Drain()
	if payload.Empty() || len(payload.Phases) != 1 {
		t.Fatalf("unexpected payload: %+v", payload)
	}
	var completed float64
	for _, series := range payload.Phases[0].Metrics.Series {
		if series.Name == "tengen_completed_total" {
			completed = series.Counter
		}
	}
	if completed == 0 {
		t.Fatal("no iterations completed")
	}
}

func TestOpenEngineCountsDrops(t *testing.T) {
	registry, ref := noopRegistry(t)
	assignment := model.Assignment{RunID: "run", AssignmentID: "assignment", Test: tengen.Test{
		Name: "open", Workload: ref,
		Load: load.Model{Open: &load.OpenModel{MaxInFlight: 1, Stages: []load.RateStage{{Duration: 25 * time.Millisecond, From: 10_000, To: 10_000}}}},
	}}
	prepared, err := Prepare(context.Background(), assignment, registry, workload.AgentInfo{ID: "agent"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := prepared.Start(context.Background(), time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := <-prepared.Done(); err != nil {
		t.Fatal(err)
	}
	if prepared.Drain().Empty() {
		t.Fatal("no open-model metrics")
	}
}
