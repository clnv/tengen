package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/clnv/tengen"
	"github.com/clnv/tengen/internal/model"
	"github.com/clnv/tengen/load"
	"github.com/clnv/tengen/metrics"
	"github.com/clnv/tengen/workload"
)

func testRun() tengen.Run {
	return tengen.Run{ID: "run", State: tengen.StateRunning, SubmittedAt: time.Now().UTC(), Test: tengen.Test{
		Name: "test", Workload: workload.Ref{Name: "noop", Version: "v1", Config: []byte("{}")},
		Load: load.Model{Closed: &load.ClosedModel{Stages: []load.VUStage{{Duration: time.Second, From: 1, To: 1}}}},
	}}
}

func TestMetricBatchesAreExactlyOnce(t *testing.T) {
	ctx := context.Background()
	state, err := Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	run := testRun()
	if err := state.CreateRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	assignment := model.Assignment{RunID: run.ID, AssignmentID: "assignment", Test: run.Test}
	if err := state.CreateAssignments(ctx, []Assignment{{ID: assignment.AssignmentID, RunID: run.ID, AgentID: "agent", SessionID: "session", Assignment: assignment}}); err != nil {
		t.Fatal(err)
	}
	payload := model.MetricPayload{Phases: []model.PhaseMetrics{{Index: 0, Metrics: metrics.Snapshot{Series: []metrics.Series{{Name: "count", Kind: metrics.CounterKind, Counter: 2}}}}}}
	if accepted, err := state.ApplyBatch(ctx, run.ID, assignment.AssignmentID, 1, false, payload); err != nil || !accepted {
		t.Fatalf("first batch: %v, %v", accepted, err)
	}
	if accepted, err := state.ApplyBatch(ctx, run.ID, assignment.AssignmentID, 1, false, payload); err != nil || !accepted {
		t.Fatalf("replay: %v, %v", accepted, err)
	}
	if _, err := state.ApplyBatch(ctx, run.ID, assignment.AssignmentID, 3, false, payload); !errors.Is(err, ErrOutOfOrder) {
		t.Fatalf("out of order error = %v", err)
	}
	assignments, err := state.Assignments(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got := assignments[0].Metrics.Phases[0].Metrics.Series[0].Counter; got != 2 {
		t.Fatalf("replay was double-counted: %v", got)
	}
}

func TestFinalizedRunRejectsLateBatch(t *testing.T) {
	ctx := context.Background()
	state, err := Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	run := testRun()
	if err := state.CreateRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	assignment := model.Assignment{RunID: run.ID, AssignmentID: "assignment", Test: run.Test}
	if err := state.CreateAssignments(ctx, []Assignment{{ID: assignment.AssignmentID, RunID: run.ID, AgentID: "agent", SessionID: "session", Assignment: assignment}}); err != nil {
		t.Fatal(err)
	}
	run.State = tengen.StateCompleted
	run.EndAt = time.Now().UTC()
	if err := state.SaveSummary(ctx, run, tengen.Summary{ID: run.ID, State: run.State}); err != nil {
		t.Fatal(err)
	}
	if _, err := state.ApplyBatch(ctx, run.ID, assignment.AssignmentID, 1, true, model.MetricPayload{}); !errors.Is(err, ErrFinalized) {
		t.Fatalf("late batch error = %v", err)
	}
}
