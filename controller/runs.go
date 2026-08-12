package controller

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/clnv/tengen"
	"github.com/clnv/tengen/internal/model"
	"github.com/clnv/tengen/internal/placement"
	protocol "github.com/clnv/tengen/internal/protocol/tengenv1"
	"github.com/clnv/tengen/internal/store"
	"github.com/clnv/tengen/load"
	"github.com/clnv/tengen/metrics"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Server) Submit(ctx context.Context, request *protocol.SubmitRequest) (*protocol.SubmitResponse, error) {
	var test tengen.Test
	if err := json.Unmarshal(request.TestJson, &test); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "decode test: %v", err)
	}
	test = test.WithDefaults()
	if err := test.Validate(); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	run := tengen.Run{ID: newID("run"), Test: test, State: tengen.StateSubmitted, SubmittedAt: time.Now().UTC()}
	if err := s.store.CreateRun(ctx, run); err != nil {
		return nil, status.Errorf(codes.Internal, "create run: %v", err)
	}
	allocations, err := placement.SelectAndAllocate(test, s.snapshotAgents())
	if err != nil {
		s.failRun(ctx, &run, err.Error())
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	run.State = tengen.StatePreparing
	if err := s.store.UpdateRun(ctx, run); err != nil {
		return nil, status.Errorf(codes.Internal, "prepare run: %v", err)
	}
	records := make([]store.Assignment, 0, len(allocations))
	for _, allocation := range allocations {
		id := newID("assignment")
		assignment := model.Assignment{RunID: run.ID, AssignmentID: id, Test: allocation.Test}
		records = append(records, store.Assignment{ID: id, RunID: run.ID, AgentID: allocation.Agent.ID, SessionID: allocation.Agent.SessionID, Assignment: assignment})
	}
	if err := s.store.CreateAssignments(ctx, records); err != nil {
		s.failRun(ctx, &run, err.Error())
		return nil, status.Errorf(codes.Internal, "persist assignments: %v", err)
	}
	prepareCtx, cancel := context.WithTimeout(ctx, s.config.PrepareTimeout)
	defer cancel()
	prepared := make([]store.Assignment, 0, len(records))
	for _, record := range records {
		agent := s.connected(record.AgentID, record.SessionID)
		if agent == nil {
			err = fmt.Errorf("agent %s disconnected during preparation", record.AgentID)
			break
		}
		channel := make(chan *protocol.PrepareResult, 1)
		s.waits.Store(record.ID, channel)
		assignmentJSON, marshalErr := marshal(record.Assignment)
		if marshalErr != nil {
			s.waits.Delete(record.ID)
			err = marshalErr
			break
		}
		sendErr := agent.send(&protocol.ConnectResponse{Payload: &protocol.ConnectResponse_Prepare{Prepare: &protocol.PrepareAssignment{RunId: run.ID, AssignmentId: record.ID, AssignmentJson: assignmentJSON}}})
		if sendErr != nil {
			s.waits.Delete(record.ID)
			err = sendErr
			break
		}
		select {
		case result := <-channel:
			s.waits.Delete(record.ID)
			if !result.Ready {
				err = fmt.Errorf("agent %s rejected assignment: %s", record.AgentID, result.Error)
			} else {
				prepared = append(prepared, record)
			}
		case <-prepareCtx.Done():
			s.waits.Delete(record.ID)
			err = fmt.Errorf("prepare assignments: %w", prepareCtx.Err())
		}
		if err != nil {
			break
		}
	}
	if err != nil {
		for _, record := range prepared {
			if agent := s.connected(record.AgentID, record.SessionID); agent != nil {
				_ = agent.send(&protocol.ConnectResponse{Payload: &protocol.ConnectResponse_Stop{Stop: &protocol.StopAssignment{RunId: run.ID, AssignmentId: record.ID, Reason: "prepare aborted"}}})
			}
		}
		s.failRun(ctx, &run, err.Error())
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	run.StartAt = time.Now().UTC().Add(s.config.StartLead)
	run.EndAt = run.StartAt.Add(test.Load.Duration())
	run.State = tengen.StateScheduled
	if err := s.store.UpdateRun(ctx, run); err != nil {
		s.failRun(ctx, &run, err.Error())
		return nil, status.Errorf(codes.Internal, "commit run: %v", err)
	}
	for _, record := range records {
		agent := s.connected(record.AgentID, record.SessionID)
		if agent == nil {
			run.Degraded = true
			run.Reasons = append(run.Reasons, "agent "+record.AgentID+" disconnected before commit")
			continue
		}
		if sendErr := agent.send(&protocol.ConnectResponse{Payload: &protocol.ConnectResponse_Commit{Commit: &protocol.CommitAssignment{RunId: run.ID, AssignmentId: record.ID, StartAtUnixNano: run.StartAt.UnixNano()}}}); sendErr != nil {
			run.Degraded = true
			run.Reasons = append(run.Reasons, "commit to agent "+record.AgentID+" failed")
		}
	}
	if run.Degraded {
		_ = s.store.UpdateRun(ctx, run)
	}
	s.startMonitor(context.WithoutCancel(ctx), run.ID)
	runJSON, _ := marshal(run)
	return &protocol.SubmitResponse{RunJson: runJSON}, nil
}

func (s *Server) Get(ctx context.Context, request *protocol.GetRequest) (*protocol.GetResponse, error) {
	run, summary, err := s.get(ctx, request.RunId)
	if err != nil {
		return nil, err
	}
	runJSON, _ := marshal(run)
	var summaryJSON []byte
	if summary.ID != "" {
		summaryJSON, _ = marshal(summary)
	}
	return &protocol.GetResponse{RunJson: runJSON, SummaryJson: summaryJSON}, nil
}

func (s *Server) List(ctx context.Context, request *protocol.ListRequest) (*protocol.ListResponse, error) {
	runs, err := s.store.ListRuns(ctx, int(request.Limit))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list runs: %v", err)
	}
	response := &protocol.ListResponse{RunsJson: make([][]byte, 0, len(runs))}
	for _, run := range runs {
		data, _ := marshal(run)
		response.RunsJson = append(response.RunsJson, data)
	}
	return response, nil
}

func (s *Server) Stop(ctx context.Context, request *protocol.StopRequest) (*protocol.StopResponse, error) {
	run, err := s.store.GetRun(ctx, request.RunId)
	if err != nil {
		return nil, mapStoreError(err)
	}
	if !run.State.Terminal() {
		reason := request.Reason
		if reason == "" {
			reason = "stopped by operator"
		}
		run.State = tengen.StateCanceled
		run.EndAt = time.Now().UTC()
		run.Reasons = append(run.Reasons, reason)
		assignments, _ := s.store.Assignments(ctx, run.ID)
		for _, assignment := range assignments {
			if agent := s.connected(assignment.AgentID, assignment.SessionID); agent != nil {
				_ = agent.send(&protocol.ConnectResponse{Payload: &protocol.ConnectResponse_Stop{Stop: &protocol.StopAssignment{RunId: run.ID, AssignmentId: assignment.ID, Reason: reason}}})
			}
		}
		if _, err := s.finalize(ctx, run); err != nil {
			return nil, status.Errorf(codes.Internal, "finalize stopped run: %v", err)
		}
	}
	run, summary, err := s.get(ctx, run.ID)
	if err != nil {
		return nil, err
	}
	runJSON, _ := marshal(run)
	summaryJSON, _ := marshal(summary)
	return &protocol.StopResponse{RunJson: runJSON, SummaryJson: summaryJSON}, nil
}

func (s *Server) Watch(request *protocol.WatchRequest, stream grpc.ServerStreamingServer[protocol.WatchResponse]) error {
	var previous string
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		run, summary, err := s.get(stream.Context(), request.RunId)
		if err != nil {
			return err
		}
		runJSON, _ := marshal(run)
		var summaryJSON []byte
		if summary.ID != "" {
			summaryJSON, _ = marshal(summary)
		}
		fingerprint := string(runJSON) + string(summaryJSON)
		if fingerprint != previous {
			if err := stream.Send(&protocol.WatchResponse{RunJson: runJSON, SummaryJson: summaryJSON}); err != nil {
				return err
			}
			previous = fingerprint
		}
		if run.State.Terminal() {
			return nil
		}
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-ticker.C:
		}
	}
}

func (s *Server) get(ctx context.Context, id string) (tengen.Run, tengen.Summary, error) {
	run, err := s.store.GetRun(ctx, id)
	if err != nil {
		return run, tengen.Summary{}, mapStoreError(err)
	}
	if !run.State.Terminal() {
		return run, tengen.Summary{}, nil
	}
	summary, err := s.store.Summary(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return run, tengen.Summary{}, nil
	}
	if err != nil {
		return run, summary, status.Errorf(codes.Internal, "get summary: %v", err)
	}
	return run, summary, nil
}

func mapStoreError(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return status.Error(codes.NotFound, "run not found")
	}
	return status.Error(codes.Internal, err.Error())
}

func (s *Server) failRun(ctx context.Context, run *tengen.Run, reason string) {
	run.State = tengen.StateFailed
	run.EndAt = time.Now().UTC()
	run.Reasons = append(run.Reasons, reason)
	if _, err := s.finalize(context.WithoutCancel(ctx), *run); err != nil {
		s.config.Logger.Error("finalize failed run", "run", run.ID, "error", err)
	}
}

func (s *Server) recoverRuns(ctx context.Context) {
	runs, err := s.store.ListRuns(ctx, 1000)
	if err != nil {
		s.config.Logger.Error("recover runs", "error", err)
		return
	}
	for _, run := range runs {
		switch run.State {
		case tengen.StateSubmitted, tengen.StatePreparing:
			s.failRun(ctx, &run, "controller restarted before assignment commit")
		case tengen.StateScheduled, tengen.StateRunning, tengen.StateAwaitingResults:
			s.startMonitor(ctx, run.ID)
		}
	}
}

func (s *Server) startMonitor(ctx context.Context, runID string) {
	if _, loaded := s.monitors.LoadOrStore(runID, struct{}{}); loaded {
		return
	}
	go func() {
		defer s.monitors.Delete(runID)
		s.monitor(ctx, runID)
	}()
}

func (s *Server) monitor(ctx context.Context, runID string) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		run, err := s.store.GetRun(ctx, runID)
		if err != nil || run.State.Terminal() {
			return
		}
		now := time.Now().UTC()
		if run.State == tengen.StateScheduled && !now.Before(run.StartAt) {
			run.State = tengen.StateRunning
			if err := s.store.UpdateRun(ctx, run); err != nil {
				return
			}
		}
		if (run.State == tengen.StateScheduled || run.State == tengen.StateRunning) && !now.Before(run.EndAt) {
			run.State = tengen.StateAwaitingResults
			if err := s.store.UpdateRun(ctx, run); err != nil {
				return
			}
		}
		if run.State == tengen.StateAwaitingResults {
			assignments, err := s.store.Assignments(ctx, run.ID)
			if err != nil {
				return
			}
			allFinal := len(assignments) > 0
			for _, assignment := range assignments {
				allFinal = allFinal && assignment.Final
			}
			if allFinal || !now.Before(run.EndAt.Add(run.Test.FinalizeTimeout)) {
				run.State = tengen.StateCompleted
				run.EndAt = now
				if _, err := s.finalize(ctx, run); err != nil {
					s.config.Logger.Error("finalize run", "run", run.ID, "error", err)
				}
				return
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Server) finalize(ctx context.Context, run tengen.Run) (tengen.Summary, error) {
	assignments, err := s.store.Assignments(ctx, run.ID)
	if err != nil {
		return tengen.Summary{}, err
	}
	phases := make(map[int]metrics.Snapshot)
	summary := tengen.Summary{ID: run.ID, Name: run.Test.Name, State: run.State, SubmittedAt: run.SubmittedAt, StartedAt: run.StartAt, EndedAt: run.EndAt, Degraded: run.Degraded, Reasons: append([]string(nil), run.Reasons...), Metadata: run.Test.Metadata}
	for _, assignment := range assignments {
		agentResult := tengen.AgentResult{ID: assignment.AgentID, Final: assignment.Final, Missing: !assignment.Final, LastSeq: assignment.LastSeq}
		summary.Agents = append(summary.Agents, agentResult)
		if !assignment.Final {
			summary.Degraded = true
			summary.Reasons = append(summary.Reasons, "missing final metrics from agent "+assignment.AgentID)
		}
		for _, phase := range assignment.Metrics.Phases {
			destination := phases[phase.Index]
			if err := metrics.Merge(&destination, phase.Metrics); err != nil {
				return summary, err
			}
			phases[phase.Index] = destination
		}
	}
	summary.Phases = sortedPhaseSummaries(phases, phaseCount(run.Test))
	summary.Groups = make(map[load.StageRole]tengen.GroupSummary, 3)
	for index := range summary.Phases {
		phase := &summary.Phases[index]
		phase.Name, phase.Role, phase.Duration = phaseMetadata(run.Test, phase.Index)
		phase.IncludedInTotals = phase.Role == load.RoleMeasurement
		seconds := phase.Duration.Seconds()
		if seconds > 0 {
			phase.OfferedRate = counterValue(phase.Metrics, "tengen_offered_total") / seconds
			phase.CompletedRate = counterValue(phase.Metrics, "tengen_completed_total") / seconds
		}
		group := summary.Groups[phase.Role]
		group.Duration += phase.Duration
		if err := metrics.Merge(&group.Metrics, phase.Metrics); err != nil {
			return summary, err
		}
		summary.Groups[phase.Role] = group
	}
	for role, group := range summary.Groups {
		if seconds := group.Duration.Seconds(); seconds > 0 {
			group.OfferedRate = counterValue(group.Metrics, "tengen_offered_total") / seconds
			group.CompletedRate = counterValue(group.Metrics, "tengen_completed_total") / seconds
		}
		summary.Groups[role] = group
	}
	summary.PlannedDuration = run.Test.Load.Duration()
	measurement := summary.Groups[load.RoleMeasurement]
	summary.MeasuredDuration = measurement.Duration
	summary.OfferedRate = measurement.OfferedRate
	summary.CompletedRate = measurement.CompletedRate
	summary.Totals = measurement.Metrics
	if _, ok := summary.Groups[load.RoleWarmup]; !ok {
		summary.Groups[load.RoleWarmup] = tengen.GroupSummary{}
	}
	if _, ok := summary.Groups[load.RoleCooldown]; !ok {
		summary.Groups[load.RoleCooldown] = tengen.GroupSummary{}
	}
	run.Degraded = summary.Degraded
	run.Reasons = summary.Reasons
	if err := s.store.SaveSummary(ctx, run, summary); err != nil {
		return summary, err
	}
	if err := s.writeArtifact(summary); err != nil {
		s.config.Logger.Error("write result artifact", "run", run.ID, "error", err)
		_ = s.store.AppendEvent(ctx, run.ID, "artifact_error", err.Error())
	}
	return summary, nil
}

func phaseCount(test tengen.Test) int {
	if test.Load.Open != nil {
		return len(test.Load.Open.Stages)
	}
	if test.Load.Closed != nil {
		return len(test.Load.Closed.Stages)
	}
	return 0
}

func phaseMetadata(test tengen.Test, index int) (string, load.StageRole, time.Duration) {
	if test.Load.Open != nil && index >= 0 && index < len(test.Load.Open.Stages) {
		stage := test.Load.Open.Stages[index]
		return stage.EffectiveName(index), stage.EffectiveRole(), stage.Duration
	}
	if test.Load.Closed != nil && index >= 0 && index < len(test.Load.Closed.Stages) {
		stage := test.Load.Closed.Stages[index]
		return stage.EffectiveName(index), stage.EffectiveRole(), stage.Duration
	}
	return fmt.Sprintf("stage-%d", index+1), load.RoleMeasurement, 0
}

func counterValue(snapshot metrics.Snapshot, name string) float64 {
	var result float64
	for _, series := range snapshot.Series {
		if series.Kind == metrics.CounterKind && series.Name == name {
			result += series.Counter
		}
	}
	return result
}
