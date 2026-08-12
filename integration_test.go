package tengen_test

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/clnv/tengen"
	"github.com/clnv/tengen/agent"
	"github.com/clnv/tengen/client"
	"github.com/clnv/tengen/controller"
	"github.com/clnv/tengen/load"
	"github.com/clnv/tengen/metrics"
	"github.com/clnv/tengen/workload"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
)

type integrationInstance struct{}
type integrationVU struct{}

func (integrationInstance) NewVU(context.Context, workload.VUInfo) (workload.VU, error) {
	return integrationVU{}, nil
}
func (integrationInstance) Close(context.Context) error { return nil }
func (integrationVU) Run(context.Context, *metrics.Recorder) workload.Outcome {
	return workload.OK()
}
func (integrationVU) Close(context.Context) error { return nil }

func integrationRegistry(t *testing.T) (*workload.Registry, workload.Ref) {
	t.Helper()
	registry := workload.NewRegistry()
	if err := workload.Register(registry, workload.Registration[struct{}]{
		Name: "noop", Version: "v1",
		Build: func(context.Context, struct{}, workload.AgentInfo) (workload.Instance, error) {
			return integrationInstance{}, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	ref, err := workload.Reference(registry, "noop", struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	return registry, ref
}

func startController(t *testing.T, ctx context.Context, stateDir string, listener net.Listener) *controller.Server {
	t.Helper()
	server, err := controller.New(ctx, controller.Config{StateDir: stateDir, StartLead: 20 * time.Millisecond, PrepareTimeout: 2 * time.Second, MaxClockSkew: time.Second})
	if err != nil {
		listener.Close()
		t.Fatal(err)
	}
	go func() { _ = server.Serve(ctx, listener) }()
	return server
}

type switchingDialer struct {
	mu       sync.RWMutex
	listener *bufconn.Listener
}

func (d *switchingDialer) set(listener *bufconn.Listener) {
	d.mu.Lock()
	d.listener = listener
	d.mu.Unlock()
}

func (d *switchingDialer) dial(ctx context.Context, _ string) (net.Conn, error) {
	d.mu.RLock()
	listener := d.listener
	d.mu.RUnlock()
	return listener.DialContext(ctx)
}

func waitFor(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition was not met before timeout")
}

func closedTest(ref workload.Ref, duration time.Duration) tengen.Test {
	return tengen.Test{
		Name: "integration", Workload: ref, FinalizeTimeout: 2 * time.Second,
		Load: load.Model{Closed: &load.ClosedModel{Stages: []load.VUStage{{Duration: duration, From: 2, To: 2}}}},
	}
}

func completedCount(snapshot metrics.Snapshot) float64 {
	var completed float64
	for _, series := range snapshot.Series {
		if series.Name == "tengen_completed_total" {
			completed += series.Counter
		}
	}
	return completed
}

func TestDistributedRunCompletesAndPersistsSummary(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stateDir := filepath.Join(t.TempDir(), "state")
	listener := bufconn.Listen(4 << 20)
	dialer := &switchingDialer{listener: listener}
	server := startController(t, ctx, stateDir, listener)
	defer server.Close()
	defer listener.Close()
	registry, ref := integrationRegistry(t)
	runner, err := agent.New(agent.Config{
		ControllerAddress: "passthrough:///tengen", ID: "agent-one", Registry: registry, DialOptions: []grpc.DialOption{grpc.WithContextDialer(dialer.dial)},
		Capacity: tengen.Capacity{MaxVUs: 10, MaxInFlight: 10, RateWeight: 1}, FlushInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	agentCtx, stopAgent := context.WithCancel(ctx)
	defer stopAgent()
	go func() { _ = runner.Run(agentCtx) }()
	waitFor(t, 2*time.Second, func() bool { return server.AgentCount() == 1 })
	api, err := client.Dial(ctx, "passthrough:///tengen", grpc.WithContextDialer(dialer.dial))
	if err != nil {
		t.Fatal(err)
	}
	defer api.Close()
	run, err := api.Submit(ctx, closedTest(ref, 100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	var summary *tengen.Summary
	waitFor(t, 3*time.Second, func() bool {
		current, result, getErr := api.Get(ctx, run.ID)
		if getErr != nil {
			return false
		}
		summary = result
		return current.State == tengen.StateCompleted && result != nil
	})
	if summary.Degraded || len(summary.Agents) != 1 || !summary.Agents[0].Final {
		t.Fatalf("unexpected summary: %+v", summary)
	}
	if completedCount(summary.Totals) == 0 {
		t.Fatal("summary contains no completed iterations")
	}
	if summary.MeasuredDuration != 100*time.Millisecond || summary.Phases[0].Name != "stage-1" || summary.Phases[0].Role != load.RoleMeasurement {
		t.Fatalf("legacy stage was not normalized as measurement: %+v", summary)
	}
}

func TestStageRolesGroupMetricsAndExcludeNonMeasurementHeadlines(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stateDir := filepath.Join(t.TempDir(), "state")
	listener := bufconn.Listen(4 << 20)
	dialer := &switchingDialer{listener: listener}
	server := startController(t, ctx, stateDir, listener)
	defer server.Close()
	defer listener.Close()
	registry, ref := integrationRegistry(t)
	runner, err := agent.New(agent.Config{
		ControllerAddress: "passthrough:///tengen-stages", ID: "staged-agent", Registry: registry, DialOptions: []grpc.DialOption{grpc.WithContextDialer(dialer.dial)},
		Capacity: tengen.Capacity{MaxVUs: 10, MaxInFlight: 10, RateWeight: 1}, FlushInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = runner.Run(ctx) }()
	waitFor(t, 2*time.Second, func() bool { return server.AgentCount() == 1 })
	api, err := client.Dial(ctx, "passthrough:///tengen-stages", grpc.WithContextDialer(dialer.dial))
	if err != nil {
		t.Fatal(err)
	}
	defer api.Close()
	test := tengen.Test{
		Name: "stage roles", Workload: ref, FinalizeTimeout: 2 * time.Second,
		Load: load.Closed(
			load.WarmupVUs("connect", 2, 2, 50*time.Millisecond),
			load.HoldVUs("measure", 2, 80*time.Millisecond),
			load.CooldownVUs("drain", 2, 2, 50*time.Millisecond),
		),
	}
	run, err := api.Submit(ctx, test)
	if err != nil {
		t.Fatal(err)
	}
	var summary *tengen.Summary
	waitFor(t, 3*time.Second, func() bool {
		current, result, getErr := api.Get(ctx, run.ID)
		if getErr != nil {
			return false
		}
		summary = result
		return current.State == tengen.StateCompleted && result != nil
	})
	if summary.PlannedDuration != 180*time.Millisecond || summary.MeasuredDuration != 80*time.Millisecond {
		t.Fatalf("unexpected durations: planned=%s measured=%s", summary.PlannedDuration, summary.MeasuredDuration)
	}
	if len(summary.Phases) != 3 {
		t.Fatalf("phase count = %d", len(summary.Phases))
	}
	wantNames := []string{"connect", "measure", "drain"}
	wantRoles := []load.StageRole{load.RoleWarmup, load.RoleMeasurement, load.RoleCooldown}
	for index, phase := range summary.Phases {
		if phase.Name != wantNames[index] || phase.Role != wantRoles[index] || phase.IncludedInTotals != (phase.Role == load.RoleMeasurement) {
			t.Fatalf("phase %d metadata = %+v", index, phase)
		}
	}
	measurement := summary.Groups[load.RoleMeasurement]
	if measurement.Duration != summary.MeasuredDuration || completedCount(measurement.Metrics) != completedCount(summary.Totals) {
		t.Fatalf("headline totals differ from measurement group: %+v", summary)
	}
	allCompleted := completedCount(summary.Groups[load.RoleWarmup].Metrics) + completedCount(measurement.Metrics) + completedCount(summary.Groups[load.RoleCooldown].Metrics)
	if completedCount(summary.Totals) == 0 || allCompleted <= completedCount(summary.Totals) {
		t.Fatalf("warm-up/cool-down were not kept outside headline totals: %+v", summary)
	}
}

func TestControllerRestartKeepsAgentRunAlive(t *testing.T) {
	rootCtx, stopRoot := context.WithCancel(context.Background())
	defer stopRoot()
	stateDir := filepath.Join(t.TempDir(), "state")
	firstCtx, stopFirst := context.WithCancel(rootCtx)
	firstListener := bufconn.Listen(4 << 20)
	dialer := &switchingDialer{listener: firstListener}
	first := startController(t, firstCtx, stateDir, firstListener)
	address := "passthrough:///tengen-restart"
	registry, ref := integrationRegistry(t)
	runner, err := agent.New(agent.Config{
		ControllerAddress: address, ID: "durable-agent", Registry: registry, DialOptions: []grpc.DialOption{grpc.WithContextDialer(dialer.dial)},
		Capacity: tengen.Capacity{MaxVUs: 10, MaxInFlight: 10, RateWeight: 1}, FlushInterval: 20 * time.Millisecond, ReconnectMin: 20 * time.Millisecond, ReconnectMax: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	agentCtx, stopAgent := context.WithCancel(rootCtx)
	defer stopAgent()
	go func() { _ = runner.Run(agentCtx) }()
	waitFor(t, 2*time.Second, func() bool { return first.AgentCount() == 1 })
	api, err := client.Dial(rootCtx, address, grpc.WithContextDialer(dialer.dial))
	if err != nil {
		t.Fatal(err)
	}
	run, err := api.Submit(rootCtx, closedTest(ref, 500*time.Millisecond))
	api.Close()
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	stopFirst()
	first.Close()
	firstListener.Close()

	secondCtx, stopSecond := context.WithCancel(rootCtx)
	defer stopSecond()
	secondListener := bufconn.Listen(4 << 20)
	dialer.set(secondListener)
	second := startController(t, secondCtx, stateDir, secondListener)
	defer second.Close()
	defer secondListener.Close()
	waitFor(t, 3*time.Second, func() bool { return second.AgentCount() == 1 })
	secondAPI, err := client.Dial(rootCtx, address, grpc.WithContextDialer(dialer.dial))
	if err != nil {
		t.Fatal(err)
	}
	defer secondAPI.Close()
	var summary *tengen.Summary
	waitFor(t, 4*time.Second, func() bool {
		current, result, getErr := secondAPI.Get(rootCtx, run.ID)
		if getErr != nil && !errors.Is(getErr, context.Canceled) {
			return false
		}
		summary = result
		return current.State == tengen.StateCompleted && result != nil
	})
	if summary.Degraded || !summary.Agents[0].Final {
		t.Fatalf("recovered summary is degraded: %+v", summary)
	}
}

func TestAgentLossDoesNotRebalanceAndFinalizesDegraded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stateDir := filepath.Join(t.TempDir(), "state")
	listener := bufconn.Listen(4 << 20)
	dialer := &switchingDialer{listener: listener}
	server := startController(t, ctx, stateDir, listener)
	defer server.Close()
	defer listener.Close()
	registry, ref := integrationRegistry(t)
	firstCtx, stopFirst := context.WithCancel(ctx)
	secondCtx, stopSecond := context.WithCancel(ctx)
	defer stopFirst()
	defer stopSecond()
	for id, runnerCtx := range map[string]context.Context{"loss-a": firstCtx, "loss-b": secondCtx} {
		runner, err := agent.New(agent.Config{
			ControllerAddress: "passthrough:///tengen-loss", ID: id, Registry: registry, DialOptions: []grpc.DialOption{grpc.WithContextDialer(dialer.dial)},
			Capacity: tengen.Capacity{MaxVUs: 4, MaxInFlight: 4, RateWeight: 1}, FlushInterval: 20 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		go func() { _ = runner.Run(runnerCtx) }()
	}
	waitFor(t, 2*time.Second, func() bool { return server.AgentCount() == 2 })
	api, err := client.Dial(ctx, "passthrough:///tengen-loss", grpc.WithContextDialer(dialer.dial))
	if err != nil {
		t.Fatal(err)
	}
	defer api.Close()
	test := closedTest(ref, 200*time.Millisecond)
	test.Placement.MinAgents = 2
	test.Placement.MaxAgents = 2
	test.FinalizeTimeout = 100 * time.Millisecond
	run, err := api.Submit(ctx, test)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond)
	stopFirst()
	var summary *tengen.Summary
	waitFor(t, 2*time.Second, func() bool {
		current, result, getErr := api.Get(ctx, run.ID)
		if getErr != nil {
			return false
		}
		summary = result
		return current.State == tengen.StateCompleted && result != nil
	})
	if !summary.Degraded {
		t.Fatalf("expected degraded result: %+v", summary)
	}
	missing := 0
	for _, result := range summary.Agents {
		if result.Missing {
			missing++
		}
	}
	if missing != 1 {
		t.Fatalf("missing agents = %d, summary = %+v", missing, summary)
	}
}
