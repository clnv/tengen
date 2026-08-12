package command

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/clnv/tengen"
	"github.com/clnv/tengen/load"
)

type fakeDashboardAPI struct {
	runs    []tengen.Run
	run     tengen.Run
	summary *tengen.Summary
	err     error
}

type recordingDashboardAPI struct {
	started tengen.Run
	stopped tengen.Run
	summary *tengen.Summary
}

func (api *recordingDashboardAPI) List(context.Context, int) ([]tengen.Run, error) {
	return nil, nil
}

func (api *recordingDashboardAPI) Get(context.Context, string) (tengen.Run, *tengen.Summary, error) {
	return api.started, api.summary, nil
}

func (api *recordingDashboardAPI) Submit(_ context.Context, test tengen.Test) (tengen.Run, error) {
	api.started = tengen.Run{ID: "run-started", State: tengen.StateSubmitted, Test: test}
	return api.started, nil
}

func (api *recordingDashboardAPI) Stop(context.Context, string, string) (tengen.Run, *tengen.Summary, error) {
	api.stopped.State = tengen.StateCanceled
	return api.stopped, api.summary, nil
}

func (api fakeDashboardAPI) List(context.Context, int) ([]tengen.Run, error) {
	return api.runs, api.err
}

func (api fakeDashboardAPI) Get(context.Context, string) (tengen.Run, *tengen.Summary, error) {
	return api.run, api.summary, api.err
}

func (api fakeDashboardAPI) Submit(context.Context, tengen.Test) (tengen.Run, error) {
	return api.run, api.err
}

func (api fakeDashboardAPI) Stop(context.Context, string, string) (tengen.Run, *tengen.Summary, error) {
	return api.run, api.summary, api.err
}

func TestDashboardLoadsRunsAndOpensSummary(t *testing.T) {
	now := time.Date(2026, 8, 11, 8, 30, 0, 0, time.UTC)
	run := tengen.Run{ID: "run-123", State: tengen.StateCompleted, SubmittedAt: now, Test: tengen.Test{Name: "checkout"}}
	summary := &tengen.Summary{
		ID: run.ID, State: run.State, PlannedDuration: 15 * time.Second, MeasuredDuration: 10 * time.Second,
		OfferedRate: 100, CompletedRate: 99,
		Groups: map[load.StageRole]tengen.GroupSummary{
			load.RoleWarmup:      {Duration: 5 * time.Second, OfferedRate: 50, CompletedRate: 50},
			load.RoleMeasurement: {Duration: 10 * time.Second, OfferedRate: 100, CompletedRate: 99},
			load.RoleCooldown:    {},
		},
		Phases: []tengen.PhaseSummary{{Name: "steady", Role: load.RoleMeasurement, IncludedInTotals: true, Duration: 10 * time.Second, OfferedRate: 100, CompletedRate: 99}},
	}
	model := newDashboardModel(context.Background(), fakeDashboardAPI{runs: []tengen.Run{run}, run: run, summary: summary}, "controller:7070", 100, time.Second, nil)
	updated, _ := model.Update(runsLoadedMsg{runs: []tengen.Run{run}})
	model = updated.(dashboardModel)
	if len(model.table.Rows()) != 1 || model.table.Rows()[0][0] != run.ID {
		t.Fatalf("table rows = %#v", model.table.Rows())
	}
	if view := model.View(); !view.AltScreen || !strings.Contains(view.Content, "checkout") {
		t.Fatalf("list view = %#v", view)
	}

	updated, command := model.Update(tea.KeyPressMsg(tea.Key{Code: tea.KeyEnter}))
	model = updated.(dashboardModel)
	if model.mode != dashboardDetail || command == nil {
		t.Fatalf("enter did not open detail: mode=%v command=%v", model.mode, command)
	}
	message := command()
	detail, ok := message.(detailLoadedMsg)
	if !ok {
		t.Fatalf("detail command returned %T", message)
	}
	updated, _ = model.Update(detail)
	model = updated.(dashboardModel)
	view := model.viewport.GetContent()
	for _, expected := range []string{"Headline measurement", "Role groups", "steady", "100.00/s"} {
		if !strings.Contains(view, expected) {
			t.Fatalf("detail view missing %q:\n%s", expected, view)
		}
	}
}

func TestDashboardShowsRefreshFailure(t *testing.T) {
	model := newDashboardModel(context.Background(), fakeDashboardAPI{}, "controller:7070", 10, time.Second, nil)
	updated, _ := model.Update(runsLoadedMsg{err: errors.New("offline")})
	view := updated.(dashboardModel).View().Content
	if !strings.Contains(view, "Refresh failed: offline") {
		t.Fatalf("failure view = %q", view)
	}
}

func TestDashboardStartsCompiledScenario(t *testing.T) {
	api := &recordingDashboardAPI{}
	scenario := Scenario{Name: "smoke", Description: "default smoke test", Build: func(context.Context) (tengen.Test, error) {
		return tengen.Test{Name: "from-ui"}, nil
	}}
	model := newDashboardModel(context.Background(), api, "controller:7070", 10, time.Second, []Scenario{scenario})
	updated, _ := model.Update(tea.KeyPressMsg(tea.Key{Text: "n", Code: 'n'}))
	model = updated.(dashboardModel)
	if model.mode != dashboardScenarios {
		t.Fatalf("mode = %v", model.mode)
	}
	updated, command := model.Update(tea.KeyPressMsg(tea.Key{Code: tea.KeyEnter}))
	model = updated.(dashboardModel)
	message := command()
	started, ok := message.(runStartedMsg)
	if !ok || started.err != nil || started.run.Test.Name != "from-ui" {
		t.Fatalf("start result = %#v", message)
	}
	updated, _ = model.Update(started)
	model = updated.(dashboardModel)
	if model.mode != dashboardDetail || model.selectedID != "run-started" {
		t.Fatalf("start did not open run: mode=%v id=%q", model.mode, model.selectedID)
	}
}

func TestDashboardConfirmsAndStopsActiveRun(t *testing.T) {
	run := tengen.Run{ID: "run-active", State: tengen.StateRunning, Test: tengen.Test{Name: "active"}}
	api := &recordingDashboardAPI{stopped: run}
	model := newDashboardModel(context.Background(), api, "controller:7070", 10, time.Second, nil)
	updated, _ := model.Update(runsLoadedMsg{runs: []tengen.Run{run}})
	model = updated.(dashboardModel)
	updated, _ = model.Update(tea.KeyPressMsg(tea.Key{Text: "s", Code: 's'}))
	model = updated.(dashboardModel)
	if model.mode != dashboardConfirmStop {
		t.Fatalf("mode = %v", model.mode)
	}
	updated, command := model.Update(tea.KeyPressMsg(tea.Key{Text: "y", Code: 'y'}))
	model = updated.(dashboardModel)
	message := command()
	stopped, ok := message.(runStoppedMsg)
	if !ok || stopped.err != nil || stopped.run.State != tengen.StateCanceled {
		t.Fatalf("stop result = %#v", message)
	}
	updated, _ = model.Update(stopped)
	model = updated.(dashboardModel)
	if model.mode != dashboardDetail || !strings.Contains(model.notice, "Stop requested") {
		t.Fatalf("stop did not open result: mode=%v notice=%q", model.mode, model.notice)
	}
}

func TestDashboardCommandIsInstalled(t *testing.T) {
	root, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	command, _, err := root.Find([]string{"dashboard"})
	if err != nil || command == nil || command.Name() != "dashboard" {
		t.Fatalf("dashboard command not installed: %v", err)
	}
	for _, flag := range []string{"controller", "limit", "refresh"} {
		if command.Flags().Lookup(flag) == nil {
			t.Fatalf("missing --%s", flag)
		}
	}
}

func TestControllerCommandOffersInteractiveUI(t *testing.T) {
	root, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	command, _, err := root.Find([]string{"controller"})
	if err != nil {
		t.Fatal(err)
	}
	for _, flag := range []string{"ui", "ui-limit", "ui-refresh"} {
		if command.Flags().Lookup(flag) == nil {
			t.Fatalf("missing --%s", flag)
		}
	}
	for input, want := range map[string]string{"0.0.0.0:7070": "127.0.0.1:7070", "[::]:8080": "127.0.0.1:8080", "10.0.0.8:9090": "10.0.0.8:9090"} {
		if got := localControllerAddress(input); got != want {
			t.Errorf("localControllerAddress(%q) = %q, want %q", input, got, want)
		}
	}
}
