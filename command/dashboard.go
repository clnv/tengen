package command

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"charm.land/bubbles/v2/spinner"
	"charm.land/bubbles/v2/table"
	"charm.land/bubbles/v2/viewport"
	tea "charm.land/bubbletea/v2"
	"github.com/clnv/tengen"
	"github.com/clnv/tengen/client"
	"github.com/clnv/tengen/load"
	"github.com/spf13/cobra"
)

type dashboardAPI interface {
	List(context.Context, int) ([]tengen.Run, error)
	Get(context.Context, string) (tengen.Run, *tengen.Summary, error)
	Submit(context.Context, tengen.Test) (tengen.Run, error)
	Stop(context.Context, string, string) (tengen.Run, *tengen.Summary, error)
}

type dashboardMode uint8

const (
	dashboardRuns dashboardMode = iota
	dashboardDetail
	dashboardScenarios
	dashboardConfirmStop
)

type runsLoadedMsg struct {
	runs []tengen.Run
	err  error
}

type detailLoadedMsg struct {
	run     tengen.Run
	summary *tengen.Summary
	err     error
}

type runStartedMsg struct {
	run tengen.Run
	err error
}

type runStoppedMsg struct {
	run     tengen.Run
	summary *tengen.Summary
	err     error
}

type dashboardRefreshMsg struct{}

type dashboardModel struct {
	ctx        context.Context
	api        dashboardAPI
	address    string
	limit      int
	refresh    time.Duration
	mode       dashboardMode
	returnMode dashboardMode
	table      table.Model
	scenarios  table.Model
	viewport   viewport.Model
	spinner    spinner.Model
	runs       []tengen.Run
	builders   []Scenario
	selectedID string
	currentRun tengen.Run
	notice     string
	loading    bool
	err        error
	width      int
	height     int
}

func newDashboardModel(ctx context.Context, api dashboardAPI, address string, limit int, refresh time.Duration, builders []Scenario) dashboardModel {
	runsTable := table.New(
		table.WithColumns(dashboardColumns(100)),
		table.WithFocused(true),
		table.WithHeight(16),
		table.WithWidth(100),
	)
	detail := viewport.New(viewport.WithWidth(100), viewport.WithHeight(16))
	detail.SoftWrap = true
	scenarioRows := make([]table.Row, 0, len(builders))
	for _, scenario := range builders {
		scenarioRows = append(scenarioRows, table.Row{scenario.Name, scenario.Description})
	}
	scenarios := table.New(
		table.WithColumns(dashboardScenarioColumns(100)),
		table.WithRows(scenarioRows),
		table.WithFocused(true),
		table.WithHeight(16),
		table.WithWidth(100),
	)
	return dashboardModel{
		ctx: ctx, api: api, address: address, limit: limit, refresh: refresh,
		table: runsTable, scenarios: scenarios, viewport: detail, spinner: spinner.New(spinner.WithSpinner(spinner.Dot)),
		builders: append([]Scenario(nil), builders...),
		loading:  true, width: 100, height: 24,
	}
}

func (model dashboardModel) Init() tea.Cmd {
	return tea.Batch(model.spinner.Tick, model.fetchCurrent())
}

func (model dashboardModel) Update(message tea.Msg) (tea.Model, tea.Cmd) {
	var commands []tea.Cmd
	switch message := message.(type) {
	case tea.WindowSizeMsg:
		model.resize(message.Width, message.Height)
	case tea.KeyPressMsg:
		switch message.String() {
		case "q", "ctrl+c":
			return model, tea.Quit
		case "r":
			if !model.loading && (model.mode == dashboardRuns || model.mode == dashboardDetail) {
				model.loading = true
				return model, model.fetchCurrent()
			}
		case "n":
			if model.mode == dashboardConfirmStop {
				model.mode = model.returnMode
				return model, nil
			}
			if len(model.builders) > 0 && (model.mode == dashboardRuns || model.mode == dashboardDetail) {
				model.returnMode = model.mode
				model.mode = dashboardScenarios
				model.err = nil
				model.notice = "Choose a compiled scenario; its current flag defaults will be used."
				return model, nil
			}
		case "s":
			if model.mode == dashboardRuns || model.mode == dashboardDetail {
				run, ok := model.selectedRun()
				if !ok {
					model.notice = "Select a run first."
					return model, nil
				}
				if run.State.Terminal() {
					model.notice = "Run " + run.ID + " is already terminal."
					return model, nil
				}
				model.selectedID = run.ID
				model.currentRun = run
				model.returnMode = model.mode
				model.mode = dashboardConfirmStop
				model.notice = ""
				return model, nil
			}
		case "y":
			if model.mode == dashboardConfirmStop {
				model.loading = true
				return model, model.stopSelected()
			}
		case "enter":
			switch model.mode {
			case dashboardRuns:
				row := model.table.SelectedRow()
				if len(row) > 0 {
					model.selectedID = row[0]
					model.mode = dashboardDetail
					model.loading = true
					model.err = nil
					model.viewport.SetContent("Loading run " + model.selectedID + "…")
					return model, model.fetchCurrent()
				}
			case dashboardScenarios:
				index := model.scenarios.Cursor()
				if index >= 0 && index < len(model.builders) {
					model.loading = true
					model.err = nil
					model.notice = "Starting " + model.builders[index].Name + "…"
					return model, model.startScenario(index)
				}
			}
		case "esc", "backspace":
			switch model.mode {
			case dashboardDetail:
				model.mode = dashboardRuns
				model.loading = true
				model.err = nil
				return model, model.fetchCurrent()
			case dashboardScenarios, dashboardConfirmStop:
				model.mode = model.returnMode
				model.notice = ""
				return model, nil
			}
		}
	case runsLoadedMsg:
		model.loading = false
		model.err = message.err
		if message.err == nil {
			model.setRuns(message.runs)
		}
		commands = append(commands, scheduleDashboardRefresh(model.refresh))
	case detailLoadedMsg:
		model.loading = false
		model.err = message.err
		if message.err == nil {
			model.currentRun = message.run
			model.viewport.SetContent(formatRunDetail(message.run, message.summary))
		}
		commands = append(commands, scheduleDashboardRefresh(model.refresh))
	case runStartedMsg:
		model.loading = false
		model.err = message.err
		if message.err != nil {
			model.notice = "Could not start scenario."
			model.mode = dashboardScenarios
			break
		}
		model.selectedID = message.run.ID
		model.currentRun = message.run
		model.mode = dashboardDetail
		model.loading = true
		model.notice = "Started run " + message.run.ID
		model.viewport.SetContent(formatRunDetail(message.run, nil))
		commands = append(commands, model.fetchCurrent())
	case runStoppedMsg:
		model.loading = false
		model.err = message.err
		if message.err != nil {
			model.mode = model.returnMode
			model.notice = "Could not stop run."
			break
		}
		model.selectedID = message.run.ID
		model.currentRun = message.run
		model.mode = dashboardDetail
		model.notice = "Stop requested for " + message.run.ID
		model.viewport.SetContent(formatRunDetail(message.run, message.summary))
		commands = append(commands, scheduleDashboardRefresh(model.refresh))
	case dashboardRefreshMsg:
		if !model.loading {
			model.loading = true
			commands = append(commands, model.fetchCurrent())
		}
	}

	var componentCommand tea.Cmd
	model.spinner, componentCommand = model.spinner.Update(message)
	commands = append(commands, componentCommand)
	switch model.mode {
	case dashboardRuns:
		model.table, componentCommand = model.table.Update(message)
	case dashboardDetail:
		model.viewport, componentCommand = model.viewport.Update(message)
	case dashboardScenarios:
		model.scenarios, componentCommand = model.scenarios.Update(message)
	}
	commands = append(commands, componentCommand)
	return model, tea.Batch(commands...)
}

func (model dashboardModel) View() tea.View {
	var content strings.Builder
	fmt.Fprintf(&content, "Tengen Dashboard  %s\n", model.address)
	if model.loading {
		fmt.Fprintf(&content, "%s Refreshing…\n\n", model.spinner.View())
	} else if model.err != nil {
		label := "Error"
		if model.mode == dashboardRuns || model.mode == dashboardDetail {
			label = "Refresh failed"
		}
		fmt.Fprintf(&content, "%s: %v\n\n", label, model.err)
	} else {
		content.WriteString("\n")
	}
	if model.notice != "" {
		fmt.Fprintf(&content, "%s\n\n", model.notice)
	}
	startHelp := ""
	if len(model.builders) > 0 {
		startHelp = "  n start"
	}
	switch model.mode {
	case dashboardRuns:
		content.WriteString(model.table.View())
		fmt.Fprintf(&content, "\n\n↑/k ↓/j navigate  enter details%s  s stop  r refresh  q quit", startHelp)
	case dashboardDetail:
		content.WriteString(model.viewport.View())
		fmt.Fprintf(&content, "\n\n↑/k ↓/j scroll  esc back%s  s stop  r refresh  q quit", startHelp)
	case dashboardScenarios:
		content.WriteString("Start a compiled scenario\n\n")
		content.WriteString(model.scenarios.View())
		content.WriteString("\n\n↑/k ↓/j navigate  enter start with defaults  esc cancel  q quit")
	case dashboardConfirmStop:
		fmt.Fprintf(&content, "Stop run %s?\n\n", model.currentRun.ID)
		content.WriteString("The controller will cancel connected agents immediately. Disconnected agents receive the stop after reconnecting.\n\n")
		content.WriteString("y confirm  n/esc cancel  q quit")
	}
	view := tea.NewView(content.String())
	view.AltScreen = true
	view.WindowTitle = "Tengen Dashboard"
	return view
}

func (model *dashboardModel) resize(width, height int) {
	model.width = max(width, 40)
	model.height = max(height, 10)
	contentHeight := max(model.height-6, 4)
	model.table.SetColumns(dashboardColumns(model.width))
	model.table.SetWidth(model.width)
	model.table.SetHeight(contentHeight)
	model.scenarios.SetColumns(dashboardScenarioColumns(model.width))
	model.scenarios.SetWidth(model.width)
	model.scenarios.SetHeight(contentHeight)
	model.viewport.SetWidth(model.width)
	model.viewport.SetHeight(contentHeight)
}

func dashboardScenarioColumns(width int) []table.Column {
	nameWidth := min(30, max(12, width/3))
	return []table.Column{
		{Title: "Scenario", Width: nameWidth},
		{Title: "Description", Width: max(20, width-nameWidth-6)},
	}
}

func dashboardColumns(width int) []table.Column {
	usable := max(width-10, 30)
	idWidth := min(34, max(12, usable/3))
	stateWidth := 16
	nameWidth := max(12, usable-idWidth-stateWidth-20)
	return []table.Column{
		{Title: "Run ID", Width: idWidth},
		{Title: "State", Width: stateWidth},
		{Title: "Name", Width: nameWidth},
		{Title: "Submitted", Width: 19},
	}
}

func (model *dashboardModel) setRuns(runs []tengen.Run) {
	selected := model.selectedID
	if row := model.table.SelectedRow(); selected == "" && len(row) > 0 {
		selected = row[0]
	}
	model.runs = append([]tengen.Run(nil), runs...)
	rows := make([]table.Row, 0, len(runs))
	selectedIndex := 0
	for index, run := range runs {
		state := string(run.State)
		if run.Degraded {
			state += " !"
		}
		rows = append(rows, table.Row{run.ID, state, run.Test.Name, run.SubmittedAt.Local().Format("2006-01-02 15:04:05")})
		if run.ID == selected {
			selectedIndex = index
		}
	}
	model.table.SetRows(rows)
	if len(rows) > 0 {
		model.table.SetCursor(selectedIndex)
	}
}

func (model dashboardModel) selectedRun() (tengen.Run, bool) {
	if model.mode == dashboardDetail && model.currentRun.ID != "" {
		return model.currentRun, true
	}
	row := model.table.SelectedRow()
	if len(row) == 0 {
		return tengen.Run{}, false
	}
	for _, run := range model.runs {
		if run.ID == row[0] {
			return run, true
		}
	}
	return tengen.Run{}, false
}

func (model dashboardModel) startScenario(index int) tea.Cmd {
	scenario := model.builders[index]
	return func() tea.Msg {
		test, err := scenario.Build(model.ctx)
		if err != nil {
			return runStartedMsg{err: err}
		}
		run, err := model.api.Submit(model.ctx, test)
		return runStartedMsg{run: run, err: err}
	}
}

func (model dashboardModel) stopSelected() tea.Cmd {
	return func() tea.Msg {
		run, summary, err := model.api.Stop(model.ctx, model.selectedID, "stopped from interactive controller")
		return runStoppedMsg{run: run, summary: summary, err: err}
	}
}

func (model dashboardModel) fetchCurrent() tea.Cmd {
	if model.mode == dashboardDetail && model.selectedID != "" {
		return func() tea.Msg {
			run, summary, err := model.api.Get(model.ctx, model.selectedID)
			return detailLoadedMsg{run: run, summary: summary, err: err}
		}
	}
	return func() tea.Msg {
		runs, err := model.api.List(model.ctx, model.limit)
		return runsLoadedMsg{runs: runs, err: err}
	}
}

func scheduleDashboardRefresh(interval time.Duration) tea.Cmd {
	return tea.Tick(interval, func(time.Time) tea.Msg { return dashboardRefreshMsg{} })
}

func formatRunDetail(run tengen.Run, summary *tengen.Summary) string {
	var content strings.Builder
	fmt.Fprintf(&content, "Run %s\n\n", run.ID)
	fmt.Fprintf(&content, "Name:       %s\nState:      %s\nSubmitted:  %s\n", run.Test.Name, run.State, run.SubmittedAt.Local().Format(time.RFC3339))
	if !run.StartAt.IsZero() {
		fmt.Fprintf(&content, "Start:      %s\n", run.StartAt.Local().Format(time.RFC3339))
	}
	if run.Degraded {
		fmt.Fprintf(&content, "Degraded:   yes (%s)\n", strings.Join(run.Reasons, "; "))
	}
	if summary == nil {
		fmt.Fprintf(&content, "\nWaiting for final summary. Planned duration: %s\n", run.Test.Load.Duration())
		return content.String()
	}
	fmt.Fprintf(&content, "\nHeadline measurement\n")
	fmt.Fprintf(&content, "  Duration:       %s of %s planned\n", summary.MeasuredDuration, summary.PlannedDuration)
	fmt.Fprintf(&content, "  Offered rate:   %.2f/s\n", summary.OfferedRate)
	fmt.Fprintf(&content, "  Completed rate: %.2f/s\n", summary.CompletedRate)
	fmt.Fprintf(&content, "  Degraded:       %t\n", summary.Degraded)

	content.WriteString("\nRole groups\n")
	for _, role := range []load.StageRole{load.RoleWarmup, load.RoleMeasurement, load.RoleCooldown} {
		group := summary.Groups[role]
		fmt.Fprintf(&content, "  %-11s %10s  offered %12.2f/s  completed %12.2f/s\n", role, group.Duration, group.OfferedRate, group.CompletedRate)
	}

	content.WriteString("\nPhases\n")
	for _, phase := range summary.Phases {
		marker := " "
		if phase.IncludedInTotals {
			marker = "*"
		}
		fmt.Fprintf(&content, "%s %-20s %-11s %10s  offered %12.2f/s  completed %12.2f/s\n", marker, phase.Name, phase.Role, phase.Duration, phase.OfferedRate, phase.CompletedRate)
	}
	fmt.Fprintf(&content, "\nAgents: %d", len(summary.Agents))
	missing := 0
	for _, agent := range summary.Agents {
		if agent.Missing {
			missing++
		}
	}
	fmt.Fprintf(&content, " participating, %d missing\n", missing)
	if len(summary.Reasons) > 0 {
		fmt.Fprintf(&content, "Reasons: %s\n", strings.Join(summary.Reasons, "; "))
	}
	return content.String()
}

func dashboardCommand(options Options) *cobra.Command {
	var address string
	var limit int
	var refresh time.Duration
	command := &cobra.Command{
		Use:     "dashboard",
		Aliases: []string{"ui"},
		Short:   "Browse live and historical runs interactively",
		RunE: func(command *cobra.Command, _ []string) error {
			if limit <= 0 {
				return fmt.Errorf("limit must be positive")
			}
			if refresh <= 0 {
				return fmt.Errorf("refresh must be positive")
			}
			api, err := client.Dial(command.Context(), address)
			if err != nil {
				return err
			}
			defer api.Close()
			return runDashboard(command, api, address, limit, refresh, options.Scenarios)
		},
	}
	command.Flags().StringVar(&address, "controller", "127.0.0.1:7070", "controller address")
	command.Flags().IntVar(&limit, "limit", 100, "maximum runs to display")
	command.Flags().DurationVar(&refresh, "refresh", time.Second, "live refresh interval")
	return command
}

func runDashboard(command *cobra.Command, api dashboardAPI, address string, limit int, refresh time.Duration, scenarios []Scenario) error {
	model := newDashboardModel(command.Context(), api, address, limit, refresh, scenarios)
	_, err := tea.NewProgram(
		model,
		tea.WithContext(command.Context()),
		tea.WithInput(command.InOrStdin()),
		tea.WithOutput(command.OutOrStdout()),
	).Run()
	if errors.Is(err, tea.ErrProgramKilled) || errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
