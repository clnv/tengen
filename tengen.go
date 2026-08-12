// Package tengen contains the public test-definition and result contracts.
package tengen

import (
	"errors"
	"fmt"
	"time"

	"github.com/clnv/tengen/load"
	"github.com/clnv/tengen/metrics"
	"github.com/clnv/tengen/workload"
)

const (
	DefaultIterationTimeout = 30 * time.Second
	DefaultGracefulStop     = 30 * time.Second
	DefaultFinalizeTimeout  = 5 * time.Minute
	DefaultStartLead        = 5 * time.Second
)

type Placement struct {
	MatchLabels map[string]string `json:"match_labels,omitempty"`
	MinAgents   int               `json:"min_agents"`
	MaxAgents   int               `json:"max_agents,omitempty"`
}

type Test struct {
	Name             string            `json:"name"`
	Workload         workload.Ref      `json:"workload"`
	Load             load.Model        `json:"load"`
	Placement        Placement         `json:"placement"`
	IterationTimeout time.Duration     `json:"iteration_timeout"`
	GracefulStop     time.Duration     `json:"graceful_stop"`
	FinalizeTimeout  time.Duration     `json:"finalize_timeout"`
	MetricLimits     metrics.Limits    `json:"metric_limits"`
	Metadata         map[string]string `json:"metadata,omitempty"`
}

func (t Test) WithDefaults() Test {
	if t.IterationTimeout <= 0 {
		t.IterationTimeout = DefaultIterationTimeout
	}
	if t.GracefulStop <= 0 {
		t.GracefulStop = DefaultGracefulStop
	}
	if t.FinalizeTimeout <= 0 {
		t.FinalizeTimeout = DefaultFinalizeTimeout
	}
	if t.Placement.MinAgents <= 0 {
		t.Placement.MinAgents = 1
	}
	t.MetricLimits = t.MetricLimits.WithDefaults()
	return t
}

func (t Test) Validate() error {
	t = t.WithDefaults()
	if t.Name == "" {
		return errors.New("tengen: test name is required")
	}
	if t.Workload.Name == "" || t.Workload.Version == "" {
		return errors.New("tengen: workload name and version are required")
	}
	if err := t.Load.Validate(); err != nil {
		return err
	}
	if t.Placement.MinAgents < 1 {
		return errors.New("tengen: min_agents must be positive")
	}
	if t.Placement.MaxAgents > 0 && t.Placement.MaxAgents < t.Placement.MinAgents {
		return errors.New("tengen: max_agents must be zero or at least min_agents")
	}
	if t.IterationTimeout <= 0 || t.GracefulStop <= 0 || t.FinalizeTimeout <= 0 {
		return errors.New("tengen: timeouts must be positive")
	}
	return nil
}

type Capacity struct {
	MaxVUs      uint64  `json:"max_vus"`
	MaxInFlight uint64  `json:"max_in_flight"`
	RateWeight  float64 `json:"rate_weight"`
}

func (c Capacity) Validate() error {
	if c.MaxVUs == 0 || c.MaxInFlight == 0 || c.RateWeight <= 0 {
		return fmt.Errorf("tengen: capacity max_vus, max_in_flight, and rate_weight must be positive")
	}
	return nil
}

type State string

const (
	StateSubmitted       State = "submitted"
	StatePreparing       State = "preparing"
	StateScheduled       State = "scheduled"
	StateRunning         State = "running"
	StateAwaitingResults State = "awaiting_results"
	StateCompleted       State = "completed"
	StateFailed          State = "failed"
	StateCanceled        State = "canceled"
)

func (s State) Terminal() bool { return s == StateCompleted || s == StateFailed || s == StateCanceled }

type AgentResult struct {
	ID      string `json:"id"`
	Final   bool   `json:"final"`
	Missing bool   `json:"missing"`
	LastSeq uint64 `json:"last_sequence"`
}

type PhaseSummary struct {
	Index            int              `json:"index"`
	Name             string           `json:"name"`
	Role             load.StageRole   `json:"role"`
	IncludedInTotals bool             `json:"included_in_totals"`
	Duration         time.Duration    `json:"duration"`
	OfferedRate      float64          `json:"offered_rate"`
	CompletedRate    float64          `json:"completed_rate"`
	Metrics          metrics.Snapshot `json:"metrics"`
}

// GroupSummary aggregates every stage with the same effective reporting role.
type GroupSummary struct {
	Duration      time.Duration    `json:"duration"`
	OfferedRate   float64          `json:"offered_rate"`
	CompletedRate float64          `json:"completed_rate"`
	Metrics       metrics.Snapshot `json:"metrics"`
}

type Summary struct {
	ID               string                          `json:"id"`
	Name             string                          `json:"name"`
	State            State                           `json:"state"`
	SubmittedAt      time.Time                       `json:"submitted_at"`
	StartedAt        time.Time                       `json:"started_at,omitempty"`
	EndedAt          time.Time                       `json:"ended_at,omitempty"`
	PlannedDuration  time.Duration                   `json:"planned_duration"`
	MeasuredDuration time.Duration                   `json:"measured_duration"`
	OfferedRate      float64                         `json:"offered_rate"`
	CompletedRate    float64                         `json:"completed_rate"`
	Degraded         bool                            `json:"degraded"`
	Reasons          []string                        `json:"reasons,omitempty"`
	Agents           []AgentResult                   `json:"agents"`
	Totals           metrics.Snapshot                `json:"totals"`
	Groups           map[load.StageRole]GroupSummary `json:"groups"`
	Phases           []PhaseSummary                  `json:"phases"`
	Metadata         map[string]string               `json:"metadata,omitempty"`
}

type Run struct {
	ID          string    `json:"id"`
	Test        Test      `json:"test"`
	State       State     `json:"state"`
	SubmittedAt time.Time `json:"submitted_at"`
	StartAt     time.Time `json:"start_at,omitempty"`
	EndAt       time.Time `json:"end_at,omitempty"`
	Degraded    bool      `json:"degraded"`
	Reasons     []string  `json:"reasons,omitempty"`
}
