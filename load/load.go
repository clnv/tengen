// Package load defines the load profiles understood by Tengen.
package load

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

// StageRole controls how a stage is presented and aggregated in results.
// It does not change scheduling behavior.
type StageRole string

const (
	RoleWarmup      StageRole = "warmup"
	RoleMeasurement StageRole = "measurement"
	RoleCooldown    StageRole = "cooldown"
)

// Model is a tagged union. Exactly one of Open and Closed must be set.
type Model struct {
	Open   *OpenModel   `json:"open,omitempty"`
	Closed *ClosedModel `json:"closed,omitempty"`
}

// OpenModel schedules iterations independently of their completion time.
type OpenModel struct {
	Stages      []RateStage `json:"stages"`
	MaxInFlight uint64      `json:"max_in_flight"`
}

// ClosedModel keeps a target number of stateful virtual users active.
type ClosedModel struct {
	Stages []VUStage `json:"stages"`
}

// RateStage linearly changes the offered iterations per second over Duration.
// A constant stage has equal From and To values.
type RateStage struct {
	Duration time.Duration `json:"duration"`
	From     float64       `json:"from"`
	To       float64       `json:"to"`
	Name     string        `json:"name,omitempty"`
	Role     StageRole     `json:"role,omitempty"`
}

// VUStage linearly changes the active virtual-user count over Duration.
// A constant stage has equal From and To values.
type VUStage struct {
	Duration time.Duration `json:"duration"`
	From     uint64        `json:"from"`
	To       uint64        `json:"to"`
	Name     string        `json:"name,omitempty"`
	Role     StageRole     `json:"role,omitempty"`
}

// Open constructs an open load model from readable stage helpers.
func Open(maxInFlight uint64, stages ...RateStage) Model {
	return Model{Open: &OpenModel{MaxInFlight: maxInFlight, Stages: append([]RateStage(nil), stages...)}}
}

// Closed constructs a closed load model from readable stage helpers.
func Closed(stages ...VUStage) Model {
	return Model{Closed: &ClosedModel{Stages: append([]VUStage(nil), stages...)}}
}

// WarmupRate creates a warm-up stage with a linearly changing arrival rate.
func WarmupRate(name string, from, to float64, duration time.Duration) RateStage {
	return RateStage{Name: name, Role: RoleWarmup, From: from, To: to, Duration: duration}
}

// HoldRate creates a constant-rate measurement stage.
func HoldRate(name string, target float64, duration time.Duration) RateStage {
	return RateStage{Name: name, Role: RoleMeasurement, From: target, To: target, Duration: duration}
}

// RampRate creates a linearly changing measurement stage.
func RampRate(name string, from, to float64, duration time.Duration) RateStage {
	return RateStage{Name: name, Role: RoleMeasurement, From: from, To: to, Duration: duration}
}

// CooldownRate creates a cool-down stage with a linearly changing arrival rate.
func CooldownRate(name string, from, to float64, duration time.Duration) RateStage {
	return RateStage{Name: name, Role: RoleCooldown, From: from, To: to, Duration: duration}
}

// WarmupVUs creates a warm-up stage with a linearly changing VU target.
func WarmupVUs(name string, from, to uint64, duration time.Duration) VUStage {
	return VUStage{Name: name, Role: RoleWarmup, From: from, To: to, Duration: duration}
}

// HoldVUs creates a constant-VU measurement stage.
func HoldVUs(name string, target uint64, duration time.Duration) VUStage {
	return VUStage{Name: name, Role: RoleMeasurement, From: target, To: target, Duration: duration}
}

// RampVUs creates a linearly changing measurement VU stage.
func RampVUs(name string, from, to uint64, duration time.Duration) VUStage {
	return VUStage{Name: name, Role: RoleMeasurement, From: from, To: to, Duration: duration}
}

// CooldownVUs creates a cool-down stage with a linearly changing VU target.
func CooldownVUs(name string, from, to uint64, duration time.Duration) VUStage {
	return VUStage{Name: name, Role: RoleCooldown, From: from, To: to, Duration: duration}
}

// EffectiveRole treats an omitted role as measurement for compatibility with
// raw stage definitions written before named roles were introduced.
func (s RateStage) EffectiveRole() StageRole { return effectiveRole(s.Role) }
func (s VUStage) EffectiveRole() StageRole   { return effectiveRole(s.Role) }

// EffectiveName returns Name or a stable one-based stage-N fallback.
func (s RateStage) EffectiveName(index int) string { return effectiveName(s.Name, index) }

// EffectiveName returns Name or a stable one-based stage-N fallback.
func (s VUStage) EffectiveName(index int) string { return effectiveName(s.Name, index) }

func effectiveRole(role StageRole) StageRole {
	if role == "" {
		return RoleMeasurement
	}
	return role
}

func effectiveName(name string, index int) string {
	if name == "" {
		return fmt.Sprintf("stage-%d", index+1)
	}
	return name
}

// Validate verifies model invariants and continuity between stages.
func (m Model) Validate() error {
	if (m.Open == nil) == (m.Closed == nil) {
		return errors.New("load: exactly one of open and closed must be set")
	}
	if m.Open != nil {
		if m.Open.MaxInFlight == 0 {
			return errors.New("load: open model max_in_flight must be positive")
		}
		if len(m.Open.Stages) == 0 {
			return errors.New("load: open model requires at least one stage")
		}
		names := make(map[string]struct{}, len(m.Open.Stages))
		measurement := false
		for i, stage := range m.Open.Stages {
			if stage.Duration <= 0 {
				return fmt.Errorf("load: open stage %d has non-positive duration", i)
			}
			if math.IsNaN(stage.From) || math.IsNaN(stage.To) || math.IsInf(stage.From, 0) || math.IsInf(stage.To, 0) || stage.From < 0 || stage.To < 0 {
				return fmt.Errorf("load: open stage %d has an invalid rate", i)
			}
			if i > 0 && m.Open.Stages[i-1].To != stage.From {
				return fmt.Errorf("load: open stage %d starts at %g, previous stage ends at %g", i, stage.From, m.Open.Stages[i-1].To)
			}
			if err := validateMetadata(stage.Name, stage.Role, stage.EffectiveName(i), names); err != nil {
				return fmt.Errorf("load: open stage %d: %w", i, err)
			}
			measurement = measurement || stage.EffectiveRole() == RoleMeasurement
		}
		if !measurement {
			return errors.New("load: open model requires at least one measurement stage")
		}
		return nil
	}
	if len(m.Closed.Stages) == 0 {
		return errors.New("load: closed model requires at least one stage")
	}
	names := make(map[string]struct{}, len(m.Closed.Stages))
	measurement := false
	for i, stage := range m.Closed.Stages {
		if stage.Duration <= 0 {
			return fmt.Errorf("load: closed stage %d has non-positive duration", i)
		}
		if i > 0 && m.Closed.Stages[i-1].To != stage.From {
			return fmt.Errorf("load: closed stage %d starts at %d, previous stage ends at %d", i, stage.From, m.Closed.Stages[i-1].To)
		}
		if err := validateMetadata(stage.Name, stage.Role, stage.EffectiveName(i), names); err != nil {
			return fmt.Errorf("load: closed stage %d: %w", i, err)
		}
		measurement = measurement || stage.EffectiveRole() == RoleMeasurement
	}
	if !measurement {
		return errors.New("load: closed model requires at least one measurement stage")
	}
	return nil
}

func validateMetadata(name string, role StageRole, effective string, names map[string]struct{}) error {
	if name != strings.TrimSpace(name) {
		return errors.New("stage name cannot have leading or trailing whitespace")
	}
	switch role {
	case "", RoleWarmup, RoleMeasurement, RoleCooldown:
	default:
		return fmt.Errorf("unknown role %q", role)
	}
	if _, exists := names[effective]; exists {
		return fmt.Errorf("duplicate stage name %q", effective)
	}
	names[effective] = struct{}{}
	return nil
}

// Duration returns the total planned duration.
func (m Model) Duration() time.Duration {
	var total time.Duration
	if m.Open != nil {
		for _, stage := range m.Open.Stages {
			total += stage.Duration
		}
	} else if m.Closed != nil {
		for _, stage := range m.Closed.Stages {
			total += stage.Duration
		}
	}
	return total
}

// RateAt returns the instantaneous rate and stage for an open model.
func (m OpenModel) RateAt(elapsed time.Duration) (float64, int, bool) {
	if elapsed < 0 {
		return 0, 0, false
	}
	for i, stage := range m.Stages {
		if elapsed < stage.Duration {
			fraction := float64(elapsed) / float64(stage.Duration)
			return stage.From + (stage.To-stage.From)*fraction, i, true
		}
		elapsed -= stage.Duration
	}
	return 0, len(m.Stages), false
}

// Expected returns the integral of the rate curve up to elapsed. It is the
// ideal cumulative number of offered iterations.
func (m OpenModel) Expected(elapsed time.Duration) float64 {
	if elapsed <= 0 {
		return 0
	}
	var expected float64
	for _, stage := range m.Stages {
		part := min(elapsed, stage.Duration)
		seconds := part.Seconds()
		durationSeconds := stage.Duration.Seconds()
		expected += stage.From*seconds + 0.5*(stage.To-stage.From)*seconds*seconds/durationSeconds
		elapsed -= part
		if elapsed <= 0 {
			break
		}
	}
	return expected
}

// VUsAt returns the desired VU count and stage for a closed model.
func (m ClosedModel) VUsAt(elapsed time.Duration) (uint64, int, bool) {
	if elapsed < 0 {
		return 0, 0, false
	}
	for i, stage := range m.Stages {
		if elapsed < stage.Duration {
			fraction := float64(elapsed) / float64(stage.Duration)
			value := float64(stage.From) + (float64(stage.To)-float64(stage.From))*fraction
			return uint64(math.Round(value)), i, true
		}
		elapsed -= stage.Duration
	}
	return 0, len(m.Stages), false
}
