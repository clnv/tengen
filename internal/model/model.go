package model

import (
	"fmt"
	"sort"

	"github.com/clnv/tengen"
	"github.com/clnv/tengen/metrics"
)

type Assignment struct {
	RunID        string      `json:"run_id"`
	AssignmentID string      `json:"assignment_id"`
	Test         tengen.Test `json:"test"`
}

type PhaseMetrics struct {
	Index   int              `json:"index"`
	Metrics metrics.Snapshot `json:"metrics"`
}

type MetricPayload struct {
	Phases []PhaseMetrics `json:"phases"`
}

func (p *MetricPayload) Merge(other MetricPayload) error {
	byPhase := make(map[int]metrics.Snapshot, len(p.Phases)+len(other.Phases))
	for _, phase := range p.Phases {
		byPhase[phase.Index] = phase.Metrics
	}
	for _, phase := range other.Phases {
		destination := byPhase[phase.Index]
		if err := metrics.Merge(&destination, phase.Metrics); err != nil {
			return fmt.Errorf("merge phase %d: %w", phase.Index, err)
		}
		byPhase[phase.Index] = destination
	}
	indexes := make([]int, 0, len(byPhase))
	for index := range byPhase {
		indexes = append(indexes, index)
	}
	sort.Ints(indexes)
	p.Phases = make([]PhaseMetrics, 0, len(indexes))
	for _, index := range indexes {
		p.Phases = append(p.Phases, PhaseMetrics{Index: index, Metrics: byPhase[index]})
	}
	return nil
}

func (p MetricPayload) Empty() bool {
	for _, phase := range p.Phases {
		if len(phase.Metrics.Series) > 0 || phase.Metrics.Overflow > 0 {
			return false
		}
	}
	return true
}
