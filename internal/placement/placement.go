package placement

import (
	"fmt"
	"math"
	"sort"

	"github.com/clnv/tengen"
	"github.com/clnv/tengen/load"
)

type Agent struct {
	ID        string
	SessionID string
	Labels    map[string]string
	Capacity  tengen.Capacity
	Workloads map[string]string
	Connected bool
}

type Allocation struct {
	Agent Agent
	Test  tengen.Test
}

func SelectAndAllocate(test tengen.Test, candidates []Agent) ([]Allocation, error) {
	test = test.WithDefaults()
	var selected []Agent
	for _, candidate := range candidates {
		if !candidate.Connected || !matches(candidate.Labels, test.Placement.MatchLabels) {
			continue
		}
		if candidate.Workloads[test.Workload.Name] != test.Workload.Version {
			continue
		}
		if err := candidate.Capacity.Validate(); err != nil {
			continue
		}
		selected = append(selected, candidate)
	}
	sort.Slice(selected, func(i, j int) bool { return selected[i].ID < selected[j].ID })
	if test.Placement.MaxAgents > 0 && len(selected) > test.Placement.MaxAgents {
		selected = selected[:test.Placement.MaxAgents]
	}
	if len(selected) < test.Placement.MinAgents {
		return nil, fmt.Errorf("placement: found %d compatible agents, need %d", len(selected), test.Placement.MinAgents)
	}
	allocations := make([]Allocation, len(selected))
	for i, agent := range selected {
		allocations[i] = Allocation{Agent: agent, Test: test}
	}
	if test.Load.Open != nil {
		if err := allocateOpen(allocations); err != nil {
			return nil, err
		}
	} else if err := allocateClosed(allocations); err != nil {
		return nil, err
	}
	return allocations, nil
}

func matches(labels, selector map[string]string) bool {
	for key, value := range selector {
		if labels[key] != value {
			return false
		}
	}
	return true
}

func allocateOpen(allocations []Allocation) error {
	totalCapacity := uint64(0)
	weights := make([]float64, len(allocations))
	capacities := make([]uint64, len(allocations))
	for i := range allocations {
		weights[i] = allocations[i].Agent.Capacity.RateWeight
		capacities[i] = allocations[i].Agent.Capacity.MaxInFlight
		totalCapacity += capacities[i]
	}
	template := allocations[0].Test.Load.Open
	if template.MaxInFlight > totalCapacity {
		return fmt.Errorf("placement: requested max_in_flight %d exceeds agent capacity %d", template.MaxInFlight, totalCapacity)
	}
	inFlight, err := allocateUint(template.MaxInFlight, capacities, weights)
	if err != nil {
		return err
	}
	activeWeight := 0.0
	for i := range weights {
		if inFlight[i] > 0 {
			activeWeight += weights[i]
		}
	}
	for i := range allocations {
		copyModel := *template
		copyModel.MaxInFlight = inFlight[i]
		copyModel.Stages = append([]load.RateStage(nil), template.Stages...)
		for stageIndex := range copyModel.Stages {
			share := 0.0
			if inFlight[i] > 0 {
				share = weights[i] / activeWeight
			}
			copyModel.Stages[stageIndex].From *= share
			copyModel.Stages[stageIndex].To *= share
		}
		allocations[i].Test.Load.Open = &copyModel
		allocations[i].Test.Load.Closed = nil
	}
	return nil
}

func allocateClosed(allocations []Allocation) error {
	template := allocations[0].Test.Load.Closed
	capacities := make([]uint64, len(allocations))
	weights := make([]float64, len(allocations))
	var totalCapacity uint64
	var maximum uint64
	for _, stage := range template.Stages {
		maximum = max(maximum, stage.From, stage.To)
	}
	for i := range allocations {
		capacities[i] = allocations[i].Agent.Capacity.MaxVUs
		weights[i] = float64(capacities[i])
		totalCapacity += capacities[i]
	}
	if maximum > totalCapacity {
		return fmt.Errorf("placement: requested %d VUs exceeds agent capacity %d", maximum, totalCapacity)
	}
	stages := make([][]load.VUStage, len(allocations))
	for _, stage := range template.Stages {
		from, err := allocateUint(stage.From, capacities, weights)
		if err != nil {
			return err
		}
		to, err := allocateUint(stage.To, capacities, weights)
		if err != nil {
			return err
		}
		for i := range allocations {
			stages[i] = append(stages[i], load.VUStage{
				Name:     stage.Name,
				Role:     stage.Role,
				Duration: stage.Duration,
				From:     from[i],
				To:       to[i],
			})
		}
	}
	for i := range allocations {
		copyModel := *template
		copyModel.Stages = stages[i]
		allocations[i].Test.Load.Open = nil
		allocations[i].Test.Load.Closed = &copyModel
	}
	return nil
}

type remainder struct {
	index int
	value float64
}

func allocateUint(total uint64, capacities []uint64, weights []float64) ([]uint64, error) {
	if len(capacities) != len(weights) || len(weights) == 0 {
		return nil, fmt.Errorf("placement: invalid capacity vectors")
	}
	if total == 0 {
		return make([]uint64, len(weights)), nil
	}
	weightTotal := sumWeights(weights)
	if weightTotal <= 0 {
		return nil, fmt.Errorf("placement: weights must be positive")
	}
	result := make([]uint64, len(weights))
	remaining := total
	for remaining > 0 {
		activeWeight := 0.0
		for i := range weights {
			if result[i] < capacities[i] {
				activeWeight += weights[i]
			}
		}
		if activeWeight == 0 {
			return nil, fmt.Errorf("placement: insufficient capacity for %d units", total)
		}
		var remainders []remainder
		var allocated uint64
		for i := range weights {
			available := capacities[i] - result[i]
			if available == 0 {
				continue
			}
			exact := float64(remaining) * weights[i] / activeWeight
			whole := min(uint64(math.Floor(exact)), available)
			result[i] += whole
			allocated += whole
			remainders = append(remainders, remainder{index: i, value: exact - math.Floor(exact)})
		}
		remaining -= allocated
		if remaining == 0 {
			break
		}
		sort.SliceStable(remainders, func(i, j int) bool {
			if remainders[i].value == remainders[j].value {
				return remainders[i].index < remainders[j].index
			}
			return remainders[i].value > remainders[j].value
		})
		progress := false
		for _, item := range remainders {
			if remaining == 0 {
				break
			}
			if result[item.index] < capacities[item.index] {
				result[item.index]++
				remaining--
				progress = true
			}
		}
		if allocated == 0 && !progress {
			return nil, fmt.Errorf("placement: insufficient capacity for %d units", total)
		}
	}
	return result, nil
}

func sumWeights(weights []float64) float64 {
	var result float64
	for _, weight := range weights {
		result += weight
	}
	return result
}
