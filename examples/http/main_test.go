package main

import (
	"context"
	"testing"

	"github.com/clnv/tengen/command"
	"github.com/clnv/tengen/load"
	"github.com/clnv/tengen/workload"
	"github.com/spf13/pflag"
)

func TestCommandContainsOpenAndClosedScenarios(t *testing.T) {
	root, err := newCommand()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"open", "closed"} {
		command, _, findErr := root.Find([]string{"run", name})
		if findErr != nil || command.Name() != name {
			t.Fatalf("find run %s: command=%v err=%v", name, command, findErr)
		}
	}
}

func TestScenarioBuildersProduceNamedMeasurementStages(t *testing.T) {
	registry := workload.NewRegistry()
	if err := registerHTTP(registry); err != nil {
		t.Fatal(err)
	}
	for _, scenario := range []command.Scenario{openScenario(registry), closedScenario(registry)} {
		flags := pflag.NewFlagSet(scenario.Name, pflag.ContinueOnError)
		scenario.BindFlags(flags)
		test, err := scenario.Build(context.Background())
		if err != nil {
			t.Fatalf("build %s: %v", scenario.Name, err)
		}
		if err := test.Validate(); err != nil {
			t.Fatalf("validate %s: %v", scenario.Name, err)
		}
		if stageCount(test.Load) != 5 {
			t.Fatalf("%s stages = %d", scenario.Name, stageCount(test.Load))
		}
		if roleAt(test.Load, 0) != load.RoleWarmup || roleAt(test.Load, 1) != load.RoleMeasurement || roleAt(test.Load, 4) != load.RoleCooldown {
			t.Fatalf("%s roles were not generated correctly", scenario.Name)
		}
	}
}

func stageCount(model load.Model) int {
	if model.Open != nil {
		return len(model.Open.Stages)
	}
	return len(model.Closed.Stages)
}

func roleAt(model load.Model, index int) load.StageRole {
	if model.Open != nil {
		return model.Open.Stages[index].EffectiveRole()
	}
	return model.Closed.Stages[index].EffectiveRole()
}
