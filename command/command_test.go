package command

import (
	"context"
	"testing"

	"github.com/clnv/tengen"
	"github.com/spf13/pflag"
)

func TestEmbeddableScenarioCommands(t *testing.T) {
	root, err := New(Options{Use: "custom", Scenarios: []Scenario{{
		Name: "smoke", BindFlags: func(*pflag.FlagSet) {}, Build: func(context.Context) (tengen.Test, error) { return tengen.Test{}, nil },
	}}})
	if err != nil {
		t.Fatal(err)
	}
	run, _, err := root.Find([]string{"run", "smoke"})
	if err != nil || run == nil || run.Name() != "smoke" {
		t.Fatalf("scenario command not installed: %v", err)
	}
}

func TestParseLabels(t *testing.T) {
	labels, err := parseLabels([]string{"region=cn", "pool=load"})
	if err != nil || labels["region"] != "cn" {
		t.Fatalf("labels = %v, %v", labels, err)
	}
}
