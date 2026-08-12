package main

import "testing"

func TestCommandIncludesMillionScenarioAndStageFlags(t *testing.T) {
	root, err := newCommand()
	if err != nil {
		t.Fatal(err)
	}
	command, _, err := root.Find([]string{"run", "million"})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"warm-up", "duration", "cool-down"} {
		if command.Flags().Lookup(name) == nil {
			t.Fatalf("missing --%s flag", name)
		}
	}
}
