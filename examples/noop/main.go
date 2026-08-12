package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/clnv/tengen"
	"github.com/clnv/tengen/command"
	"github.com/clnv/tengen/load"
	"github.com/clnv/tengen/metrics"
	"github.com/clnv/tengen/workload"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

type noopConfig struct{}
type noopInstance struct{}
type noopVU struct{}

func (noopInstance) NewVU(context.Context, workload.VUInfo) (workload.VU, error) {
	return noopVU{}, nil
}
func (noopInstance) Close(context.Context) error                       { return nil }
func (noopVU) Run(context.Context, *metrics.Recorder) workload.Outcome { return workload.OK() }
func (noopVU) Close(context.Context) error                             { return nil }

func newCommand() (*cobra.Command, error) {
	registry := workload.NewRegistry()
	if err := workload.Register(registry, workload.Registration[noopConfig]{
		Name: "noop", Version: "v1",
		Build: func(context.Context, noopConfig, workload.AgentInfo) (workload.Instance, error) {
			return noopInstance{}, nil
		},
	}); err != nil {
		return nil, err
	}
	ref, err := workload.Reference(registry, "noop", noopConfig{})
	if err != nil {
		return nil, err
	}
	var rate float64
	var duration, warmup, cooldown time.Duration
	var maxInFlight uint64
	scenario := command.Scenario{
		Name: "million", Description: "Open-model no-op benchmark scenario",
		BindFlags: func(flags *pflag.FlagSet) {
			flags.Float64Var(&rate, "rate", 1_000_000, "aggregate offered iterations per second")
			flags.DurationVar(&warmup, "warm-up", 10*time.Second, "warm-up ramp duration; zero disables it")
			flags.DurationVar(&duration, "duration", 60*time.Second, "measured constant-rate duration")
			flags.DurationVar(&cooldown, "cool-down", 5*time.Second, "cool-down ramp duration; zero disables it")
			flags.Uint64Var(&maxInFlight, "max-in-flight", 4096, "aggregate in-flight limit")
		},
		Build: func(context.Context) (tengen.Test, error) {
			if warmup < 0 || cooldown < 0 {
				return tengen.Test{}, fmt.Errorf("warm-up and cool-down durations cannot be negative")
			}
			stages := make([]load.RateStage, 0, 3)
			if warmup > 0 {
				stages = append(stages, load.WarmupRate("warm-up", 0, rate, warmup))
			}
			stages = append(stages, load.HoldRate("measurement", rate, duration))
			if cooldown > 0 {
				stages = append(stages, load.CooldownRate("cool-down", rate, 0, cooldown))
			}
			return tengen.Test{
				Name: "noop-million", Workload: ref,
				Load: load.Open(maxInFlight, stages...),
			}, nil
		},
	}
	return command.New(command.Options{Use: "tengen-noop", Registry: registry, Scenarios: []command.Scenario{scenario}})
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	root, err := newCommand()
	if err == nil {
		err = root.ExecuteContext(ctx)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
