// Package command provides an embeddable Cobra command tree for Tengen apps.
package command

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/clnv/tengen"
	"github.com/clnv/tengen/agent"
	"github.com/clnv/tengen/client"
	"github.com/clnv/tengen/controller"
	"github.com/clnv/tengen/workload"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

type Scenario struct {
	Name        string
	Description string
	BindFlags   func(*pflag.FlagSet)
	Build       func(context.Context) (tengen.Test, error)
}

type Options struct {
	Use       string
	Registry  *workload.Registry
	Scenarios []Scenario
	Logger    *slog.Logger
	Out       io.Writer
	Err       io.Writer
}

func New(options Options) (*cobra.Command, error) {
	if options.Use == "" {
		options.Use = "tengen"
	}
	if options.Registry == nil {
		options.Registry = workload.NewRegistry()
	}
	if options.Logger == nil {
		options.Logger = slog.Default()
	}
	if options.Out == nil {
		options.Out = os.Stdout
	}
	if options.Err == nil {
		options.Err = os.Stderr
	}
	seen := make(map[string]struct{})
	for _, scenario := range options.Scenarios {
		if scenario.Name == "" || scenario.Build == nil {
			return nil, fmt.Errorf("command: every scenario requires a name and builder")
		}
		if _, exists := seen[scenario.Name]; exists {
			return nil, fmt.Errorf("command: duplicate scenario %q", scenario.Name)
		}
		seen[scenario.Name] = struct{}{}
	}
	root := &cobra.Command{Use: options.Use, Short: "Distributed load testing for compiled Go workloads", SilenceUsage: true}
	root.SetOut(options.Out)
	root.SetErr(options.Err)
	root.AddCommand(controllerCommand(options), agentCommand(options), runCommand(options), statusCommand(options), listCommand(options), showCommand(options), stopCommand(options), dashboardCommand(options))
	return root, nil
}

func controllerCommand(options Options) *cobra.Command {
	var listenAddress, stateDir string
	var interactive bool
	var dashboardLimit int
	var dashboardRefresh time.Duration
	command := &cobra.Command{
		Use:   "controller",
		Short: "Run the durable controller",
		RunE: func(command *cobra.Command, _ []string) error {
			listener, err := net.Listen("tcp", listenAddress)
			if err != nil {
				return err
			}
			defer listener.Close()
			server, err := controller.New(command.Context(), controller.Config{StateDir: stateDir, Logger: options.Logger})
			if err != nil {
				return err
			}
			defer server.Close()
			options.Logger.Warn("controller transport is plaintext; expose it only on a trusted network", "listen", listenAddress)
			if !interactive {
				return server.Serve(command.Context(), listener)
			}
			if dashboardLimit <= 0 {
				return fmt.Errorf("ui-limit must be positive")
			}
			if dashboardRefresh <= 0 {
				return fmt.Errorf("ui-refresh must be positive")
			}
			serveContext, stopServing := context.WithCancel(command.Context())
			serveResult := make(chan error, 1)
			go func() { serveResult <- server.Serve(serveContext, listener) }()
			address := localControllerAddress(listener.Addr().String())
			api, err := client.Dial(command.Context(), address)
			if err != nil {
				stopServing()
				<-serveResult
				return err
			}
			uiErr := runDashboard(command, api, address, dashboardLimit, dashboardRefresh, options.Scenarios)
			_ = api.Close()
			stopServing()
			serveErr := <-serveResult
			if uiErr != nil {
				return uiErr
			}
			return serveErr
		},
	}
	command.Flags().StringVar(&listenAddress, "listen", "127.0.0.1:7070", "controller listen address")
	command.Flags().StringVar(&stateDir, "state-dir", ".tengen", "SQLite and result artifact directory")
	command.Flags().BoolVar(&interactive, "ui", false, "start the controller with its interactive operator console")
	command.Flags().IntVar(&dashboardLimit, "ui-limit", 100, "maximum runs shown in the interactive console")
	command.Flags().DurationVar(&dashboardRefresh, "ui-refresh", time.Second, "interactive console refresh interval")
	return command
}

func localControllerAddress(address string) string {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return address
	}
	ip := net.ParseIP(host)
	if host == "" || (ip != nil && ip.IsUnspecified()) {
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, port)
}

func agentCommand(options Options) *cobra.Command {
	var address, id string
	var labels []string
	var maxVUs, maxInFlight uint64
	var rateWeight float64
	command := &cobra.Command{
		Use:   "agent",
		Short: "Run a compiled workload agent",
		RunE: func(command *cobra.Command, _ []string) error {
			parsedLabels, err := parseLabels(labels)
			if err != nil {
				return err
			}
			runner, err := agent.New(agent.Config{
				ControllerAddress: address, ID: id, Labels: parsedLabels, Registry: options.Registry, Logger: options.Logger,
				Capacity: tengen.Capacity{MaxVUs: maxVUs, MaxInFlight: maxInFlight, RateWeight: rateWeight},
			})
			if err != nil {
				return err
			}
			err = runner.Run(command.Context())
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		},
	}
	command.Flags().StringVar(&address, "controller", "127.0.0.1:7070", "controller address")
	command.Flags().StringVar(&id, "id", "", "stable operator-visible agent ID")
	command.Flags().StringSliceVar(&labels, "label", nil, "agent label in key=value form")
	command.Flags().Uint64Var(&maxVUs, "max-vus", 1000, "maximum closed-model VUs")
	command.Flags().Uint64Var(&maxInFlight, "max-in-flight", 1000, "maximum open-model in-flight iterations")
	command.Flags().Float64Var(&rateWeight, "rate-weight", 1, "relative share of open-model rate")
	return command
}

func runCommand(options Options) *cobra.Command {
	command := &cobra.Command{Use: "run", Short: "Submit a compiled scenario"}
	if len(options.Scenarios) == 0 {
		command.RunE = func(*cobra.Command, []string) error { return fmt.Errorf("this binary has no compiled scenarios") }
		return command
	}
	for _, scenario := range options.Scenarios {
		scenario := scenario
		var address string
		var wait bool
		subcommand := &cobra.Command{
			Use: scenario.Name, Short: scenario.Description,
			RunE: func(command *cobra.Command, _ []string) error {
				test, err := scenario.Build(command.Context())
				if err != nil {
					return err
				}
				api, err := client.Dial(command.Context(), address)
				if err != nil {
					return err
				}
				defer api.Close()
				run, err := api.Submit(command.Context(), test)
				if err != nil {
					return err
				}
				if !wait {
					return writeJSON(command.OutOrStdout(), run)
				}
				updates, failures := api.Watch(command.Context(), run.ID)
				for updates != nil || failures != nil {
					select {
					case update, ok := <-updates:
						if !ok {
							updates = nil
							continue
						}
						fmt.Fprintf(command.ErrOrStderr(), "%s\t%s\n", update.Run.ID, update.Run.State)
						if update.Summary != nil {
							return writeJSON(command.OutOrStdout(), update.Summary)
						}
					case err, ok := <-failures:
						if ok && err != nil {
							return err
						}
						failures = nil
					}
				}
				return nil
			},
		}
		subcommand.Flags().StringVar(&address, "controller", "127.0.0.1:7070", "controller address")
		subcommand.Flags().BoolVar(&wait, "wait", true, "watch until the run is finalized")
		if scenario.BindFlags != nil {
			scenario.BindFlags(subcommand.Flags())
		}
		command.AddCommand(subcommand)
	}
	return command
}

func statusCommand(options Options) *cobra.Command {
	return getCommand(options, "status", false)
}

func showCommand(options Options) *cobra.Command {
	return getCommand(options, "show", true)
}

func getCommand(options Options, name string, includeSummary bool) *cobra.Command {
	var address string
	command := &cobra.Command{
		Use: name + " RUN_ID", Args: cobra.ExactArgs(1),
		RunE: func(command *cobra.Command, args []string) error {
			api, err := client.Dial(command.Context(), address)
			if err != nil {
				return err
			}
			defer api.Close()
			run, summary, err := api.Get(command.Context(), args[0])
			if err != nil {
				return err
			}
			if includeSummary && summary != nil {
				return writeJSON(command.OutOrStdout(), summary)
			}
			return writeJSON(command.OutOrStdout(), run)
		},
	}
	command.Flags().StringVar(&address, "controller", "127.0.0.1:7070", "controller address")
	return command
}

func listCommand(options Options) *cobra.Command {
	var address string
	var limit int
	command := &cobra.Command{
		Use: "list", RunE: func(command *cobra.Command, _ []string) error {
			api, err := client.Dial(command.Context(), address)
			if err != nil {
				return err
			}
			defer api.Close()
			runs, err := api.List(command.Context(), limit)
			if err != nil {
				return err
			}
			return writeJSON(command.OutOrStdout(), runs)
		},
	}
	command.Flags().StringVar(&address, "controller", "127.0.0.1:7070", "controller address")
	command.Flags().IntVar(&limit, "limit", 100, "maximum runs")
	return command
}

func stopCommand(options Options) *cobra.Command {
	var address, reason string
	command := &cobra.Command{
		Use: "stop RUN_ID", Args: cobra.ExactArgs(1),
		RunE: func(command *cobra.Command, args []string) error {
			api, err := client.Dial(command.Context(), address)
			if err != nil {
				return err
			}
			defer api.Close()
			_, summary, err := api.Stop(command.Context(), args[0], reason)
			if err != nil {
				return err
			}
			return writeJSON(command.OutOrStdout(), summary)
		},
	}
	command.Flags().StringVar(&address, "controller", "127.0.0.1:7070", "controller address")
	command.Flags().StringVar(&reason, "reason", "stopped by operator", "cancellation reason")
	return command
}

func parseLabels(values []string) (map[string]string, error) {
	result := make(map[string]string, len(values))
	for _, value := range values {
		key, label, ok := strings.Cut(value, "=")
		if !ok || key == "" || label == "" {
			return nil, fmt.Errorf("invalid label %q; expected key=value", value)
		}
		if _, exists := result[key]; exists {
			return nil, fmt.Errorf("duplicate label %q", key)
		}
		result[key] = label
	}
	return result, nil
}

func writeJSON(writer io.Writer, value any) error {
	encoder := json.NewEncoder(writer)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

func ScenarioNames(scenarios []Scenario) []string {
	result := make([]string, 0, len(scenarios))
	for _, scenario := range scenarios {
		result = append(result, scenario.Name)
	}
	sort.Strings(result)
	return result
}
