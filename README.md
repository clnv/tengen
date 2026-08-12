# Tengen

Tengen is a distributed load-testing library for Go. You write workloads in Go, compile them into an agent binary, and run that binary as a controller, one or more agents, or a scenario submitter.

Tengen supplies scheduling, agent placement, durable run history, and bounded aggregate metrics. It does **not** supply an HTTP or gRPC client; protocol behavior stays in your compiled workload.

> [!WARNING]
> V0.1 uses plaintext gRPC without authentication. The controller listens on `127.0.0.1` by default. Use a remote address only on a trusted private network.

## Quick start

The repository includes a no-op workload, so the first run needs no service to test. From three terminals in this directory:

```sh
# Terminal 1: durable controller, SQLite history, and operator console
go run ./examples/noop controller --ui --state-dir .tengen-demo
```

```sh
# Terminal 2: load-generating agent
go run ./examples/noop agent --id agent-1 --max-in-flight 512
```

```sh
# Terminal 3: warm up, measure for 10 seconds, then cool down
go run ./examples/noop run million \
  --rate 100000 --max-in-flight 512 \
  --warm-up 2s --duration 10s --cool-down 1s
```

The third command prints state changes to stderr and the finalized JSON summary to stdout. Try the persisted-history commands next:

```sh
go run ./examples/noop list
go run ./examples/noop show RUN_ID
go run ./examples/noop stop RUN_ID --reason "operator request"
go run ./examples/noop dashboard
```

The controller stores SQLite data in `.tengen-demo/tengen.db` and writes each final result atomically to `.tengen-demo/results/RUN_ID.json`.

## Use the terminal dashboard

Every application built with `command.New` includes a live [Bubbles](https://github.com/charmbracelet/bubbles) interface. Start it together with the controller:

```sh
go run ./examples/noop controller --ui
```

Or connect the same interface to an already-running controller:

```sh
go run ./examples/noop dashboard --refresh 1s
```

Use the arrow keys or `j`/`k` to select a run, Enter to inspect it, `n` to start a compiled scenario with its default flags, and `s` to stop a selected active run after confirmation. Escape returns to the prior view, `r` refreshes immediately, and `q` quits. In `controller --ui`, quitting also shuts down that controller process; quitting a separate `dashboard` only disconnects the interface.

`run`, `list`, `status`, `show`, and `stop` intentionally retain JSON output for scripts, CI, saved artifacts, and the benchmark harness. See [Terminal interface](docs/interface.md) for controls and embedding behavior.

## Describe readable stages

Every stage has a name, a reporting role, a duration, and explicit start/end load. Adjacent targets must meet.

```go
profile := load.Open(500,
    load.WarmupRate("connect", 0, 100, 15*time.Second),
    load.HoldRate("baseline", 100, time.Minute),
    load.RampRate("stress", 100, 500, 30*time.Second),
    load.HoldRate("peak", 500, time.Minute),
    load.CooldownRate("drain", 500, 0, 15*time.Second),
)
```

Warm-up and cool-down work really runs and its metrics remain visible. Only stages with the `measurement` role contribute to `Summary.Totals`, `OfferedRate`, `CompletedRate`, and `MeasuredDuration`. `PlannedDuration` covers every stage. Existing raw `load.Model`, `RateStage`, and `VUStage` literals remain valid; an omitted role means measurement and an omitted name becomes `stage-1`, `stage-2`, and so on.

See [Choosing and shaping load](docs/load-models.md) for open versus closed behavior and warm-up, ramp, stair-step, spike, soak, and cool-down recipes.

## Compile your workload

A registry entry gives workload code a stable name, an implementation version, typed configuration, validation, and an agent-local factory:

```go
type Config struct {
    Endpoint string `json:"endpoint"`
}

registry := workload.NewRegistry()
err := workload.Register(registry, workload.Registration[Config]{
    Name: "checkout",
    Version: "v1",
    Validate: func(config Config) error {
        // Reject bad configuration before submission and again on every agent.
        return nil
    },
    Build: func(ctx context.Context, config Config, agent workload.AgentInfo) (workload.Instance, error) {
        return newCheckoutInstance(config), nil
    },
})
ref, err := workload.Reference(registry, "checkout", Config{Endpoint: "https://service.internal"})
```

An instance creates reusable virtual users. Each VU owns session state and runs one iteration at a time. The runnable [stateful HTTP example](examples/http/main.go) shows per-VU clients and cookies, connection reuse, cooperative cancellation, bounded failure classes, and custom response metrics using only the Go standard library.

See [Writing compiled workloads](docs/writing-workloads.md) for the lifecycle, versioning, metrics, cardinality, cancellation, and panic behavior.

## Pick the load model

Use open load when the arrival schedule must stay independent of response time. If all workers are busy, Tengen drops and counts the arrival instead of queuing it. Use closed load when you want a fixed or changing number of stateful users; each VU starts its next iteration after the prior one finishes.

| Question | Open arrival rate | Closed virtual users |
| --- | --- | --- |
| Primary target | operations/second | active VUs |
| Slow service does | raises in-flight work, then drops | lowers achieved operation rate |
| Typical use | traffic replay, capacity limit | journeys, sessions, concurrency |

## Read a result

- `phases` contains every named stage, its effective role, duration, rates, metrics, and `included_in_totals` flag.
- `groups.warmup`, `groups.measurement`, and `groups.cooldown` merge phases by role.
- `totals`, `offered_rate`, and `completed_rate` are measurement-only headline values.
- `planned_duration` includes all stages; `measured_duration` includes measurement stages only.
- `degraded` is independent from terminal state and explains missing-agent or partial-result conditions in `reasons`.

Tengen records offered, started, completed, failed, dropped, scheduler lag, and iteration latency automatically. History contains run-wide and per-phase aggregates, not raw events or one-second time series.

## Runtime guarantees

- Preparation snapshots compatible label-matched agents, validates every assignment, and durably commits a synchronized future start. A committed run is never rebalanced.
- Agents continue their complete local plans during controller or network outages. Unsent per-phase deltas stay bounded by phases and metric series.
- Assignment sequence numbers and SQLite transactions make replayed aggregate batches exact-once.
- Controller restart recovery accepts only the original live agent process session. A restarted agent process is agent loss.
- Missing final agents produce a degraded partial result after the finalization timeout; later batches are rejected.
- Cancellation is cooperative. Go cannot forcibly stop workload code that ignores its context.

Read [Architecture and failure semantics](docs/architecture.md) for the complete flow.

## Development and performance

```sh
make generate  # lint protobuf and reproduce checked-in generated Go
make test
make race
make vet
```

The module targets Go 1.26.5. See [the 1M operations/second benchmark](docs/benchmark.md) for its explicit warm-up, measured 60-second window, cool-down, hardware disclosure, and acceptance calculation.
