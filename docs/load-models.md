# Choosing and shaping load

## Open or closed?

The choice is about what stays fixed when the system slows down.

### Open arrival rate

An open model offers work on a time schedule, independent of completion time. Use it to ask “can the system sustain this traffic rate?”

```go
test.Load = load.Open(2_000,
    load.WarmupRate("warm-up", 0, 500, 30*time.Second),
    load.HoldRate("baseline", 500, 2*time.Minute),
    load.RampRate("stress", 500, 2_000, time.Minute),
    load.HoldRate("peak", 2_000, 2*time.Minute),
    load.CooldownRate("cool-down", 2_000, 0, 30*time.Second),
)
```

`maxInFlight` is a safety boundary. When every executor is busy, an arrival is immediately counted as dropped; it is never queued. Compare offered, started, completed, and dropped counts when deciding whether the target rate was achieved.

### Closed virtual users

A closed model keeps a target number of reusable VUs active. Use it to ask “what happens with this many concurrent sessions?”

```go
test.Load = load.Closed(
    load.WarmupVUs("sign-in", 0, 10, 30*time.Second),
    load.HoldVUs("steady", 10, 5*time.Minute),
    load.RampVUs("growth", 10, 50, time.Minute),
    load.HoldVUs("peak", 50, 5*time.Minute),
    load.CooldownVUs("drain", 50, 0, 30*time.Second),
)
```

Each VU runs sequential iterations and retains state. A slow service reduces completed operations per second instead of changing the VU target. A VU that is ramped down retires after its current iteration.

## Stage roles

| Role | Work runs? | Metrics retained? | Included in headlines? |
| --- | --- | --- | --- |
| `warmup` | yes | yes | no |
| `measurement` | yes | yes | yes |
| `cooldown` | yes | yes | no |

Roles affect reporting only. Scheduling, failures, custom metrics, placement, and cancellation behave identically in every role.

Every test needs at least one measurement stage. Names must be unique after defaults are applied. Raw stages can omit both fields:

```go
load.RateStage{Duration: time.Minute, From: 100, To: 100}
```

That stage is reported as `stage-1` with role `measurement`. Raw `Model`, `OpenModel`, `ClosedModel`, `RateStage`, and `VUStage` literals remain useful when a builder wants to assign roles dynamically.

## Common load-shape recipes

All examples below use rates; replace the helpers with their `VUs` equivalents for closed load.

### Warm-up, hold, and cool-down

```go
load.WarmupRate("warm-up", 0, 200, 30*time.Second)
load.HoldRate("steady", 200, 5*time.Minute)
load.CooldownRate("cool-down", 200, 0, 30*time.Second)
```

Use warm-up to establish connections, caches, JIT state, or session data before headline measurement. It is still measured, so inspect it when warm-up behavior itself is suspicious.

### Ramp

```go
load.RampRate("capacity search", 200, 1_000, 4*time.Minute)
```

The target changes linearly. The preceding stage must end at 200 and the following stage must start at 1,000.

### Stair-step

```go
load.HoldRate("step 1", 100, time.Minute),
load.RampRate("to step 2", 100, 250, time.Second),
load.HoldRate("step 2", 250, time.Minute),
load.RampRate("to step 3", 250, 500, time.Second),
load.HoldRate("step 3", 500, time.Minute),
```

Use short ramps between holds because discontinuous adjacent targets are rejected. Every hold and ramp above is a measurement stage and appears separately in `phases` while merging into `groups.measurement`.

### Spike

```go
load.HoldRate("normal", 100, 2*time.Minute),
load.RampRate("spike up", 100, 2_000, time.Second),
load.HoldRate("spike", 2_000, 15*time.Second),
load.RampRate("recover", 2_000, 100, time.Second),
load.HoldRate("after spike", 100, 2*time.Minute),
```

### Soak

```go
load.WarmupRate("warm-up", 0, 300, time.Minute),
load.HoldRate("four-hour soak", 300, 4*time.Hour),
load.CooldownRate("cool-down", 300, 0, time.Minute),
```

Tengen persists totals and phase aggregates rather than raw events or a historical one-second series, so controller storage does not grow with operation count.

## Reading phase and group results

Each final `PhaseSummary` contains `name`, `role`, `included_in_totals`, `duration`, offered/completed rates, and its complete metric snapshot. `Summary.Groups` merges all phases with the same role:

- counters are summed;
- histograms are merged and percentiles recomputed;
- gauges retain min, max, and latest;
- duration is summed before group rates are calculated.

`Summary.Totals` is the measurement group snapshot. `Summary.OfferedRate` and `CompletedRate` use `MeasuredDuration`, not total wall-plan duration. `PlannedDuration` includes warm-up, measurement, and cool-down.
