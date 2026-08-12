# Writing compiled workloads

## The lifecycle

Tengen workload code is ordinary Go linked into your application:

```text
registry entry -> one instance per agent assignment -> reusable stateful VUs -> sequential iterations
```

1. `workload.Register` records a unique workload name, implementation version, typed configuration validator, and factory.
2. `workload.Reference` strictly JSON-encodes and validates a scenario's typed configuration.
3. Every selected agent checks the exact name/version, strictly decodes the same JSON, validates it again, and calls `Build` during preparation.
4. The instance creates all required VUs before the synchronized start. A setup failure aborts preparation for the whole run.
5. Tengen repeatedly calls each VU's `Run` method, never concurrently on the same VU. `Close` releases VU and instance resources.

Increment the implementation version whenever deployed behavior or configuration compatibility changes. A controller will not assign `checkout/v2` to an agent advertising only `checkout/v1`.

## Stateful VUs

Put session state on the VU, not in package globals:

```go
type checkoutVU struct {
    client *http.Client
    token  string
    cartID string
}

func (vu *checkoutVU) Run(ctx context.Context, recorder *metrics.Recorder) workload.Outcome {
    request, err := http.NewRequestWithContext(ctx, http.MethodGet, vu.nextURL(), nil)
    if err != nil {
        return workload.Failed("request_build")
    }
    response, err := vu.client.Do(request)
    if err != nil {
        return workload.Failed("network")
    }
    defer response.Body.Close()
    // Record a bounded result and update this VU's session state.
    return workload.OK()
}
```

The complete runnable implementation in [`examples/http/main.go`](../examples/http/main.go) gives each VU its own cookie jar and client, reuses transport connections, drains response bodies, sends VU-local iteration state, and closes idle connections.

Try it against a disposable local standard-library server:

```sh
python3 -m http.server 8080
go run ./examples/http controller --state-dir .tengen-http
go run ./examples/http agent --id http-agent --max-vus 100 --max-in-flight 100
go run ./examples/http run open --url http://127.0.0.1:8080
# Or: go run ./examples/http run closed --url http://127.0.0.1:8080
```

Run those four commands in separate terminals. Both scenarios have a warm-up, three named measurement stages, and a cool-down; `--help` shows target and duration flags.

## Cancellation and timeouts

Use the iteration context for every blocking operation. Standard-library clients accept it through `http.NewRequestWithContext`, `database/sql` context methods, and `net.Dialer.DialContext`.

Tengen cancels the context when the run stops and applies `Test.IterationTimeout` to each iteration. Cancellation is cooperative: Go cannot kill a goroutine stuck in code that ignores its context. `GracefulStop` bounds how long the scheduler waits, but it cannot make non-cooperative code safe.

## Outcomes and panics

Return `workload.OK()` on success or `workload.Failed("bounded_class")` on failure. Classes become metric tags, so use a small vocabulary such as `network`, `timeout`, `http_4xx`, and `http_5xx`; never put raw URLs, messages, request IDs, or user IDs in a class.

Tengen catches a panic from `Run`, counts a `panic` failure, closes and discards that VU, and asks the instance for a replacement. A replacement failure leaves an inert failing VU so the run stays bounded and observable. Panic recovery is a containment mechanism, not a substitute for workload tests.

## Custom metrics

The recorder supports counters, gauges, and mergeable histograms:

```go
recorder.Counter("checkout_responses_total", 1,
    metrics.Tag{Key: "status_class", Value: "2xx"})
recorder.Gauge("checkout_cart_items", 3)
recorder.Histogram("checkout_payload_bytes", responseBytes)
```

Durations are recorded as nanoseconds. Gauges aggregate min, max, and latest. Histogram snapshots include common percentiles plus an encoded mergeable histogram.

Use `WithTags` when several measurements share fixed low-cardinality dimensions:

```go
operation, err := recorder.WithTags(metrics.Tag{Key: "operation", Value: "checkout"})
if err != nil {
    return workload.Failed("metric_setup")
}
operation.Counter("responses_total", 1, metrics.Tag{Key: "class", Value: "success"})
```

Each agent/run accepts at most 4,096 series, eight tags per series, and 32 histogram series by default. Invalid names/tags and excess series are rejected and counted in metric overflow. Prefer stable categories; do not tag by request ID, timestamp, URL with IDs, user, or unbounded error text.

Tengen automatically records offered, started, completed, failed by class, dropped, scheduler lag, and total iteration latency. Custom metrics should describe application behavior the framework cannot infer.

## Embed the CLI

Pass the same registry to `command.New`, then add scenario-specific flag binders and builders. The returned Cobra tree contains `controller`, `agent`, `run`, `status`, `list`, `show`, `stop`, and the Bubbles-based `dashboard`. The no-op and HTTP examples demonstrate this pattern without global framework configuration or executable plugins. The [terminal interface guide](interface.md) explains interactive controls and the JSON automation boundary.
