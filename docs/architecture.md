# Architecture and failure semantics

## Control and data flow

1. An agent opens a bidirectional gRPC stream and advertises its process-session ID, labels, capacity, and exact workload name/version manifest.
2. Submission selects compatible agents deterministically. The controller scales the test plan by capacity, persists every assignment, and sends prepare messages.
3. Agents decode and validate configuration, construct the workload and all required VUs, then acknowledge readiness. Any rejection aborts the entire preparation.
4. The controller persists the synchronized start and planned end before sending commit messages. Agents use the complete local plan and do not require the controller to pace iterations.
5. Agents drain sharded metric stores periodically. Only per-phase aggregate deltas cross the network; the controller never receives per-operation events.
6. Each delta is identified by `(run, assignment, sequence)`. SQLite validates and merges the next sequence transactionally. Replays are acknowledged without another merge.
7. When every assignment sends a final batch, or the post-run deadline expires, the controller persists a terminal summary and atomically writes its JSON artifact.

Every open-rate and closed-VU stage carries its author-visible name and reporting role through global placement and per-agent scaling. Stage roles do not alter scheduling. Agents collect warm-up, measurement, and cool-down metrics in exactly the same way.

Open scheduling integrates each piecewise-linear rate curve to determine cumulative offered iterations. A millisecond scheduler quantum dispatches due iterations to a fixed worker set. A busy worker set causes immediate, counted drops; arrivals are never queued or converted into a latency-dependent rate.

Closed scheduling constructs the maximum required stateful VU set during preparation. Each VU starts or retires according to its linearly interpolated target and only runs one iteration at a time.

## Result aggregation

The controller keeps a summary for every planned phase, even when an agent produced no measurements for it. Unnamed legacy stages are reported as `stage-1`, `stage-2`, and so on; an omitted role is `measurement`.

Phase metrics are then merged into `warmup`, `measurement`, and `cooldown` role groups. Counters sum, histograms merge, and gauges retain min/max/latest. Group rates use the sum of that group's stage durations. Headline totals and rates are aliases of the measurement aggregate, while warm-up and cool-down remain queryable in their phases and groups. `MeasuredDuration` covers measurement stages only and `PlannedDuration` covers the entire plan.

## State and recovery

The SQLite store uses WAL, foreign keys, an exclusive controller connection, and embedded migrations. It contains test definitions, absolute schedule times, assignment/session ownership, metric sequence cursors, merged phase aggregates, state transitions, and finalized summaries.

Agents keep executing when the stream disappears. Drained deltas are merged into one bounded pending payload while disconnected. The immutable in-flight delta is replayed first after reconnection, so an ack lost during a controller crash cannot duplicate metrics.

On controller startup:

- submitted or preparing runs fail because commit was not durable;
- scheduled, running, and awaiting-results runs resume monitoring from their absolute timestamps;
- reconnecting agents with the original process-session receive an idempotent commit;
- a different agent session never takes over an existing assignment.

During a run, agent loss reduces achieved load and is not rebalanced. A completed run with missing final metrics is marked degraded. Stops immediately reach connected agents; a disconnected agent can only observe the stop after reconnecting and otherwise follows its previously committed plan.

## Boundedness

Metric identity is capped at 4,096 series per agent/run and eight tags per series. Because histograms are substantially heavier than counters and gauges, at most 32 histogram series are accepted by default. Invalid or excess measurements increment an overflow count. Recorders use 64 shards, fixed-range mergeable histograms, and bounded error classes. Controller traffic and disconnected-agent memory are proportional to agents, phases, and metric series—not iterations.
