# One-million-iterations benchmark

The v0.1 acceptance target is an aggregate 1,000,000 offered no-op iterations per second for a **measured 60-second hold** with at least 99% completed iterations. A 10-second warm-up ramp and 5-second cool-down ramp run outside that acceptance window. This is a framework-overhead benchmark, not a claim about an application protocol or unspecified hardware.

Run the multi-process harness from a clean checkout:

```sh
AGENTS=4 RATE=1000000 WARMUP=10s DURATION=60s COOLDOWN=5s ./benchmark/run.sh
```

The harness builds the compiled no-op application, starts one controller and the requested number of agent processes, runs the named warm-up/measurement/cool-down plan, and retains logs plus the final JSON result in a temporary report directory printed at exit. `DURATION` is only the measured hold; total planned duration is `WARMUP + DURATION + COOLDOWN`.

Record these values with every published result:

- commit and Go version;
- OS, architecture, CPU model/core count, and memory;
- agent count and per-agent `max-in-flight`;
- warm-up, measured, cool-down, and total planned durations;
- offered, completed, failed, and dropped totals;
- measurement-group offered and completed rates from the final summary;
- controller and aggregate agent peak RSS/CPU from `processes.txt`;
- result/database sizes and per-agent metric-batch counts.

Acceptance uses the measurement-only headline fields and requires `completed_rate / offered_rate >= 0.99`, no unexpected measurement failures, bounded controller memory during the run, and metric traffic that remains stable when rate increases without changing agent/phase/series count. Warm-up and cool-down remain in `groups` and `phases` for diagnosis but do not change the ratio. Run the harness once with the controller stopped and restarted mid-test to validate that agent memory remains bounded and exactly-once totals survive replay.

Performance results are hardware-specific and should not be committed as a universal guarantee. Commit dated reports under `docs/benchmarks/` with the full command and environment.
