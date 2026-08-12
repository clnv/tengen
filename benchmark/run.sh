#!/bin/sh
set -eu

agents=${AGENTS:-4}
rate=${RATE:-1000000}
duration=${DURATION:-60s}
warmup=${WARMUP:-10s}
cooldown=${COOLDOWN:-5s}
address=${ADDRESS:-127.0.0.1:17070}
max_in_flight=${MAX_IN_FLIGHT:-4096}
report_dir=${REPORT_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/tengen-benchmark.XXXXXX")}
binary="$report_dir/tengen-noop"
verifier="$report_dir/verify"
controller_pid=""
agent_pids=""
monitor_pid=""

cleanup() {
  if [ -n "$monitor_pid" ]; then kill "$monitor_pid" 2>/dev/null || true; fi
  for pid in $agent_pids; do kill "$pid" 2>/dev/null || true; done
  if [ -n "$controller_pid" ]; then kill "$controller_pid" 2>/dev/null || true; fi
}
trap cleanup EXIT INT TERM

mkdir -p "$report_dir/state"
go build -o "$binary" ./examples/noop
go build -o "$verifier" ./benchmark/verify
"$binary" controller --listen "$address" --state-dir "$report_dir/state" >"$report_dir/controller.log" 2>&1 &
controller_pid=$!
sleep 1

i=1
while [ "$i" -le "$agents" ]; do
  "$binary" agent --controller "$address" --id "bench-$i" --max-in-flight "$max_in_flight" >"$report_dir/agent-$i.log" 2>&1 &
  agent_pids="$agent_pids $!"
  i=$((i + 1))
done
sleep 2

monitor_processes() {
  echo "timestamp pid cpu_percent rss_kb command"
  while kill -0 "$controller_pid" 2>/dev/null; do
    timestamp=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    for pid in $controller_pid $agent_pids; do
      if kill -0 "$pid" 2>/dev/null; then
        ps -p "$pid" -o pid= -o %cpu= -o rss= -o comm= | while IFS= read -r sample; do
          echo "$timestamp $sample"
        done
      fi
    done
    sleep 1
  done
}
monitor_processes >"$report_dir/processes.txt" &
monitor_pid=$!

{
  echo "date=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "go=$(go version)"
  echo "system=$(uname -a)"
  echo "agents=$agents rate=$rate warmup=$warmup measured_duration=$duration cooldown=$cooldown max_in_flight=$max_in_flight"
} >"$report_dir/environment.txt"

"$binary" run million --controller "$address" --rate "$rate" --warm-up "$warmup" --duration "$duration" --cool-down "$cooldown" --max-in-flight "$((agents * max_in_flight))" >"$report_dir/summary.json" 2>"$report_dir/progress.log"
kill "$monitor_pid" 2>/dev/null || true
wait "$monitor_pid" 2>/dev/null || true
monitor_pid=""
"$verifier" "$report_dir/summary.json" | tee "$report_dir/acceptance.txt"
wc -c "$report_dir/summary.json" "$report_dir/state/tengen.db" >"$report_dir/sizes.txt"
echo "benchmark report: $report_dir"
