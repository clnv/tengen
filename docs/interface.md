# Terminal interface

Tengen applications built with `command.New` include a full-screen controller console and a remote `dashboard` command, also available as `ui`. They use [Bubbles](https://github.com/charmbracelet/bubbles) components on Bubble Tea v2:

- a table for live and historical run navigation;
- a spinner while controller requests are in flight;
- a viewport for scrollable final summaries and active-run details.

Start a controller and its operator console in one process:

```sh
go run ./examples/noop controller --ui --state-dir .tengen
```

Quitting this console shuts down its embedded controller cleanly. For service managers and containers, omit `--ui` to retain the headless blocking controller.

Connect a remote console to an already-running controller:

```sh
go run ./examples/noop dashboard
```

For a controller on a trusted remote network:

```sh
go run ./examples/noop dashboard \
  --controller 10.0.0.8:7070 \
  --limit 200 \
  --refresh 2s
```

V0.1 transport is plaintext and unauthenticated. Do not expose the controller outside a trusted private network.

## Controls

### Run list

| Key | Action |
| --- | --- |
| `↑` / `k` | select the previous run |
| `↓` / `j` | select the next run |
| Page Up / Page Down | move through a long history |
| Enter | open the selected run |
| `n` | choose and start a compiled scenario |
| `s` | request cancellation of the selected active run |
| `r` | refresh immediately |
| `q` / Ctrl-C | quit |

The state column adds `!` when degradation is tracked independently from run state.

### Scenario start

Press `n` from the run list or detail view. The scenario picker contains the same application-compiled scenarios as `run`. Enter submits the selected scenario with its current flag defaults; Escape cancels. Use the normal `run SCENARIO` command when you need to override scenario-specific flags.

Starting still performs the complete transactional preparation. The interface reports missing workload versions, insufficient compatible agents, invalid configuration, or other submission failures without leaving the console.

### Run detail

| Key | Action |
| --- | --- |
| `↑` / `k` | scroll up |
| `↓` / `j` | scroll down |
| Page Up / Page Down | scroll by a page |
| Escape / Backspace | return to the run list |
| `n` | choose and start a compiled scenario |
| `s` | stop this run after confirmation |
| `r` | refresh immediately |
| `q` / Ctrl-C | quit |

Active runs show their plan while waiting for a final summary. Finalized runs show measurement-only headline rates, warm-up/measurement/cool-down groups, every named phase, agent participation, and degradation reasons. A `*` beside a phase means it contributes to headline totals.

Stopping requires a second `y` confirmation. Connected agents receive cancellation immediately. A disconnected agent can receive it only after reconnecting and otherwise follows its committed plan until its planned end.

## JSON remains the automation interface

The dashboard is explicitly interactive. Existing commands retain stable JSON output:

```sh
tengen-noop list > runs.json
tengen-noop show RUN_ID > summary.json
tengen-noop run million --wait=false > submitted.json
```

This separation prevents ANSI rendering or interactive control sequences from entering pipes, CI logs, benchmark artifacts, or consumers of the public Go client.

## Embedding

`command.New` installs `dashboard` alongside `controller`, `agent`, `run`, `status`, `list`, `show`, and `stop`. The controller adds `--ui`, `--ui-limit`, and `--ui-refresh`; the remote dashboard uses `--limit` and `--refresh`. Both use Cobra's configured input and output streams, so embedding applications can keep controlling terminal ownership with `SetIn`, `SetOut`, and `SetErr`. Scenario binaries do not need their own Bubble Tea model.
