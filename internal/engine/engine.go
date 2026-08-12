package engine

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/clnv/tengen/internal/model"
	"github.com/clnv/tengen/metrics"
	"github.com/clnv/tengen/workload"
)

const schedulerQuantum = time.Millisecond

type Prepared struct {
	assignment model.Assignment
	instance   workload.Instance
	vus        []workload.VU
	stores     []*metrics.Store
	logger     *slog.Logger
	now        func() time.Time

	mu      sync.Mutex
	started bool
	cancel  context.CancelFunc
	done    chan error
	vuID    atomic.Uint64
}

func Prepare(ctx context.Context, assignment model.Assignment, registry *workload.Registry, info workload.AgentInfo, logger *slog.Logger) (*Prepared, error) {
	assignment.Test = assignment.Test.WithDefaults()
	if err := assignment.Test.Validate(); err != nil {
		return nil, err
	}
	instance, err := registry.Build(ctx, assignment.Test.Workload, info)
	if err != nil {
		return nil, err
	}
	maximum := maximumVUs(assignment)
	if logger == nil {
		logger = slog.Default()
	}
	prepared := &Prepared{assignment: assignment, instance: instance, logger: logger, now: time.Now, done: make(chan error, 1)}
	prepared.vus = make([]workload.VU, maximum)
	for i := range prepared.vus {
		vu, buildErr := instance.NewVU(ctx, workload.VUInfo{ID: uint64(i + 1)})
		if buildErr != nil {
			for j := 0; j < i; j++ {
				_ = prepared.vus[j].Close(ctx)
			}
			_ = instance.Close(ctx)
			return nil, fmt.Errorf("engine: create VU %d: %w", i+1, buildErr)
		}
		prepared.vus[i] = vu
	}
	prepared.vuID.Store(uint64(len(prepared.vus)))
	var phaseCount int
	if assignment.Test.Load.Open != nil {
		phaseCount = len(assignment.Test.Load.Open.Stages)
	} else {
		phaseCount = len(assignment.Test.Load.Closed.Stages)
	}
	prepared.stores = make([]*metrics.Store, phaseCount)
	for i := range prepared.stores {
		prepared.stores[i] = metrics.NewStore(assignment.Test.MetricLimits)
	}
	return prepared, nil
}

func maximumVUs(assignment model.Assignment) int {
	if assignment.Test.Load.Open != nil {
		return int(assignment.Test.Load.Open.MaxInFlight)
	}
	var maximum uint64
	for _, stage := range assignment.Test.Load.Closed.Stages {
		maximum = max(maximum, stage.From, stage.To)
	}
	return int(maximum)
}

func (p *Prepared) Start(parent context.Context, startAt time.Time) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started {
		return fmt.Errorf("engine: assignment already started")
	}
	p.started = true
	ctx, cancel := context.WithCancel(parent)
	p.cancel = cancel
	go func() {
		var err error
		if wait := time.Until(startAt); wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				err = ctx.Err()
				p.finish(ctx, err)
				return
			case <-timer.C:
			}
		}
		if p.assignment.Test.Load.Open != nil {
			err = p.runOpen(ctx)
		} else {
			err = p.runClosed(ctx)
		}
		p.finish(ctx, err)
	}()
	return nil
}

func (p *Prepared) finish(ctx context.Context, runErr error) {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.assignment.Test.GracefulStop)
	defer cancel()
	for _, vu := range p.vus {
		_ = vu.Close(closeCtx)
	}
	_ = p.instance.Close(closeCtx)
	p.done <- runErr
	close(p.done)
}

func (p *Prepared) Stop() {
	p.mu.Lock()
	if p.cancel != nil {
		p.cancel()
		p.mu.Unlock()
		return
	}
	if !p.started {
		p.started = true
		go p.finish(context.Background(), context.Canceled)
	}
	p.mu.Unlock()
}

func (p *Prepared) Done() <-chan error { return p.done }

func (p *Prepared) Drain() model.MetricPayload {
	payload := model.MetricPayload{Phases: make([]model.PhaseMetrics, 0, len(p.stores))}
	for i, store := range p.stores {
		snapshot := store.Drain()
		if len(snapshot.Series) > 0 || snapshot.Overflow > 0 {
			payload.Phases = append(payload.Phases, model.PhaseMetrics{Index: i, Metrics: snapshot})
		}
	}
	return payload
}

type job struct{ phase int }

func (p *Prepared) runOpen(ctx context.Context) error {
	model := p.assignment.Test.Load.Open
	jobs := make(chan job)
	var workers sync.WaitGroup
	for i := range p.vus {
		workers.Add(1)
		go func(index int) {
			defer workers.Done()
			p.openWorker(ctx, index, jobs)
		}(i)
	}

	started := p.now()
	ticker := time.NewTicker(schedulerQuantum)
	defer ticker.Stop()
	var offered uint64
	for {
		elapsed := p.now().Sub(started)
		if elapsed >= p.assignment.Test.Load.Duration() {
			break
		}
		select {
		case <-ctx.Done():
			close(jobs)
			workers.Wait()
			return ctx.Err()
		case tick := <-ticker.C:
			elapsed = tick.Sub(started)
			expected := model.Expected(elapsed)
			due := uint64(expected)
			if due <= offered {
				continue
			}
			_, phase, ok := model.RateAt(elapsed)
			if !ok {
				phase = len(model.Stages) - 1
			}
			recorder := p.stores[phase].Recorder()
			lag := p.now().Sub(tick)
			if lag > 0 {
				recorder.Histogram("tengen_scheduler_lag_ns", lag.Nanoseconds())
			}
			count := due - offered
			recorder.Counter("tengen_offered_total", float64(count))
			for range count {
				select {
				case jobs <- job{phase: phase}:
				default:
					recorder.Counter("tengen_dropped_total", 1)
				}
			}
			offered = due
		}
	}
	close(jobs)
	done := make(chan struct{})
	go func() { workers.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-time.After(p.assignment.Test.GracefulStop):
		p.Stop()
		<-done
		return context.DeadlineExceeded
	case <-ctx.Done():
		<-done
		return ctx.Err()
	}
}

func (p *Prepared) openWorker(ctx context.Context, index int, jobs <-chan job) {
	vu := p.vus[index]
	recorders := make(map[int]*metrics.Recorder, len(p.stores))
	for assignment := range jobs {
		recorder := recorders[assignment.phase]
		if recorder == nil {
			recorder = p.stores[assignment.phase].Recorder()
			recorders[assignment.phase] = recorder
		}
		vu = p.execute(ctx, vu, uint64(index+1), recorder)
	}
	p.vus[index] = vu
}

func (p *Prepared) runClosed(ctx context.Context) error {
	started := p.now()
	if len(p.vus) == 0 {
		timer := time.NewTimer(p.assignment.Test.Load.Duration())
		defer timer.Stop()
		select {
		case <-timer.C:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	var workers sync.WaitGroup
	for index, vu := range p.vus {
		workers.Add(1)
		go func(index int, vu workload.VU) {
			defer workers.Done()
			recorders := make(map[int]*metrics.Recorder, len(p.stores))
			for {
				elapsed := p.now().Sub(started)
				desired, phase, ok := p.assignment.Test.Load.Closed.VUsAt(elapsed)
				if !ok {
					p.vus[index] = vu
					return
				}
				if uint64(index) >= desired {
					select {
					case <-ctx.Done():
						p.vus[index] = vu
						return
					case <-time.After(schedulerQuantum):
						continue
					}
				}
				recorder := recorders[phase]
				if recorder == nil {
					recorder = p.stores[phase].Recorder()
					recorders[phase] = recorder
				}
				recorder.Counter("tengen_offered_total", 1)
				vu = p.execute(ctx, vu, uint64(index+1), recorder)
			}
		}(index, vu)
	}
	workers.Wait()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return nil
}

func (p *Prepared) execute(ctx context.Context, vu workload.VU, id uint64, recorder *metrics.Recorder) workload.VU {
	recorder.Counter("tengen_started_total", 1)
	iterationCtx, cancel := context.WithTimeout(ctx, p.assignment.Test.IterationTimeout)
	started := p.now()
	outcome, panicked := safeRun(iterationCtx, vu, recorder)
	cancel()
	recorder.Histogram("tengen_iteration_duration_ns", p.now().Sub(started).Nanoseconds())
	recorder.Counter("tengen_completed_total", 1)
	if outcome.Status != workload.Success {
		class := outcome.Class
		if class == "" {
			class = "failed"
		}
		recorder.Counter("tengen_failed_total", 1, metrics.Tag{Key: "class", Value: class})
	}
	if !panicked {
		return vu
	}
	_ = vu.Close(context.WithoutCancel(ctx))
	replacementID := p.vuID.Add(1)
	replacement, err := p.instance.NewVU(context.WithoutCancel(ctx), workload.VUInfo{ID: replacementID})
	if err != nil {
		p.logger.Error("replace panicked VU", "vu", id, "error", err)
		return inertVU{}
	}
	return replacement
}

func safeRun(ctx context.Context, vu workload.VU, recorder *metrics.Recorder) (outcome workload.Outcome, panicked bool) {
	defer func() {
		if recovered := recover(); recovered != nil {
			outcome = workload.Failed("panic")
			panicked = true
		}
	}()
	outcome = vu.Run(ctx, recorder)
	if outcome.Status != workload.Success && outcome.Status != workload.Failure {
		outcome = workload.Failed("invalid_outcome")
	}
	return outcome, false
}

type inertVU struct{}

func (inertVU) Run(context.Context, *metrics.Recorder) workload.Outcome {
	return workload.Failed("vu_replacement_failed")
}
func (inertVU) Close(context.Context) error { return nil }
