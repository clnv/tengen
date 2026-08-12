// Command tengen-http demonstrates a user-compiled, stateful HTTP workload.
// Tengen itself intentionally contains no built-in protocol clients.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"os/signal"
	"strconv"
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

const httpWorkloadName = "stateful-http"

type httpConfig struct {
	URL     string        `json:"url"`
	Timeout time.Duration `json:"timeout"`
}

type httpInstance struct {
	config httpConfig
}

type httpVU struct {
	id         uint64
	iterations uint64
	url        string
	client     *http.Client
}

func (instance httpInstance) NewVU(_ context.Context, info workload.VUInfo) (workload.VU, error) {
	jar, err := cookiejar.New(nil)
	if err != nil {
		return nil, err
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = 2
	return &httpVU{
		id:     info.ID,
		url:    instance.config.URL,
		client: &http.Client{Transport: transport, Jar: jar, Timeout: instance.config.Timeout},
	}, nil
}

func (httpInstance) Close(context.Context) error { return nil }

func (vu *httpVU) Run(ctx context.Context, recorder *metrics.Recorder) workload.Outcome {
	vu.iterations++
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, vu.url, nil)
	if err != nil {
		return workload.Failed("request_build")
	}
	request.Header.Set("X-Tengen-VU", strconv.FormatUint(vu.id, 10))
	request.Header.Set("X-Tengen-Iteration", strconv.FormatUint(vu.iterations, 10))

	started := time.Now()
	response, err := vu.client.Do(request)
	if err != nil {
		class := transportFailureClass(ctx, err)
		recorder.Counter("http_transport_errors_total", 1, metrics.Tag{Key: "class", Value: class})
		return workload.Failed(class)
	}
	bytesRead, readErr := io.Copy(io.Discard, response.Body)
	closeErr := response.Body.Close()
	statusClass := fmt.Sprintf("%dxx", response.StatusCode/100)
	statusTag := metrics.Tag{Key: "status", Value: strconv.Itoa(response.StatusCode)}
	classTag := metrics.Tag{Key: "status_class", Value: statusClass}
	recorder.Counter("http_responses_total", 1, statusTag)
	recorder.Gauge("http_last_status", float64(response.StatusCode))
	recorder.Histogram("http_response_size_bytes", bytesRead, classTag)
	recorder.Histogram("http_request_duration_ns", time.Since(started).Nanoseconds(), classTag)
	if readErr != nil || closeErr != nil {
		return workload.Failed("response_body")
	}
	if response.StatusCode >= 500 {
		return workload.Failed("http_5xx")
	}
	if response.StatusCode >= 400 {
		return workload.Failed("http_4xx")
	}
	return workload.OK()
}

func (vu *httpVU) Close(context.Context) error {
	vu.client.CloseIdleConnections()
	return nil
}

func transportFailureClass(ctx context.Context, err error) string {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return "canceled"
	}
	var urlError *url.Error
	if errors.As(err, &urlError) && urlError.Timeout() {
		return "timeout"
	}
	return "network"
}

func registerHTTP(registry *workload.Registry) error {
	return workload.Register(registry, workload.Registration[httpConfig]{
		Name: httpWorkloadName, Version: "v1",
		Validate: func(config httpConfig) error {
			target, err := url.Parse(config.URL)
			if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" {
				return fmt.Errorf("url must be an absolute http or https URL")
			}
			if config.Timeout <= 0 {
				return fmt.Errorf("timeout must be positive")
			}
			return nil
		},
		Build: func(_ context.Context, config httpConfig, _ workload.AgentInfo) (workload.Instance, error) {
			return httpInstance{config: config}, nil
		},
	})
}

type commonFlags struct {
	url      string
	timeout  time.Duration
	warmup   time.Duration
	baseline time.Duration
	ramp     time.Duration
	peak     time.Duration
	cooldown time.Duration
}

func (flags *commonFlags) bind(set *pflag.FlagSet) {
	set.StringVar(&flags.url, "url", "http://127.0.0.1:8080", "absolute target URL")
	set.DurationVar(&flags.timeout, "timeout", 5*time.Second, "per-request client timeout")
	set.DurationVar(&flags.warmup, "warm-up", 5*time.Second, "warm-up ramp duration; zero disables it")
	set.DurationVar(&flags.baseline, "baseline-duration", 10*time.Second, "measured baseline hold")
	set.DurationVar(&flags.ramp, "ramp-duration", 5*time.Second, "measured baseline-to-peak ramp")
	set.DurationVar(&flags.peak, "peak-duration", 10*time.Second, "measured peak hold")
	set.DurationVar(&flags.cooldown, "cool-down", 5*time.Second, "cool-down ramp duration; zero disables it")
}

func (flags commonFlags) validate() error {
	if flags.warmup < 0 || flags.cooldown < 0 {
		return fmt.Errorf("warm-up and cool-down durations cannot be negative")
	}
	if flags.baseline <= 0 || flags.ramp <= 0 || flags.peak <= 0 {
		return fmt.Errorf("measurement stage durations must be positive")
	}
	return nil
}

func openScenario(registry *workload.Registry) command.Scenario {
	var common commonFlags
	var baselineRate, peakRate float64
	var maxInFlight uint64
	return command.Scenario{
		Name: "open", Description: "Open arrival-rate HTTP scenario",
		BindFlags: func(flags *pflag.FlagSet) {
			common.bind(flags)
			flags.Float64Var(&baselineRate, "baseline-rate", 25, "baseline requests per second")
			flags.Float64Var(&peakRate, "peak-rate", 100, "peak requests per second")
			flags.Uint64Var(&maxInFlight, "max-in-flight", 100, "maximum concurrent requests")
		},
		Build: func(context.Context) (tengen.Test, error) {
			if err := common.validate(); err != nil {
				return tengen.Test{}, err
			}
			if baselineRate <= 0 || peakRate <= 0 || maxInFlight == 0 {
				return tengen.Test{}, fmt.Errorf("rates and max-in-flight must be positive")
			}
			ref, err := workload.Reference(registry, httpWorkloadName, httpConfig{URL: common.url, Timeout: common.timeout})
			if err != nil {
				return tengen.Test{}, err
			}
			stages := make([]load.RateStage, 0, 5)
			if common.warmup > 0 {
				stages = append(stages, load.WarmupRate("connect", 0, baselineRate, common.warmup))
			}
			stages = append(stages,
				load.HoldRate("baseline", baselineRate, common.baseline),
				load.RampRate("ramp", baselineRate, peakRate, common.ramp),
				load.HoldRate("peak", peakRate, common.peak),
			)
			if common.cooldown > 0 {
				stages = append(stages, load.CooldownRate("drain", peakRate, 0, common.cooldown))
			}
			return tengen.Test{Name: "http-open", Workload: ref, Load: load.Open(maxInFlight, stages...)}, nil
		},
	}
}

func closedScenario(registry *workload.Registry) command.Scenario {
	var common commonFlags
	var baselineVUs, peakVUs uint64
	return command.Scenario{
		Name: "closed", Description: "Closed virtual-user HTTP scenario",
		BindFlags: func(flags *pflag.FlagSet) {
			common.bind(flags)
			flags.Uint64Var(&baselineVUs, "baseline-vus", 5, "baseline active virtual users")
			flags.Uint64Var(&peakVUs, "peak-vus", 20, "peak active virtual users")
		},
		Build: func(context.Context) (tengen.Test, error) {
			if err := common.validate(); err != nil {
				return tengen.Test{}, err
			}
			if baselineVUs == 0 || peakVUs == 0 {
				return tengen.Test{}, fmt.Errorf("VU targets must be positive")
			}
			ref, err := workload.Reference(registry, httpWorkloadName, httpConfig{URL: common.url, Timeout: common.timeout})
			if err != nil {
				return tengen.Test{}, err
			}
			stages := make([]load.VUStage, 0, 5)
			if common.warmup > 0 {
				stages = append(stages, load.WarmupVUs("connect", 0, baselineVUs, common.warmup))
			}
			stages = append(stages,
				load.HoldVUs("baseline", baselineVUs, common.baseline),
				load.RampVUs("ramp", baselineVUs, peakVUs, common.ramp),
				load.HoldVUs("peak", peakVUs, common.peak),
			)
			if common.cooldown > 0 {
				stages = append(stages, load.CooldownVUs("drain", peakVUs, 0, common.cooldown))
			}
			return tengen.Test{Name: "http-closed", Workload: ref, Load: load.Closed(stages...)}, nil
		},
	}
}

func newCommand() (*cobra.Command, error) {
	registry := workload.NewRegistry()
	if err := registerHTTP(registry); err != nil {
		return nil, err
	}
	return command.New(command.Options{
		Use: "tengen-http", Registry: registry,
		Scenarios: []command.Scenario{openScenario(registry), closedScenario(registry)},
	})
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
