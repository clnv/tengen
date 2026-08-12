// Package agent runs compiled workloads assigned by a Tengen controller.
package agent

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/clnv/tengen"
	"github.com/clnv/tengen/internal/engine"
	"github.com/clnv/tengen/internal/model"
	protocol "github.com/clnv/tengen/internal/protocol/tengenv1"
	"github.com/clnv/tengen/workload"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const protocolVersion = 1
const maxMessageSize = 32 << 20

type Config struct {
	ControllerAddress string
	ID                string
	Labels            map[string]string
	Capacity          tengen.Capacity
	Registry          *workload.Registry
	HeartbeatInterval time.Duration
	FlushInterval     time.Duration
	ReconnectMin      time.Duration
	ReconnectMax      time.Duration
	DialOptions       []grpc.DialOption
	Logger            *slog.Logger
}

func (c Config) withDefaults() (Config, error) {
	if c.ControllerAddress == "" {
		return c, errors.New("agent: controller address is required")
	}
	if c.Registry == nil {
		return c, errors.New("agent: workload registry is required")
	}
	if c.ID == "" {
		hostname, _ := os.Hostname()
		c.ID = hostname + "-" + randomID()
	}
	if err := c.Capacity.Validate(); err != nil {
		return c, err
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 5 * time.Second
	}
	if c.FlushInterval <= 0 {
		c.FlushInterval = time.Second
	}
	if c.ReconnectMin <= 0 {
		c.ReconnectMin = 200 * time.Millisecond
	}
	if c.ReconnectMax <= 0 {
		c.ReconnectMax = 5 * time.Second
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c, nil
}

type Runner struct {
	config    Config
	sessionID string

	mu          sync.Mutex
	assignments map[string]*activeAssignment
}

type activeAssignment struct {
	assignment model.Assignment
	prepared   *engine.Prepared
	started    bool
	finalReady bool
	finalAcked bool
	lastAck    uint64
	pending    model.MetricPayload
	inflight   *metricEnvelope
}

type metricEnvelope struct {
	sequence uint64
	final    bool
	payload  model.MetricPayload
	sent     bool
}

func New(config Config) (*Runner, error) {
	config, err := config.withDefaults()
	if err != nil {
		return nil, err
	}
	return &Runner{config: config, sessionID: randomID(), assignments: make(map[string]*activeAssignment)}, nil
}

func (r *Runner) Run(ctx context.Context) error {
	delay := r.config.ReconnectMin
	for {
		if err := r.connect(ctx); err != nil && !errors.Is(err, context.Canceled) {
			r.config.Logger.Warn("controller connection ended", "error", err, "retry_in", delay)
		}
		if ctx.Err() != nil {
			r.stopAll()
			return ctx.Err()
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			r.stopAll()
			return ctx.Err()
		case <-timer.C:
		}
		delay = min(delay*2, r.config.ReconnectMax)
	}
}

func (r *Runner) connect(ctx context.Context) error {
	options := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMessageSize), grpc.MaxCallSendMsgSize(maxMessageSize)),
	}
	options = append(options, r.config.DialOptions...)
	connection, err := grpc.NewClient(r.config.ControllerAddress, options...)
	if err != nil {
		return err
	}
	defer connection.Close()
	stream, err := protocol.NewControlPlaneServiceClient(connection).Connect(ctx)
	if err != nil {
		return err
	}
	sentAt := time.Now()
	hello := &protocol.AgentHello{
		AgentId: r.config.ID, SessionId: r.sessionID, Labels: r.config.Labels,
		MaxVus: r.config.Capacity.MaxVUs, MaxInFlight: r.config.Capacity.MaxInFlight, RateWeight: r.config.Capacity.RateWeight,
		Workloads: r.config.Registry.Manifest(), SentAtUnixNano: sentAt.UnixNano(), ProtocolVersion: protocolVersion,
	}
	if err := stream.Send(&protocol.ConnectRequest{Payload: &protocol.ConnectRequest_Hello{Hello: hello}}); err != nil {
		return err
	}
	response, err := stream.Recv()
	if err != nil {
		return err
	}
	controllerHello := response.GetHello()
	if controllerHello == nil {
		return errors.New("agent: controller did not send hello")
	}
	if controllerHello.Error != "" {
		return errors.New(controllerHello.Error)
	}
	if controllerHello.ProtocolVersion != protocolVersion {
		return fmt.Errorf("agent: controller protocol version %d is unsupported", controllerHello.ProtocolVersion)
	}
	r.mu.Lock()
	for _, assignment := range r.assignments {
		if assignment.inflight != nil {
			assignment.inflight.sent = false
		}
	}
	r.mu.Unlock()
	r.config.Logger.Info("connected to controller", "address", r.config.ControllerAddress, "session", r.sessionID)

	responses := make(chan *protocol.ConnectRequest, 64)
	receiveErr := make(chan error, 1)
	go func() {
		for {
			message, err := stream.Recv()
			if err != nil {
				receiveErr <- err
				return
			}
			r.handleController(ctx, message, responses)
		}
	}()
	heartbeat := time.NewTicker(r.config.HeartbeatInterval)
	defer heartbeat.Stop()
	flush := time.NewTicker(r.config.FlushInterval)
	defer flush.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-receiveErr:
			return err
		case response := <-responses:
			if err := stream.Send(response); err != nil {
				return err
			}
		case now := <-heartbeat.C:
			if err := stream.Send(&protocol.ConnectRequest{Payload: &protocol.ConnectRequest_Heartbeat{Heartbeat: &protocol.Heartbeat{SentAtUnixNano: now.UnixNano()}}}); err != nil {
				return err
			}
		case <-flush.C:
			for _, message := range r.metricMessages() {
				if err := stream.Send(message); err != nil {
					return err
				}
			}
		}
	}
}

func (r *Runner) handleController(root context.Context, message *protocol.ConnectResponse, responses chan<- *protocol.ConnectRequest) {
	switch payload := message.Payload.(type) {
	case *protocol.ConnectResponse_Prepare:
		result := r.prepare(root, payload.Prepare)
		responses <- &protocol.ConnectRequest{Payload: &protocol.ConnectRequest_PrepareResult{PrepareResult: result}}
	case *protocol.ConnectResponse_Commit:
		if err := r.commit(root, payload.Commit); err != nil {
			r.config.Logger.Error("commit assignment", "assignment", payload.Commit.AssignmentId, "error", err)
		}
	case *protocol.ConnectResponse_Stop:
		r.stop(payload.Stop.AssignmentId)
	case *protocol.ConnectResponse_MetricAck:
		r.ack(payload.MetricAck)
	}
}

func (r *Runner) prepare(ctx context.Context, request *protocol.PrepareAssignment) *protocol.PrepareResult {
	result := &protocol.PrepareResult{RunId: request.RunId, AssignmentId: request.AssignmentId}
	r.mu.Lock()
	if existing := r.assignments[request.AssignmentId]; existing != nil {
		result.Ready = existing.assignment.RunID == request.RunId
		if !result.Ready {
			result.Error = "assignment ID belongs to another run"
		}
		r.mu.Unlock()
		return result
	}
	r.mu.Unlock()
	var assignment model.Assignment
	if err := json.Unmarshal(request.AssignmentJson, &assignment); err != nil {
		result.Error = err.Error()
		return result
	}
	if assignment.RunID != request.RunId || assignment.AssignmentID != request.AssignmentId {
		result.Error = "assignment envelope mismatch"
		return result
	}
	prepared, err := engine.Prepare(ctx, assignment, r.config.Registry, workload.AgentInfo{ID: r.config.ID, Labels: r.config.Labels}, r.config.Logger)
	if err != nil {
		result.Error = err.Error()
		return result
	}
	r.mu.Lock()
	if r.assignments[request.AssignmentId] != nil {
		r.mu.Unlock()
		prepared.Stop()
		result.Ready = true
		return result
	}
	r.assignments[request.AssignmentId] = &activeAssignment{assignment: assignment, prepared: prepared}
	r.mu.Unlock()
	result.Ready = true
	return result
}

func (r *Runner) commit(ctx context.Context, request *protocol.CommitAssignment) error {
	r.mu.Lock()
	assignment := r.assignments[request.AssignmentId]
	if assignment == nil || assignment.assignment.RunID != request.RunId {
		r.mu.Unlock()
		return errors.New("assignment was not prepared in this agent session")
	}
	if assignment.started {
		r.mu.Unlock()
		return nil
	}
	assignment.started = true
	prepared := assignment.prepared
	r.mu.Unlock()
	if err := prepared.Start(ctx, time.Unix(0, request.StartAtUnixNano)); err != nil {
		return err
	}
	go func() {
		err := <-prepared.Done()
		if err != nil && !errors.Is(err, context.Canceled) {
			r.config.Logger.Warn("assignment finished with error", "assignment", request.AssignmentId, "error", err)
		}
		r.mu.Lock()
		assignment := r.assignments[request.AssignmentId]
		if assignment != nil {
			_ = assignment.pending.Merge(prepared.Drain())
			assignment.finalReady = true
		}
		r.mu.Unlock()
	}()
	return nil
}

func (r *Runner) metricMessages() []*protocol.ConnectRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	ids := make([]string, 0, len(r.assignments))
	for id := range r.assignments {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var result []*protocol.ConnectRequest
	for _, id := range ids {
		assignment := r.assignments[id]
		if assignment.finalAcked || !assignment.started {
			continue
		}
		_ = assignment.pending.Merge(assignment.prepared.Drain())
		if assignment.inflight == nil && (!assignment.pending.Empty() || assignment.finalReady) {
			assignment.inflight = &metricEnvelope{sequence: assignment.lastAck + 1, final: assignment.finalReady, payload: assignment.pending}
			assignment.pending = model.MetricPayload{}
		}
		if assignment.inflight == nil || assignment.inflight.sent {
			continue
		}
		data, err := json.Marshal(assignment.inflight.payload)
		if err != nil {
			r.config.Logger.Error("encode metrics", "assignment", id, "error", err)
			continue
		}
		assignment.inflight.sent = true
		batch := &protocol.MetricBatch{RunId: assignment.assignment.RunID, AssignmentId: id, Sequence: assignment.inflight.sequence, Final: assignment.inflight.final, MetricsJson: data}
		result = append(result, &protocol.ConnectRequest{Payload: &protocol.ConnectRequest_MetricBatch{MetricBatch: batch}})
	}
	return result
}

func (r *Runner) ack(ack *protocol.MetricAck) {
	r.mu.Lock()
	defer r.mu.Unlock()
	assignment := r.assignments[ack.AssignmentId]
	if assignment == nil || assignment.inflight == nil || assignment.inflight.sequence != ack.Sequence {
		return
	}
	if !ack.Accepted {
		r.config.Logger.Warn("controller rejected metric batch", "assignment", ack.AssignmentId, "sequence", ack.Sequence, "error", ack.Error)
		assignment.finalAcked = true
		assignment.inflight = nil
		assignment.pending = model.MetricPayload{}
		return
	}
	assignment.lastAck = ack.Sequence
	if assignment.inflight.final {
		assignment.finalAcked = true
	}
	assignment.inflight = nil
}

func (r *Runner) stop(id string) {
	r.mu.Lock()
	assignment := r.assignments[id]
	r.mu.Unlock()
	if assignment != nil {
		assignment.prepared.Stop()
	}
}

func (r *Runner) stopAll() {
	r.mu.Lock()
	assignments := make([]*activeAssignment, 0, len(r.assignments))
	for _, assignment := range r.assignments {
		assignments = append(assignments, assignment)
	}
	r.mu.Unlock()
	for _, assignment := range assignments {
		assignment.prepared.Stop()
	}
}

func randomID() string {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(value[:])
}
