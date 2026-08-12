// Package controller implements Tengen's durable gRPC control plane.
package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/clnv/tengen"
	"github.com/clnv/tengen/internal/model"
	"github.com/clnv/tengen/internal/placement"
	protocol "github.com/clnv/tengen/internal/protocol/tengenv1"
	"github.com/clnv/tengen/internal/store"
	"github.com/clnv/tengen/metrics"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const ProtocolVersion = 1
const maxMessageSize = 32 << 20

type Config struct {
	StateDir       string
	StartLead      time.Duration
	PrepareTimeout time.Duration
	MaxClockSkew   time.Duration
	Logger         *slog.Logger
}

func (c Config) withDefaults() Config {
	if c.StateDir == "" {
		c.StateDir = ".tengen"
	}
	if c.StartLead <= 0 {
		c.StartLead = tengen.DefaultStartLead
	}
	if c.PrepareTimeout <= 0 {
		c.PrepareTimeout = 15 * time.Second
	}
	if c.MaxClockSkew <= 0 {
		c.MaxClockSkew = 100 * time.Millisecond
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

type Server struct {
	protocol.UnimplementedControlPlaneServiceServer
	config Config
	store  *store.Store

	agentsMu sync.RWMutex
	agents   map[string]*connectedAgent
	waits    sync.Map
	monitors sync.Map

	grpcMu sync.Mutex
	grpc   *grpc.Server
}

type connectedAgent struct {
	id        string
	sessionID string
	labels    map[string]string
	capacity  tengen.Capacity
	workloads map[string]string
	stream    grpc.BidiStreamingServer[protocol.ConnectRequest, protocol.ConnectResponse]
	sendMu    sync.Mutex
	lastSeen  atomic.Int64
}

func (a *connectedAgent) send(message *protocol.ConnectResponse) error {
	a.sendMu.Lock()
	defer a.sendMu.Unlock()
	return a.stream.Send(message)
}

func New(ctx context.Context, config Config) (*Server, error) {
	config = config.withDefaults()
	state, err := store.Open(ctx, filepath.Join(config.StateDir, "tengen.db"))
	if err != nil {
		return nil, err
	}
	return &Server{config: config, store: state, agents: make(map[string]*connectedAgent)}, nil
}

func (s *Server) Close() error {
	s.grpcMu.Lock()
	if s.grpc != nil {
		s.grpc.Stop()
	}
	s.grpcMu.Unlock()
	return s.store.Close()
}

// AgentCount returns the number of currently connected agent processes.
func (s *Server) AgentCount() int {
	s.agentsMu.RLock()
	defer s.agentsMu.RUnlock()
	return len(s.agents)
}

func (s *Server) Serve(ctx context.Context, listener net.Listener) error {
	server := grpc.NewServer(grpc.MaxRecvMsgSize(maxMessageSize), grpc.MaxSendMsgSize(maxMessageSize))
	protocol.RegisterControlPlaneServiceServer(server, s)
	s.grpcMu.Lock()
	s.grpc = server
	s.grpcMu.Unlock()
	s.recoverRuns(ctx)
	stopped := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			server.Stop()
		case <-stopped:
		}
	}()
	err := server.Serve(listener)
	close(stopped)
	if errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}
	return err
}

func (s *Server) Connect(stream grpc.BidiStreamingServer[protocol.ConnectRequest, protocol.ConnectResponse]) error {
	request, err := stream.Recv()
	if err != nil {
		return err
	}
	hello := request.GetHello()
	if hello == nil {
		return status.Error(codes.InvalidArgument, "first agent message must be hello")
	}
	received := time.Now()
	helloReply := &protocol.ControllerHello{ReceivedAtUnixNano: received.UnixNano(), ProtocolVersion: ProtocolVersion}
	if hello.ProtocolVersion != ProtocolVersion {
		helloReply.Error = fmt.Sprintf("protocol version %d is required", ProtocolVersion)
	}
	skew := received.Sub(time.Unix(0, hello.SentAtUnixNano))
	if skew < 0 {
		skew = -skew
	}
	if skew > s.config.MaxClockSkew {
		helloReply.Error = fmt.Sprintf("estimated clock skew %s exceeds %s", skew, s.config.MaxClockSkew)
	}
	if hello.AgentId != "" && hello.SessionId != "" {
		s.agentsMu.RLock()
		existing := s.agents[hello.AgentId]
		s.agentsMu.RUnlock()
		if existing != nil && existing.sessionID != hello.SessionId {
			helloReply.Error = fmt.Sprintf("agent ID %q is already connected by another process session", hello.AgentId)
		}
	}
	helloReply.SentAtUnixNano = time.Now().UnixNano()
	if err := stream.Send(&protocol.ConnectResponse{Payload: &protocol.ConnectResponse_Hello{Hello: helloReply}}); err != nil {
		return err
	}
	if helloReply.Error != "" {
		return status.Error(codes.FailedPrecondition, helloReply.Error)
	}
	if hello.AgentId == "" || hello.SessionId == "" {
		return status.Error(codes.InvalidArgument, "agent and session IDs are required")
	}
	agent := &connectedAgent{
		id: hello.AgentId, sessionID: hello.SessionId, labels: cloneMap(hello.Labels), workloads: cloneMap(hello.Workloads), stream: stream,
		capacity: tengen.Capacity{MaxVUs: hello.MaxVus, MaxInFlight: hello.MaxInFlight, RateWeight: hello.RateWeight},
	}
	if err := agent.capacity.Validate(); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	agent.lastSeen.Store(time.Now().UnixNano())
	s.agentsMu.Lock()
	previous := s.agents[agent.id]
	if previous != nil && previous.sessionID != agent.sessionID {
		s.agentsMu.Unlock()
		return status.Error(codes.AlreadyExists, "agent ID is already connected by another process session")
	}
	s.agents[agent.id] = agent
	s.agentsMu.Unlock()
	defer func() {
		s.agentsMu.Lock()
		if s.agents[agent.id] == agent {
			delete(s.agents, agent.id)
		}
		s.agentsMu.Unlock()
	}()
	s.config.Logger.Info("agent connected", "agent", agent.id, "session", agent.sessionID)
	s.resumeAgent(stream.Context(), agent)
	for {
		message, err := stream.Recv()
		if err != nil {
			return err
		}
		agent.lastSeen.Store(time.Now().UnixNano())
		switch payload := message.Payload.(type) {
		case *protocol.ConnectRequest_Heartbeat:
		case *protocol.ConnectRequest_PrepareResult:
			if channel, ok := s.waits.Load(payload.PrepareResult.AssignmentId); ok {
				select {
				case channel.(chan *protocol.PrepareResult) <- payload.PrepareResult:
				default:
				}
			}
		case *protocol.ConnectRequest_MetricBatch:
			s.handleMetricBatch(stream.Context(), agent, payload.MetricBatch)
		default:
			return status.Error(codes.InvalidArgument, "unsupported agent message")
		}
	}
}

func (s *Server) handleMetricBatch(ctx context.Context, agent *connectedAgent, batch *protocol.MetricBatch) {
	var payload model.MetricPayload
	var applyErr error
	if err := json.Unmarshal(batch.MetricsJson, &payload); err != nil {
		applyErr = fmt.Errorf("decode metric batch: %w", err)
	} else {
		assignments, err := s.store.Assignments(ctx, batch.RunId)
		if err != nil {
			applyErr = err
		} else {
			valid := false
			for _, assignment := range assignments {
				if assignment.ID == batch.AssignmentId && assignment.AgentID == agent.id && assignment.SessionID == agent.sessionID {
					valid = true
					break
				}
			}
			if !valid {
				applyErr = errors.New("assignment does not belong to agent session")
			} else {
				_, applyErr = s.store.ApplyBatch(ctx, batch.RunId, batch.AssignmentId, batch.Sequence, batch.Final, payload)
			}
		}
	}
	ack := &protocol.MetricAck{RunId: batch.RunId, AssignmentId: batch.AssignmentId, Sequence: batch.Sequence, Accepted: applyErr == nil}
	if applyErr != nil {
		ack.Error = applyErr.Error()
	}
	_ = agent.send(&protocol.ConnectResponse{Payload: &protocol.ConnectResponse_MetricAck{MetricAck: ack}})
}

func cloneMap(source map[string]string) map[string]string {
	result := make(map[string]string, len(source))
	for key, value := range source {
		result[key] = value
	}
	return result
}

func newID(prefix string) string {
	var bytes [16]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		panic(err)
	}
	return prefix + "_" + hex.EncodeToString(bytes[:])
}

func (s *Server) snapshotAgents() []placement.Agent {
	s.agentsMu.RLock()
	defer s.agentsMu.RUnlock()
	result := make([]placement.Agent, 0, len(s.agents))
	for _, agent := range s.agents {
		result = append(result, placement.Agent{ID: agent.id, SessionID: agent.sessionID, Labels: cloneMap(agent.labels), Capacity: agent.capacity, Workloads: cloneMap(agent.workloads), Connected: true})
	}
	return result
}

func (s *Server) connected(id, sessionID string) *connectedAgent {
	s.agentsMu.RLock()
	defer s.agentsMu.RUnlock()
	agent := s.agents[id]
	if agent == nil || agent.sessionID != sessionID {
		return nil
	}
	return agent
}

func (s *Server) resumeAgent(ctx context.Context, agent *connectedAgent) {
	runs, err := s.store.ListRuns(ctx, 1000)
	if err != nil {
		return
	}
	for _, run := range runs {
		assignments, err := s.store.Assignments(ctx, run.ID)
		if err != nil {
			continue
		}
		for _, assignment := range assignments {
			if assignment.AgentID != agent.id || assignment.SessionID != agent.sessionID {
				continue
			}
			if run.State == tengen.StateCanceled || run.State == tengen.StateFailed {
				_ = agent.send(&protocol.ConnectResponse{Payload: &protocol.ConnectResponse_Stop{Stop: &protocol.StopAssignment{RunId: run.ID, AssignmentId: assignment.ID, Reason: string(run.State)}}})
				continue
			}
			if run.State == tengen.StateScheduled || run.State == tengen.StateRunning || run.State == tengen.StateAwaitingResults {
				_ = agent.send(&protocol.ConnectResponse{Payload: &protocol.ConnectResponse_Commit{Commit: &protocol.CommitAssignment{RunId: run.ID, AssignmentId: assignment.ID, StartAtUnixNano: run.StartAt.UnixNano()}}})
			}
		}
	}
}

func marshal(value any) ([]byte, error) { return json.Marshal(value) }

func (s *Server) writeArtifact(summary tengen.Summary) error {
	directory := filepath.Join(s.config.StateDir, "results")
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return err
	}
	temporary, err := os.CreateTemp(directory, summary.ID+"-*.tmp")
	if err != nil {
		return err
	}
	temporaryName := temporary.Name()
	defer os.Remove(temporaryName)
	if _, err := temporary.Write(data); err != nil {
		temporary.Close()
		return err
	}
	if err := temporary.Sync(); err != nil {
		temporary.Close()
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	return os.Rename(temporaryName, filepath.Join(directory, summary.ID+".json"))
}

func sortedPhaseSummaries(phases map[int]metrics.Snapshot, phaseCount int) []tengen.PhaseSummary {
	indexes := make([]int, 0, max(len(phases), phaseCount))
	seen := make(map[int]struct{}, max(len(phases), phaseCount))
	for index := range phaseCount {
		indexes = append(indexes, index)
		seen[index] = struct{}{}
	}
	for index := range phases {
		if _, ok := seen[index]; !ok {
			indexes = append(indexes, index)
		}
	}
	sort.Ints(indexes)
	result := make([]tengen.PhaseSummary, 0, len(indexes))
	for _, index := range indexes {
		result = append(result, tengen.PhaseSummary{Index: index, Metrics: phases[index]})
	}
	return result
}
