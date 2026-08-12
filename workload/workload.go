// Package workload defines custom load-generating code and its registry.
package workload

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/clnv/tengen/metrics"
)

type Ref struct {
	Name    string          `json:"name"`
	Version string          `json:"version"`
	Config  json.RawMessage `json:"config"`
}

type AgentInfo struct {
	ID     string            `json:"id"`
	Labels map[string]string `json:"labels,omitempty"`
}

type VUInfo struct {
	ID uint64 `json:"id"`
}

type Status string

const (
	Success Status = "success"
	Failure Status = "failure"
)

type Outcome struct {
	Status Status `json:"status"`
	Class  string `json:"class,omitempty"`
}

func OK() Outcome { return Outcome{Status: Success} }

func Failed(class string) Outcome { return Outcome{Status: Failure, Class: class} }

type VU interface {
	Run(context.Context, *metrics.Recorder) Outcome
	Close(context.Context) error
}

type Instance interface {
	NewVU(context.Context, VUInfo) (VU, error)
	Close(context.Context) error
}

type Registration[C any] struct {
	Name     string
	Version  string
	Validate func(C) error
	Build    func(context.Context, C, AgentInfo) (Instance, error)
}

type erasedRegistration struct {
	version string
	decode  func([]byte) (any, error)
	build   func(context.Context, any, AgentInfo) (Instance, error)
}

type Registry struct {
	mu      sync.RWMutex
	entries map[string]erasedRegistration
}

func NewRegistry() *Registry { return &Registry{entries: make(map[string]erasedRegistration)} }

func Register[C any](registry *Registry, registration Registration[C]) error {
	if registry == nil {
		return errors.New("workload: nil registry")
	}
	if registration.Name == "" || registration.Version == "" || registration.Build == nil {
		return errors.New("workload: name, version, and build are required")
	}
	erased := erasedRegistration{
		version: registration.Version,
		decode: func(data []byte) (any, error) {
			var config C
			decoder := json.NewDecoder(bytes.NewReader(data))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&config); err != nil {
				return nil, fmt.Errorf("decode %s config: %w", registration.Name, err)
			}
			var trailing any
			if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
				if err == nil {
					err = errors.New("trailing JSON value")
				}
				return nil, fmt.Errorf("decode %s config: %w", registration.Name, err)
			}
			if registration.Validate != nil {
				if err := registration.Validate(config); err != nil {
					return nil, fmt.Errorf("validate %s config: %w", registration.Name, err)
				}
			}
			return config, nil
		},
		build: func(ctx context.Context, value any, info AgentInfo) (Instance, error) {
			return registration.Build(ctx, value.(C), info)
		},
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if _, exists := registry.entries[registration.Name]; exists {
		return fmt.Errorf("workload: %q is already registered", registration.Name)
	}
	registry.entries[registration.Name] = erased
	return nil
}

func Reference[C any](registry *Registry, name string, config C) (Ref, error) {
	registry.mu.RLock()
	entry, ok := registry.entries[name]
	registry.mu.RUnlock()
	if !ok {
		return Ref{}, fmt.Errorf("workload: %q is not registered", name)
	}
	data, err := json.Marshal(config)
	if err != nil {
		return Ref{}, fmt.Errorf("encode %s config: %w", name, err)
	}
	if _, err := entry.decode(data); err != nil {
		return Ref{}, err
	}
	return Ref{Name: name, Version: entry.version, Config: data}, nil
}

func (r *Registry) Build(ctx context.Context, ref Ref, info AgentInfo) (Instance, error) {
	r.mu.RLock()
	entry, ok := r.entries[ref.Name]
	r.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("workload: %q is not registered", ref.Name)
	}
	if entry.version != ref.Version {
		return nil, fmt.Errorf("workload: %q version mismatch: have %q, need %q", ref.Name, entry.version, ref.Version)
	}
	config, err := entry.decode(ref.Config)
	if err != nil {
		return nil, err
	}
	return entry.build(ctx, config, info)
}

func (r *Registry) Manifest() map[string]string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	result := make(map[string]string, len(r.entries))
	for name, entry := range r.entries {
		result[name] = entry.version
	}
	return result
}
