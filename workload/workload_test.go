package workload

import (
	"context"
	"errors"
	"testing"
)

type config struct {
	Value int `json:"value"`
}

type instance struct{}

func (instance) NewVU(context.Context, VUInfo) (VU, error) { return nil, errors.New("unused") }
func (instance) Close(context.Context) error               { return nil }

func TestTypedRegistry(t *testing.T) {
	registry := NewRegistry()
	err := Register(registry, Registration[config]{
		Name: "test", Version: "v1",
		Validate: func(c config) error {
			if c.Value < 1 {
				return errors.New("value must be positive")
			}
			return nil
		},
		Build: func(context.Context, config, AgentInfo) (Instance, error) { return instance{}, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := Reference(registry, "test", config{Value: 2})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := registry.Build(context.Background(), ref, AgentInfo{}); err != nil {
		t.Fatal(err)
	}
	ref.Version = "v2"
	if _, err := registry.Build(context.Background(), ref, AgentInfo{}); err == nil {
		t.Fatal("expected version mismatch")
	}
}

func FuzzStrictConfigDecode(f *testing.F) {
	f.Add([]byte(`{"value":1}`))
	f.Add([]byte(`{"unknown":true}`))
	registry := NewRegistry()
	if err := Register(registry, Registration[config]{
		Name: "fuzz", Version: "v1",
		Build: func(context.Context, config, AgentInfo) (Instance, error) { return instance{}, nil },
	}); err != nil {
		f.Fatal(err)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = registry.Build(context.Background(), Ref{Name: "fuzz", Version: "v1", Config: data}, AgentInfo{})
	})
}
