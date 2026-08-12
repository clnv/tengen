package load

import (
	"testing"
	"time"
)

func TestModelValidationAndInterpolation(t *testing.T) {
	m := Model{Open: &OpenModel{MaxInFlight: 10, Stages: []RateStage{
		{Duration: 10 * time.Second, From: 0, To: 100},
		{Duration: 5 * time.Second, From: 100, To: 100},
	}}}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	if got, stage, ok := m.Open.RateAt(5 * time.Second); !ok || stage != 0 || got != 50 {
		t.Fatalf("RateAt = %v, %d, %v", got, stage, ok)
	}
	if got := m.Duration(); got != 15*time.Second {
		t.Fatalf("Duration = %v", got)
	}
	if got := m.Open.Expected(10 * time.Second); got != 500 {
		t.Fatalf("Expected = %v", got)
	}
}

func TestModelRejectsDiscontinuousStages(t *testing.T) {
	m := Model{Closed: &ClosedModel{Stages: []VUStage{
		{Duration: time.Second, From: 1, To: 5},
		{Duration: time.Second, From: 4, To: 5},
	}}}
	if err := m.Validate(); err == nil {
		t.Fatal("expected discontinuity error")
	}
}

func TestNamedRateHelpers(t *testing.T) {
	m := Open(100,
		WarmupRate("warm-up", 0, 50, time.Second),
		HoldRate("baseline", 50, 2*time.Second),
		RampRate("stress", 50, 100, time.Second),
		CooldownRate("cool-down", 100, 0, time.Second),
	)
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	if m.Open.Stages[0].EffectiveRole() != RoleWarmup || m.Open.Stages[1].EffectiveRole() != RoleMeasurement || m.Open.Stages[3].EffectiveRole() != RoleCooldown {
		t.Fatalf("unexpected roles: %+v", m.Open.Stages)
	}
	if got := m.Duration(); got != 5*time.Second {
		t.Fatalf("duration = %v", got)
	}
}

func TestNamedVUHelpers(t *testing.T) {
	m := Closed(
		WarmupVUs("warm-up", 0, 10, time.Second),
		HoldVUs("steady", 10, time.Second),
		RampVUs("stress", 10, 20, time.Second),
		CooldownVUs("cool-down", 20, 0, time.Second),
	)
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	if m.Closed.Stages[2].Name != "stress" || m.Closed.Stages[2].From != 10 || m.Closed.Stages[2].To != 20 {
		t.Fatalf("unexpected VU stage: %+v", m.Closed.Stages[2])
	}
}

func TestEveryStageHelperSetsMetadataAndTargets(t *testing.T) {
	duration := 7 * time.Second
	rateTests := []struct {
		name     string
		stage    RateStage
		role     StageRole
		from, to float64
	}{
		{"warm", WarmupRate("warm", 1, 2, duration), RoleWarmup, 1, 2},
		{"hold", HoldRate("hold", 2, duration), RoleMeasurement, 2, 2},
		{"ramp", RampRate("ramp", 2, 3, duration), RoleMeasurement, 2, 3},
		{"cool", CooldownRate("cool", 3, 0, duration), RoleCooldown, 3, 0},
	}
	for _, test := range rateTests {
		if test.stage.Name != test.name || test.stage.Role != test.role || test.stage.From != test.from || test.stage.To != test.to || test.stage.Duration != duration {
			t.Errorf("rate helper %s = %#v", test.name, test.stage)
		}
	}
	vuTests := []struct {
		name     string
		stage    VUStage
		role     StageRole
		from, to uint64
	}{
		{"warm", WarmupVUs("warm", 1, 2, duration), RoleWarmup, 1, 2},
		{"hold", HoldVUs("hold", 2, duration), RoleMeasurement, 2, 2},
		{"ramp", RampVUs("ramp", 2, 3, duration), RoleMeasurement, 2, 3},
		{"cool", CooldownVUs("cool", 3, 0, duration), RoleCooldown, 3, 0},
	}
	for _, test := range vuTests {
		if test.stage.Name != test.name || test.stage.Role != test.role || test.stage.From != test.from || test.stage.To != test.to || test.stage.Duration != duration {
			t.Errorf("VU helper %s = %#v", test.name, test.stage)
		}
	}
}

func TestRawStageDefaultsToMeasurement(t *testing.T) {
	stage := RateStage{Duration: time.Second, From: 1, To: 1}
	m := Model{Open: &OpenModel{MaxInFlight: 1, Stages: []RateStage{stage}}}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	if stage.EffectiveRole() != RoleMeasurement || stage.EffectiveName(0) != "stage-1" {
		t.Fatalf("raw stage was not normalized: %q %q", stage.EffectiveRole(), stage.EffectiveName(0))
	}
}

func TestStageMetadataValidation(t *testing.T) {
	tests := map[string]Model{
		"invalid role": Open(1, RateStage{Name: "bad", Role: "other", Duration: time.Second, From: 1, To: 1}),
		"duplicate name": Open(1,
			HoldRate("same", 1, time.Second),
			HoldRate("same", 1, time.Second),
		),
		"missing measurement": Open(1,
			WarmupRate("warm-up", 0, 1, time.Second),
			CooldownRate("cool-down", 1, 0, time.Second),
		),
	}
	for name, model := range tests {
		t.Run(name, func(t *testing.T) {
			if err := model.Validate(); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}
