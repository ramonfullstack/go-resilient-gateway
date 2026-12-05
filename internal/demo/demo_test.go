package demo

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestRetriesScenarioIsDeterministicPerSeed(t *testing.T) {
	a, err := Run(Params{Scenario: Retries, FailRate: 0.5, Requests: 10, Seed: 7})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := Run(Params{Scenario: Retries, FailRate: 0.5, Requests: 10, Seed: 7})
	if !reflect.DeepEqual(a.Events, b.Events) {
		t.Fatal("same seed produced different timelines")
	}
	if a.Summary.Retries == 0 {
		t.Fatal("a 50% failure rate produced no retries")
	}
	for _, e := range a.Events {
		if e.Attempts != len(e.Upstream) && e.Circuit == "closed" {
			t.Fatalf("event %d: %d attempts but %d upstream calls with a closed circuit", e.N, e.Attempts, len(e.Upstream))
		}
	}
}

func TestZeroFailRateNeverRetries(t *testing.T) {
	r, _ := Run(Params{Scenario: Retries, FailRate: 0, Requests: 5})
	if r.Summary.Retries != 0 || r.Summary.Succeeded != 5 {
		t.Fatalf("summary = %+v", r.Summary)
	}
}

func TestBreakerScenarioOpensProbesAndRecovers(t *testing.T) {
	r, err := Run(Params{Scenario: Breaker})
	if err != nil {
		t.Fatal(err)
	}
	var path []string
	for _, tr := range r.Transitions {
		path = append(path, tr.To)
	}
	got := strings.Join(path, ",")
	if !strings.HasPrefix(got, "open,half_open") || !strings.HasSuffix(got, "closed") {
		t.Fatalf("transitions = %s, want open, half_open, ... closed", got)
	}
	if r.Summary.FastFailures == 0 {
		t.Fatal("no request failed fast while the circuit was open")
	}
	if !r.Summary.FinalCircuitUp {
		t.Fatal("circuit did not end closed after the outage")
	}
}

func TestIdempotencyScenarioCreatesEachOrderOnce(t *testing.T) {
	r, err := Run(Params{Scenario: Idempotency})
	if err != nil {
		t.Fatal(err)
	}
	statuses := []int{}
	for _, e := range r.Events {
		statuses = append(statuses, e.Status)
	}
	// A: retried then created; A again: replayed; A with other body: 422;
	// no key: 503 not retried; B: created; B again: replayed.
	want := []int{201, 201, 422, 503, 201, 201}
	if !reflect.DeepEqual(statuses, want) {
		t.Fatalf("statuses = %v, want %v", statuses, want)
	}
	if r.Events[0].Attempts != 2 || !r.Events[1].Replayed || !r.Events[5].Replayed || r.Events[3].Attempts != 1 {
		t.Fatalf("events = %+v", r.Events)
	}
	if r.Summary.OrdersCreated != 2 {
		t.Fatalf("orders created = %d, want 2", r.Summary.OrdersCreated)
	}
	if !strings.Contains(r.Metrics, "gateway_idempotent_replays_total 2\n") {
		t.Fatalf("metrics:\n%s", r.Metrics)
	}
}

func TestParamsAreClamped(t *testing.T) {
	r, _ := Run(Params{Scenario: Retries, FailRate: 5, Requests: 1000})
	if r.Params.FailRate != 0.9 || len(r.Events) != 30 {
		t.Fatalf("params = %+v, events = %d", r.Params, len(r.Events))
	}
}

func TestUnknownScenario(t *testing.T) {
	if _, err := Run(Params{Scenario: "chaos"}); !errors.Is(err, ErrUnknownScenario) {
		t.Fatalf("err = %v", err)
	}
}
