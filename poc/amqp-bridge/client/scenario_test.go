package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestErrDetailNormalisesAMQPError(t *testing.T) {
	err := &amqp.Error{Code: 406, Reason: "PRECONDITION_FAILED - inequivalent arg 'durable' for queue 'x-amq.gen-123'"}
	if got := errDetail(err); got != "406 PRECONDITION_FAILED" {
		t.Fatalf("errDetail = %q", got)
	}
	wrapped := fmt.Errorf("declare: %w", &amqp.Error{Code: 404, Reason: "NOT_FOUND - no queue"})
	if got := errDetail(wrapped); got != "404 NOT_FOUND" {
		t.Fatalf("errDetail(wrapped) = %q", got)
	}
}

func TestErrDetailHandshakeAndTimeout(t *testing.T) {
	cases := map[error]string{
		amqp.ErrCredentials:      "403 ACCESS_REFUSED",
		amqp.ErrVhost:            "530 NOT_ALLOWED",
		context.DeadlineExceeded: "timeout",
		nil:                      "",
		&amqp.Error{Code: 999}:   "999",
		errors.New("dial tcp 10.0.0.1:5672: i/o timeout at 12:00:01"): "error",
	}
	for err, want := range cases {
		if got := errDetail(err); got != want {
			t.Errorf("errDetail(%v) = %q, want %q", err, got, want)
		}
	}
}

func TestAMQPURLEscapesAndHidesPassword(t *testing.T) {
	u := amqpURL("app", "p@ss/w:rd", "bridge.svc:5672")
	if !strings.HasPrefix(u, "amqp://app:") || !strings.HasSuffix(u, "@bridge.svc:5672/") {
		t.Fatalf("amqpURL = %q", u)
	}
	if strings.Contains(u, "p@ss/w:rd") {
		t.Fatalf("password not escaped: %q", u)
	}
	if r := redactURL(u); strings.Contains(r, "p%40ss") || strings.Contains(r, "p@ss") {
		t.Fatalf("redactURL leaks password: %q", r)
	}
}

func TestResourceNameIsPerTargetAndRun(t *testing.T) {
	old := runID
	runID = "abc123"
	defer func() { runID = old }()
	if got := name(Target{Name: "bridge"}, "q1"); got != "poc-q1-bridge-abc123" {
		t.Fatalf("name = %q", got)
	}
}

func TestRunScenarioTimeout(t *testing.T) {
	sc := Scenario{ID: "hang", Timeout: 50 * time.Millisecond, Run: func(ctx context.Context, _ Target) Outcome {
		time.Sleep(time.Second)
		return Outcome{OK: true, Detail: "late"}
	}}
	if got := runScenario(sc, Target{}, time.Second); got != (Outcome{OK: false, Detail: "timeout"}) {
		t.Fatalf("runScenario = %+v", got)
	}
}

func TestRunScenarioRecoversPanic(t *testing.T) {
	sc := Scenario{ID: "boom", Run: func(context.Context, Target) Outcome { panic("x") }}
	if got := runScenario(sc, Target{}, time.Second); got != (Outcome{OK: false, Detail: "panic"}) {
		t.Fatalf("runScenario = %+v", got)
	}
}

func TestSelectScenarios(t *testing.T) {
	all := []Scenario{{ID: "connect.auth-ok"}, {ID: "mgmt.queue-depth"}, {ID: "mgmt.auth-bad"}}
	got, err := selectScenarios(all, "^mgmt\\.")
	if err != nil || len(got) != 2 || got[0].ID != "mgmt.queue-depth" {
		t.Fatalf("selectScenarios = %v, %v", got, err)
	}
	if _, err := selectScenarios(all, "("); err == nil {
		t.Fatal("want error for bad regex")
	}
}

func TestScenarioIDsUnique(t *testing.T) {
	seen := map[string]bool{}
	for _, s := range allScenarios() {
		if s.ID == "" || s.Run == nil {
			t.Fatalf("incomplete scenario %+v", s)
		}
		if seen[s.ID] {
			t.Fatalf("duplicate scenario ID %s", s.ID)
		}
		seen[s.ID] = true
	}
}

func TestRefusalNeedsAMQPReply(t *testing.T) {
	if got := refusal(Target{}, errors.New("dial tcp: connection refused")); got.OK {
		t.Fatalf("network error reported as refusal: %+v", got)
	}
	if got := refusal(Target{}, amqp.ErrCredentials); got != (Outcome{OK: true, Detail: "refused 403 ACCESS_REFUSED"}) {
		t.Fatalf("refusal = %+v", got)
	}
}

// The bridge answers declare-ok counts from a statistics sample taken every
// 5 s by default (DEV-010), so a count check must wait past two samples.
func TestCountSettleCoversBridgeStatistics(t *testing.T) {
	if countSettle < 2*bridgeStatsInterval {
		t.Fatalf("countSettle = %v, want at least %v", countSettle, 2*bridgeStatsInterval)
	}
}

// A count check that waits for a value must wait countSettle (DEV-010): on
// GKE consume.cancel read the bridge's stale count within a 3 s wait. Only
// the -1 snapshots ("whatever it reads now") may use a shorter wait.
func TestDepthWaitsUseCountSettle(t *testing.T) {
	files, err := filepath.Glob("scenarios_*.go")
	if err != nil {
		t.Fatal(err)
	}
	re := regexp.MustCompile(`depth\(ctx, conn, [^,]+, (-?\d+), ([^)]+)\)`)
	for _, f := range files {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range re.FindAllStringSubmatch(string(src), -1) {
			if m[1] != "-1" && m[2] != "countSettle" {
				t.Errorf("%s: %s waits %s, want countSettle", f, m[0], m[2])
			}
		}
	}
}
