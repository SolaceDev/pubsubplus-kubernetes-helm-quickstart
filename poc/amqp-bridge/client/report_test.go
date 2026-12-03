package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestExitCodeNonZeroOnMismatch(t *testing.T) {
	up := Outcome{OK: true, Detail: "x"}
	ok := []Row{{ID: "a", Rabbit: up, Bridge: up, Verdict: "match"}, {ID: "b", Rabbit: up, Verdict: "expected deviation DEV-001"}}
	if got := ExitCode(ok); got != 0 {
		t.Fatalf("ExitCode(no mismatch) = %d, want 0", got)
	}
	bad := append(ok, Row{ID: "c", Rabbit: up, Verdict: "MISMATCH"})
	if got := ExitCode(bad); got != 1 {
		t.Fatalf("ExitCode(mismatch) = %d, want 1", got)
	}
}

func TestPrintTableColumns(t *testing.T) {
	var buf bytes.Buffer
	PrintTable(&buf, []Row{{
		ID:      "publish.confirms",
		Rabbit:  Outcome{OK: true, Detail: "acks:3"},
		Bridge:  Outcome{OK: false, Detail: "timeout"},
		Verdict: "MISMATCH",
	}})
	lines := strings.Split(strings.TrimRight(buf.String(), "\n"), "\n")
	if len(lines) < 3 {
		t.Fatalf("want header, separator and a row, got:\n%s", buf.String())
	}
	header := strings.Join(strings.Fields(lines[0]), " ")
	if header != "scenario | rabbitmq | bridge | verdict" {
		t.Fatalf("header = %q", header)
	}
	row := lines[2]
	for _, want := range []string{"publish.confirms", "ok acks:3", "FAIL timeout", "MISMATCH"} {
		if !strings.Contains(row, want) {
			t.Errorf("row %q missing %q", row, want)
		}
	}
}

func TestSummaryCountsBothFailed(t *testing.T) {
	fail := Outcome{OK: false, Detail: "setup: 541 INTERNAL_ERROR"}
	rows := []Row{
		{ID: "a", Rabbit: fail, Bridge: fail, Verdict: "match"},
		{ID: "b", Rabbit: Outcome{OK: true}, Bridge: Outcome{OK: true}, Verdict: "match"},
		{ID: "c", Rabbit: Outcome{OK: true}, Bridge: fail, Verdict: "MISMATCH"},
	}
	want := "3 scenarios: 2 match, 0 expected deviation, 1 MISMATCH (1 failed on both targets)"
	if got := summary(rows); got != want {
		t.Fatalf("summary = %q, want %q", got, want)
	}
}

func TestExitCodeNonZeroWhenRabbitFails(t *testing.T) {
	down := Outcome{OK: false, Detail: "connect: error"}
	rows := []Row{{ID: "a", Rabbit: down, Bridge: down, Verdict: "match"}}
	if got := ExitCode(rows); got != 1 {
		t.Fatalf("ExitCode(rabbit failed, both match) = %d, want 1", got)
	}
}
