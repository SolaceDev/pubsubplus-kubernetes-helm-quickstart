package main

import "testing"

func TestVerdictMatch(t *testing.T) {
	o := Outcome{OK: true, Detail: "bodies:a,b,c"}
	if got := Verdict(o, o, ""); got != "match" {
		t.Fatalf("Verdict = %q, want match", got)
	}
}

func TestVerdictExpectedDeviation(t *testing.T) {
	r := Outcome{OK: true, Detail: "bodies:a,b"}
	b := Outcome{OK: true, Detail: "bodies:b,a"}
	if got := Verdict(r, b, "DEV-001"); got != "expected deviation DEV-001" {
		t.Fatalf("Verdict = %q, want expected deviation DEV-001", got)
	}
}

func TestVerdictMismatch(t *testing.T) {
	r := Outcome{OK: true, Detail: "returned:312"}
	b := Outcome{OK: true, Detail: "returned:none"}
	if got := Verdict(r, b, ""); got != "MISMATCH" {
		t.Fatalf("Verdict = %q, want MISMATCH", got)
	}
}

func TestVerdictOKDiffersIsMismatch(t *testing.T) {
	r := Outcome{OK: true, Detail: "x"}
	b := Outcome{OK: false, Detail: "x"}
	if got := Verdict(r, b, ""); got != "MISMATCH" {
		t.Fatalf("Verdict = %q, want MISMATCH", got)
	}
}

func TestVerdictBothFailSameDetail(t *testing.T) {
	o := Outcome{OK: false, Detail: "406 PRECONDITION_FAILED"}
	if got := Verdict(o, o, ""); got != "match" {
		t.Fatalf("Verdict = %q, want match", got)
	}
}

// Every deviation names a real scenario, so a renamed scenario can't leave a
// stale entry behind.
func TestExpectedDeviationsNameRealScenarios(t *testing.T) {
	ids := map[string]bool{}
	for _, s := range allScenarios() {
		ids[s.ID] = true
	}
	for id, dev := range ExpectedDeviations {
		if !ids[id] {
			t.Errorf("ExpectedDeviations[%q] = %q names no scenario", id, dev)
		}
	}
}

// The GKE run showed the bridge confirming and storing a third message on a
// queue with x-max-length 2 and reject-publish: DEV-005.
func TestExpectedDeviationMaxLenRejectPublish(t *testing.T) {
	if got := ExpectedDeviations["maxlen.reject-publish"]; got != "DEV-005" {
		t.Fatalf("ExpectedDeviations[maxlen.reject-publish] = %q, want DEV-005", got)
	}
}
