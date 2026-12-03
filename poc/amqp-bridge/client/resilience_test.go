package main

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestLostEmptyWhenAllReceived(t *testing.T) {
	r := ResilienceResult{
		Confirmed: map[uint64]int{1: 1, 2: 1, 3: 1},
		Received:  map[uint64]int{1: 1, 2: 1, 3: 1},
	}
	if got := r.Lost(); len(got) != 0 {
		t.Fatalf("Lost = %v, want none", got)
	}
}

func TestLostListsMissingConfirmed(t *testing.T) {
	r := ResilienceResult{
		Confirmed: map[uint64]int{5: 1, 1: 1, 3: 1, 2: 1},
		Received:  map[uint64]int{1: 1, 2: 1},
	}
	if got, want := r.Lost(), []uint64{3, 5}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Lost = %v, want %v (sorted)", got, want)
	}
}

func TestDuplicatesOfConfirmedAreNotLoss(t *testing.T) {
	r := ResilienceResult{
		Confirmed: map[uint64]int{1: 1, 2: 1},
		// 1 arrived three times, 2 twice, and 9 was never confirmed but arrived.
		Received: map[uint64]int{1: 3, 2: 2, 9: 1},
	}
	if got := r.Lost(); len(got) != 0 {
		t.Fatalf("Lost = %v, want none: duplicates and unconfirmed arrivals are not loss", got)
	}
	if got := r.Duplicates(); got != 3 {
		t.Fatalf("Duplicates = %d, want 3 (2 extra of seq 1, 1 extra of seq 2)", got)
	}
}

func TestUnconfirmedMissingIsNotLoss(t *testing.T) {
	// 4 was published but never confirmed and never arrived: allowed.
	r := ResilienceResult{Confirmed: map[uint64]int{1: 1}, Received: map[uint64]int{1: 1}}
	if got := r.Lost(); len(got) != 0 {
		t.Fatalf("Lost = %v, want none", got)
	}
}

func TestSummaryLine(t *testing.T) {
	r := ResilienceResult{
		Published: 10, Reconnects: 2,
		Attempts:  map[uint64]int{1: 2},
		Confirmed: map[uint64]int{1: 1, 2: 1, 3: 1},
		Received:  map[uint64]int{1: 2, 2: 1},
	}
	want := "published 10, confirmed 3, received 3 (distinct 2), duplicates 1, bad-duplicates 0, lost 1, reconnects 2"
	if got := r.Summary(); got != want {
		t.Fatalf("Summary =\n%q\nwant\n%q", got, want)
	}
}

func TestPrintResilienceListsFirst20Lost(t *testing.T) {
	r := ResilienceResult{Confirmed: map[uint64]int{}, Received: map[uint64]int{}}
	for i := uint64(1); i <= 30; i++ {
		r.Confirmed[i] = 1
	}
	var out bytes.Buffer
	if code := printResilience(&out, "q1", r); code != 1 {
		t.Fatalf("exit = %d, want 1 when lost > 0", code)
	}
	s := out.String()
	if !strings.Contains(s, "lost 30") || !strings.Contains(s, "first 20 lost: 1 2 3") || !strings.Contains(s, " 20\n") {
		t.Fatalf("output:\n%s", s)
	}
	if strings.Contains(s, " 21") {
		t.Fatalf("lists more than 20:\n%s", s)
	}
	if !strings.Contains(s, "q1") {
		t.Fatalf("output does not name the kept queue:\n%s", s)
	}
}

func TestPrintResilienceExitZeroWhenNothingLost(t *testing.T) {
	r := ResilienceResult{Confirmed: map[uint64]int{1: 1}, Received: map[uint64]int{1: 1}}
	var out bytes.Buffer
	if code := printResilience(&out, "q1", r); code != 0 {
		t.Fatalf("exit = %d, want 0", code)
	}
}

func TestPrintResilienceFailsWhenNothingConfirmed(t *testing.T) {
	var out bytes.Buffer
	if code := printResilience(&out, "q1", ResilienceResult{}); code != 1 {
		t.Fatalf("exit = %d, want 1: a run that confirmed nothing proves nothing", code)
	}
}

func TestStateNackedAndUnsettledAreRepublishedWithSameSeq(t *testing.T) {
	s := newResState()
	var seqs []uint64
	for i := 0; i < 3; i++ {
		seq, ok := s.take(true)
		if !ok {
			t.Fatal("take(true) returned nothing")
		}
		seqs = append(seqs, seq)
	}
	if !reflect.DeepEqual(seqs, []uint64{1, 2, 3}) {
		t.Fatalf("seqs = %v", seqs)
	}
	s.settle(1, true)
	s.settle(2, false) // nack
	s.settle(3, false) // channel closed before the confirm
	if got := s.confirmedCount(); got != 1 {
		t.Fatalf("confirmed = %d, want 1: only an explicit ack counts", got)
	}
	a, _ := s.take(false) // no new messages allowed: retries only
	b, _ := s.take(false)
	if a != 2 || b != 3 {
		t.Fatalf("retries = %d, %d; want 2, 3 with the same sequence numbers", a, b)
	}
	if _, ok := s.take(false); ok {
		t.Fatal("nothing left to retry, take(false) must report none")
	}
	n, _ := s.take(true)
	if n != 4 {
		t.Fatalf("next new seq = %d, want 4", n)
	}
	s.settle(2, true)
	if got := s.result().Confirmed; got[1] != 1 || got[2] != 1 || len(got) != 2 {
		t.Fatalf("Confirmed = %v", got)
	}
}

func TestStateSeqRoundTripsThroughBody(t *testing.T) {
	for _, n := range []uint64{1, 42, 1 << 40} {
		got, err := parseSeq([]byte(seqBody(n)))
		if err != nil || got != n {
			t.Fatalf("parseSeq(seqBody(%d)) = %d, %v", n, got, err)
		}
	}
	if _, err := parseSeq([]byte("junk")); err == nil {
		t.Fatal("parseSeq accepted junk")
	}
}

func TestBadDuplicatesAllowedWhenRepublishedOrRedelivered(t *testing.T) {
	r := ResilienceResult{
		Confirmed:   map[uint64]int{1: 1, 2: 1, 3: 1},
		Received:    map[uint64]int{1: 2, 2: 2, 3: 1},
		Attempts:    map[uint64]int{1: 2, 2: 1, 3: 1}, // 1 was published twice
		Redelivered: map[uint64]bool{2: true},         // a copy of 2 arrived redelivered
	}
	if got := r.BadDuplicates(); len(got) != 0 {
		t.Fatalf("BadDuplicates = %v, want none", got)
	}
}

func TestBadDuplicatesDetectsUnexplainedDuplicate(t *testing.T) {
	r := ResilienceResult{
		Confirmed: map[uint64]int{1: 1, 2: 1},
		Received:  map[uint64]int{1: 2, 2: 1},
		Attempts:  map[uint64]int{1: 1, 2: 1}, // published once, delivered twice, not redelivered
	}
	if got, want := r.BadDuplicates(), []uint64{1}; !reflect.DeepEqual(got, want) {
		t.Fatalf("BadDuplicates = %v, want %v", got, want)
	}
	var out bytes.Buffer
	if code := printResilience(&out, "q1", r); code != 1 {
		t.Fatalf("exit = %d, want 1 when bad-duplicates > 0 even with lost 0\n%s", code, out.String())
	}
	if !strings.Contains(out.String(), "bad-duplicates 1") {
		t.Fatalf("summary lacks bad-duplicates:\n%s", out.String())
	}
}

func TestStateCountsAttemptsPerSeq(t *testing.T) {
	s := newResState()
	seq, _ := s.take(true)
	s.settle(seq, false)
	s.take(false)
	if got := s.result().Attempts[seq]; got != 2 {
		t.Fatalf("attempts = %d, want 2", got)
	}
}

// A publisher that nacks at once refills the retry list as fast as the loop
// drains it. Each tick must still publish a bounded number, and the loop must
// finish at the deadline.
func TestPublishTickNackStormIsBoundedAndEndsAtDeadline(t *testing.T) {
	st := newResState()
	calls := 0
	publish := func(seq uint64) bool { calls++; st.settle(seq, false); return true }
	start := time.Unix(1000, 0)
	end := start.Add(10 * time.Second)
	hardEnd := end.Add(publishGrace)
	step := 20 * time.Millisecond // rate 50/s
	finished := false
	ticks := 0
	for now := start; ticks < 100000; now = now.Add(step) {
		ticks++
		before := calls
		fin, alive := publishTick(st, publish, now, end, hardEnd)
		if !alive {
			t.Fatal("publisher reported dead")
		}
		if per := calls - before; per > retryBatch+1 {
			t.Fatalf("tick published %d, want at most %d", per, retryBatch+1)
		}
		if fin {
			finished = true
			break
		}
	}
	if !finished {
		t.Fatal("loop never finished")
	}
	if at := start.Add(time.Duration(ticks-1) * step); at.After(hardEnd.Add(step)) {
		t.Fatalf("finished at %v, after the hard end %v", at, hardEnd)
	}
}

func TestPublishTickRespectsInflightCap(t *testing.T) {
	st := newResState()
	calls := 0
	publish := func(seq uint64) bool { calls++; return true } // never settles
	now := time.Unix(1000, 0)
	for i := 0; i < maxInflight*3; i++ {
		publishTick(st, publish, now, now.Add(time.Hour), now.Add(2*time.Hour))
	}
	if calls != maxInflight {
		t.Fatalf("published %d with nothing confirmed, want the cap %d", calls, maxInflight)
	}
}
