package main

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Resilience mode: publish sequence-numbered persistent messages with
// publisher confirms while someone deletes pods, then drain the queue and
// check that every confirmed message arrived. The pass rule (spec 5.6): every
// confirmed message is received at least once; duplicates are allowed, and a
// message that was never confirmed may be missing or duplicated.

const (
	maxInflight    = 1000             // unconfirmed messages before the publisher pauses
	publishGrace   = 30 * time.Second // after the duration, time to settle retries
	drainQuiet     = 10 * time.Second // queue must stay empty this long
	backoffMin     = time.Second
	backoffMax     = 10 * time.Second
	connectTimeout = 20 * time.Second // dial, confirm mode and queue declare
	maxLostShown   = 20
	retryBatch     = 10 // retries published per tick, so a nack storm cannot spin the loop
)

// resilienceQueue is a durable classic queue unique to the run. The bridge
// supports quorum queues too, but a classic queue is the safe default: it
// avoids the quorum-only deviations (DEV-018, DEV-021, DEV-087) entirely.
func resilienceQueue() string { return "resilience-" + runID }

// ResilienceResult holds what the run observed.
//
// Confirmed counts explicit acks per sequence number. Received counts
// deliveries per sequence number during the drain, duplicates included.
// Published is the number of distinct sequence numbers sent.
type ResilienceResult struct {
	Confirmed, Received map[uint64]int
	// Attempts counts publish attempts per sequence number; Redelivered marks
	// sequence numbers for which the drain saw a copy flagged redelivered.
	Attempts      map[uint64]int
	Redelivered   map[uint64]bool
	Published     int
	Reconnects    int
	DrainComplete bool
}

// Lost returns, in ascending order, the sequence numbers that were confirmed
// but never received. Duplicates, and messages that were never confirmed, are
// not loss.
func (r ResilienceResult) Lost() []uint64 {
	var lost []uint64
	for seq := range r.Confirmed {
		if r.Received[seq] == 0 {
			lost = append(lost, seq)
		}
	}
	sort.Slice(lost, func(i, j int) bool { return lost[i] < lost[j] })
	return lost
}

// BadDuplicates returns, ascending, the sequence numbers received more than
// once without an excuse. Spec 5.6 allows a duplicate only of an unconfirmed
// message (published more than once, so some attempt was not confirmed) or of
// a redelivered one (a copy arrived with the redelivered flag).
func (r ResilienceResult) BadDuplicates() []uint64 {
	var bad []uint64
	for seq, n := range r.Received {
		if n > 1 && r.Attempts[seq] <= 1 && !r.Redelivered[seq] {
			bad = append(bad, seq)
		}
	}
	sort.Slice(bad, func(i, j int) bool { return bad[i] < bad[j] })
	return bad
}

// Duplicates counts deliveries beyond the first of each sequence number.
func (r ResilienceResult) Duplicates() int {
	d := 0
	for _, n := range r.Received {
		if n > 1 {
			d += n - 1
		}
	}
	return d
}

func (r ResilienceResult) receivedTotal() int {
	n := 0
	for _, c := range r.Received {
		n += c
	}
	return n
}

// Summary is the one-line result.
func (r ResilienceResult) Summary() string {
	return fmt.Sprintf("published %d, confirmed %d, received %d (distinct %d), duplicates %d, bad-duplicates %d, lost %d, reconnects %d",
		r.Published, len(r.Confirmed), r.receivedTotal(), len(r.Received), r.Duplicates(), len(r.BadDuplicates()), len(r.Lost()), r.Reconnects)
}

// printResilience writes the summary and returns the exit code: 0 only when
// something was confirmed, nothing confirmed was lost and no duplicate is
// unexplained.
func printResilience(w io.Writer, queue string, r ResilienceResult) int {
	fmt.Fprintln(w, r.Summary())
	join := func(ns []uint64) string {
		if len(ns) > maxLostShown {
			ns = ns[:maxLostShown]
		}
		out := make([]string, len(ns))
		for i, n := range ns {
			out[i] = strconv.FormatUint(n, 10)
		}
		return strings.Join(out, " ")
	}
	code := 0
	if bad := r.BadDuplicates(); len(bad) > 0 {
		fmt.Fprintf(w, "first %d bad duplicates (neither republished nor redelivered): %s\n", min(len(bad), maxLostShown), join(bad))
		code = 1
	}
	if lost := r.Lost(); len(lost) > 0 {
		fmt.Fprintf(w, "first %d lost: %s\n", min(len(lost), maxLostShown), join(lost))
		fmt.Fprintf(w, "queue %s kept for inspection\n", queue)
		code = 1
	}
	if code != 0 {
		return code
	}
	if len(r.Confirmed) == 0 {
		fmt.Fprintln(w, "nothing was confirmed: the run proves nothing")
		return 1
	}
	if !r.DrainComplete {
		fmt.Fprintln(w, "note: the drain timed out before the queue stayed empty")
	}
	return 0
}

func seqBody(n uint64) string { return strconv.FormatUint(n, 10) }

func parseSeq(b []byte) (uint64, error) { return strconv.ParseUint(string(b), 10, 64) }

// resState tracks sequence numbers across reconnects. A sequence number is
// confirmed only on an explicit ack; a nack, or a channel that closed before
// the confirm, puts it back to be published again with the same number.
type resState struct {
	mu        sync.Mutex
	next      uint64
	retry     []uint64
	inflight  int
	confirmed map[uint64]int
	attempts  map[uint64]int
}

func newResState() *resState {
	return &resState{confirmed: map[uint64]int{}, attempts: map[uint64]int{}}
}

// take returns the next sequence number to publish: a pending retry first,
// then (when allowNew) a fresh one. The caller must settle it.
func (s *resState) take(allowNew bool) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.retry) > 0 {
		seq := s.retry[0]
		s.retry = s.retry[1:]
		s.inflight++
		s.attempts[seq]++
		return seq, true
	}
	if !allowNew {
		return 0, false
	}
	s.next++
	s.inflight++
	s.attempts[s.next]++
	return s.next, true
}

// settle records the outcome of one publish attempt.
func (s *resState) settle(seq uint64, acked bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inflight--
	if acked {
		s.confirmed[seq]++
		return
	}
	s.retry = append(s.retry, seq)
}

func (s *resState) confirmedCount() int { s.mu.Lock(); defer s.mu.Unlock(); return len(s.confirmed) }
func (s *resState) retryCount() int     { s.mu.Lock(); defer s.mu.Unlock(); return len(s.retry) }
func (s *resState) inflightCount() int  { s.mu.Lock(); defer s.mu.Unlock(); return s.inflight }

// idle reports that nothing is awaiting a confirm or a retry.
func (s *resState) idle() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inflight == 0 && len(s.retry) == 0
}

func (s *resState) result() ResilienceResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := make(map[uint64]int, len(s.confirmed))
	for k, v := range s.confirmed {
		c[k] = v
	}
	at := make(map[uint64]int, len(s.attempts))
	for k, v := range s.attempts {
		at[k] = v
	}
	return ResilienceResult{Confirmed: c, Received: map[uint64]int{}, Attempts: at, Published: int(s.next)}
}

func nextBackoff(d time.Duration) time.Duration {
	if d *= 2; d > backoffMax {
		return backoffMax
	}
	return d
}

// openQueue dials t, opens a channel and declares the durable queue. A
// watchdog closes the connection if setup hangs on a half-dead server.
func openQueue(ctx context.Context, t Target, q string, confirm bool) (*amqp.Connection, *amqp.Channel, error) {
	conn, err := dial(ctx, t.AMQPURL)
	if err != nil {
		return nil, nil, err
	}
	wd := time.AfterFunc(connectTimeout, func() { conn.Close() })
	defer wd.Stop()
	fail := func(err error) (*amqp.Connection, *amqp.Channel, error) {
		conn.Close()
		return nil, nil, err
	}
	ch, err := conn.Channel()
	if err != nil {
		return fail(err)
	}
	if confirm {
		if err := ch.Confirm(false); err != nil {
			return fail(err)
		}
	}
	if _, err := ch.QueueDeclare(q, true, false, false, false, nil); err != nil {
		return fail(err)
	}
	return conn, ch, nil
}

// RunResilience publishes at rate msgs/s for dur, reconnecting with backoff on
// any loss of connection, then drains the queue on a fresh connection for up
// to drainTimeout. It never deletes the queue; the caller decides.
func RunResilience(ctx context.Context, t Target, rate int, dur, drainTimeout time.Duration) ResilienceResult {
	q := resilienceQueue()
	st := newResState()
	reconnects := 0
	end := time.Now().Add(dur)
	hardEnd := end.Add(publishGrace)
	backoff := backoffMin
	connected := false

	for ctx.Err() == nil {
		now := time.Now()
		if now.After(hardEnd) || (now.After(end) && st.idle()) {
			break
		}
		conn, ch, err := openQueue(ctx, t, q, true)
		if err != nil {
			logf(t, "publisher connect: %v (retry in %s)", err, backoff)
			sleepCtx(ctx, backoff)
			backoff = nextBackoff(backoff)
			continue
		}
		if connected {
			reconnects++
			logf(t, "publisher reconnected (%d)", reconnects)
		}
		connected = true
		backoff = backoffMin
		finished := publishSession(ctx, t, conn, ch, st, q, rate, end, hardEnd)
		if !finished && ctx.Err() == nil {
			logf(t, "publisher connection lost")
			sleepCtx(ctx, backoffMin)
		}
	}

	res := st.result()
	res.Reconnects = reconnects
	if ctx.Err() != nil {
		return res
	}
	res.Received, res.Redelivered, res.DrainComplete = drainQueue(ctx, t, q, drainTimeout, drainQuiet)
	return res
}

// publishSession publishes on one connection until it is lost or the run is
// over. It always closes conn and waits for every confirm to settle (a closed
// channel nacks what is pending), and reports whether the run is finished.
func publishSession(ctx context.Context, t Target, conn *amqp.Connection, ch *amqp.Channel,
	st *resState, q string, rate int, end, hardEnd time.Time) (finished bool) {
	var wg sync.WaitGroup
	defer func() {
		conn.Close()
		wg.Wait()
	}()
	chClosed := ch.NotifyClose(make(chan *amqp.Error, 1))
	connClosed := conn.NotifyClose(make(chan *amqp.Error, 1))
	tick := time.NewTicker(time.Second / time.Duration(rate))
	defer tick.Stop()

	publish := func(seq uint64) bool {
		dc, err := ch.PublishWithDeferredConfirmWithContext(ctx, "", q, false, false, amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			ContentType:  "text/plain",
			Headers:      amqp.Table{"seq": int64(seq)},
			Body:         []byte(seqBody(seq)),
		})
		if err != nil {
			st.settle(seq, false)
			logf(t, "publish %d: %v", seq, err)
			return false
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			st.settle(seq, dc.Wait())
		}()
		return true
	}

	for {
		select {
		case <-ctx.Done():
			return false
		case <-chClosed:
			return false
		case <-connClosed:
			return false
		case <-tick.C:
		}
		finished, alive := publishTick(st, publish, time.Now(), end, hardEnd)
		if !alive {
			return false
		}
		if finished {
			return true
		}
	}
}

// publishTick does one tick's publishing. It sends at most retryBatch of the
// retries pending at the start of the tick (a nack that refills the list
// waits for the next tick, so a nack storm cannot spin here), then one new
// message while before end, and never exceeds maxInflight. It reports
// whether the run is finished (settled, or past hardEnd) and whether the
// publisher is still alive (false after a failed publish).
func publishTick(st *resState, publish func(uint64) bool, now, end, hardEnd time.Time) (finished, alive bool) {
	if now.After(hardEnd) {
		return true, true
	}
	n := min(st.retryCount(), retryBatch)
	for i := 0; i < n && st.inflightCount() < maxInflight; i++ {
		seq, ok := st.take(false)
		if !ok {
			break
		}
		if !publish(seq) {
			return false, false
		}
	}
	if now.Before(end) && st.inflightCount() < maxInflight {
		seq, _ := st.take(true)
		if !publish(seq) {
			return false, false
		}
	}
	return now.After(end) && st.idle(), true
}

// drainQueue consumes q with manual acks on fresh connections until the queue
// has been empty for quiet, or timeout passes. It returns the delivery count
// per sequence number, the sequence numbers seen redelivered, and whether the queue was seen empty.
func drainQueue(ctx context.Context, t Target, q string, timeout, quiet time.Duration) (map[uint64]int, map[uint64]bool, bool) {
	received := map[uint64]int{}
	redelivered := map[uint64]bool{}
	dctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	backoff := backoffMin
	for dctx.Err() == nil {
		conn, ch, err := openQueue(dctx, t, q, false)
		if err != nil {
			logf(t, "drain connect: %v (retry in %s)", err, backoff)
			sleepCtx(dctx, backoff)
			backoff = nextBackoff(backoff)
			continue
		}
		backoff = backoffMin
		empty := drainOnce(dctx, t, conn, ch, q, quiet, received, redelivered)
		conn.Close()
		if empty {
			return received, redelivered, true
		}
		sleepCtx(dctx, backoffMin)
	}
	return received, redelivered, false
}

// drainOnce consumes on one connection. It returns true once the queue has
// been empty for quiet, and false if the connection or context ended first.
func drainOnce(ctx context.Context, t Target, conn *amqp.Connection, ch *amqp.Channel, q string,
	quiet time.Duration, received map[uint64]int, redelivered map[uint64]bool) bool {
	if err := ch.Qos(100, 0, false); err != nil {
		logf(t, "drain qos: %v", err)
		return false
	}
	ds, err := ch.Consume(q, "", false, false, false, false, nil)
	if err != nil {
		logf(t, "drain consume: %v", err)
		return false
	}
	closed := conn.NotifyClose(make(chan *amqp.Error, 1))
	last := time.Now()
	check := time.NewTicker(time.Second)
	defer check.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-closed:
			return false
		case d, open := <-ds:
			if !open {
				return false
			}
			last = time.Now()
			seq, err := parseSeq(d.Body)
			if err != nil {
				logf(t, "drain: message with a body that is not a sequence number")
			} else {
				received[seq]++
				if d.Redelivered {
					redelivered[seq] = true
				}
			}
			if err := d.Ack(false); err != nil {
				logf(t, "drain ack: %v", err) // the broker redelivers it
				return false
			}
		case <-check.C:
			if time.Since(last) < quiet {
				continue
			}
			qi, err := ch.QueueDeclarePassive(q, true, false, false, false, nil)
			if err != nil {
				logf(t, "drain depth: %v", err)
				return false
			}
			if qi.Messages == 0 {
				return true
			}
			last = time.Now()
		}
	}
}
