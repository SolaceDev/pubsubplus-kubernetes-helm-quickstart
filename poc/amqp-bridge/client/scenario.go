package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Outcome is the comparable result of one scenario against one target.
//
// OK is false only when the scenario could not finish (a setup step failed,
// a timeout, a panic). An AMQP error the scenario provokes on purpose is an
// observation, so it is reported with OK true and the error in Detail.
//
// Detail holds only what RabbitMQ semantics fix: message bodies in order,
// normalised reply codes ("406 PRECONDITION_FAILED"), counts and flags. It
// never holds server-generated names, timestamps, versions, node names or
// absolute delivery tags, so two correct brokers produce identical Details.
type Outcome struct {
	OK     bool
	Detail string
}

// Target is one broker endpoint. AMQPURL carries credentials and is never
// printed; MgmtURL is the management API base URL without credentials.
type Target struct {
	Name, AMQPURL, MgmtURL string
	User, Pass             string
}

// Scenario runs identical code against each target. Timeout 0 means the
// runner's default.
type Scenario struct {
	ID, Name string
	Timeout  time.Duration
	Run      func(ctx context.Context, t Target) Outcome
}

// runID makes resource names unique per run; main sets it.
var runID = "dev"

// name returns a resource name unique to the target and the run.
func name(t Target, base string) string {
	return fmt.Sprintf("poc-%s-%s-%s", base, t.Name, runID)
}

// amqpURL builds amqp://user:pass@hostport/ with the credentials escaped.
func amqpURL(user, pass, hostport string) string {
	u := url.URL{Scheme: "amqp", User: url.UserPassword(user, pass), Host: hostport, Path: "/"}
	return u.String()
}

// redactURL hides the password of a URL for logging. Unused by the runner,
// which never logs URLs; kept for tests and future callers.
func redactURL(s string) string {
	u, err := url.Parse(s)
	if err != nil {
		return "<unparseable url>"
	}
	return u.Redacted()
}

var replyClasses = map[int]string{
	311: "CONTENT_TOO_LARGE", 312: "NO_ROUTE", 313: "NO_CONSUMERS",
	320: "CONNECTION_FORCED", 402: "INVALID_PATH", 403: "ACCESS_REFUSED",
	404: "NOT_FOUND", 405: "RESOURCE_LOCKED", 406: "PRECONDITION_FAILED",
	501: "FRAME_ERROR", 502: "SYNTAX_ERROR", 503: "COMMAND_INVALID",
	504: "CHANNEL_ERROR", 505: "UNEXPECTED_FRAME", 506: "RESOURCE_ERROR",
	530: "NOT_ALLOWED", 540: "NOT_IMPLEMENTED", 541: "INTERNAL_ERROR",
}

// replyCode renders an AMQP reply code with its class name, e.g. "312 NO_ROUTE".
func replyCode(code int) string {
	if c, ok := replyClasses[code]; ok {
		return fmt.Sprintf("%d %s", code, c)
	}
	return fmt.Sprint(code)
}

// errDetail normalises an error to a comparable string: the AMQP reply code
// plus its class, "timeout", or "error". The server's free text is dropped
// because the bridge may word it differently.
func errDetail(err error) string {
	if err == nil {
		return ""
	}
	// amqp091 collapses handshake refusals into these sentinels.
	if errors.Is(err, amqp.ErrCredentials) {
		return replyCode(403)
	}
	if errors.Is(err, amqp.ErrVhost) {
		return replyCode(530)
	}
	var ae *amqp.Error
	if errors.As(err, &ae) {
		return replyCode(ae.Code)
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return "timeout"
	}
	return "error"
}

// scrub removes the target's password, raw and URL-escaped, from s.
func scrub(t Target, s string) string {
	if t.Pass == "" {
		return s
	}
	for _, p := range []string{t.Pass, url.QueryEscape(t.Pass), url.PathEscape(t.Pass), url.UserPassword("", t.Pass).String()[1:]} {
		if p != "" {
			s = strings.ReplaceAll(s, p, "xxxxx")
		}
	}
	return s
}

// logf logs a line prefixed with the target's name, after scrubbing the
// target's password from the formatted text. Every log line that can carry an
// error goes through it: an error wrapping a URL (*url.Error) would otherwise
// print the password.
func logf(t Target, format string, args ...any) {
	log.Print("[" + t.Name + "] " + scrub(t, fmt.Sprintf(format, args...)))
}

// fail reports a scenario that could not finish, naming the step. The
// logged error is scrubbed of the password as defence in depth: an error
// wrapping a URL (*url.Error) would otherwise print it.
func fail(t Target, step string, err error) Outcome {
	logf(t, "%s: %v", step, err)
	if errors.Is(err, context.DeadlineExceeded) {
		return Outcome{OK: false, Detail: "timeout"}
	}
	return Outcome{OK: false, Detail: step + ": " + errDetail(err)}
}

func ok(format string, a ...any) Outcome { return Outcome{OK: true, Detail: fmt.Sprintf(format, a...)} }

// runScenario runs sc against t with a timeout, so a hung target yields
// "timeout" rather than a hang, and a panic yields "panic".
func runScenario(sc Scenario, t Target, def time.Duration) Outcome {
	d := sc.Timeout
	if d == 0 {
		d = def
	}
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	done := make(chan Outcome, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				logf(t, "%s panic: %v", sc.ID, r)
				done <- Outcome{OK: false, Detail: "panic"}
			}
		}()
		done <- sc.Run(ctx, t)
	}()
	select {
	case o := <-done:
		return o
	case <-ctx.Done():
		logf(t, "%s timed out after %s", sc.ID, d)
		return Outcome{OK: false, Detail: "timeout"}
	}
}

// selectScenarios keeps the scenarios whose ID matches the regex (all if empty).
func selectScenarios(all []Scenario, only string) ([]Scenario, error) {
	if only == "" {
		return all, nil
	}
	re, err := regexp.Compile(only)
	if err != nil {
		return nil, err
	}
	var out []Scenario
	for _, s := range all {
		if re.MatchString(s.ID) {
			out = append(out, s)
		}
	}
	return out, nil
}

// allScenarios lists every comparison scenario in table order.
func allScenarios() []Scenario {
	var s []Scenario
	s = append(s, connectScenarios()...)
	s = append(s, exchangeScenarios()...)
	s = append(s, publishScenarios()...)
	s = append(s, consumeScenarios()...)
	s = append(s, dlxTTLScenarios()...)
	s = append(s, rpcTxScenarios()...)
	s = append(s, mgmtScenarios()...)
	return s
}

// --- AMQP helpers ---

// dial connects to url; the connection is closed when ctx ends, which
// unblocks any call still waiting on a hung server.
func dial(ctx context.Context, rawURL string) (*amqp.Connection, error) {
	cfg := amqp.Config{
		Heartbeat: 10 * time.Second,
		Locale:    "en_US",
		Dial: func(network, addr string) (net.Conn, error) {
			var d net.Dialer
			c, err := d.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			// Deadline for the AMQP handshake; amqp091 clears it once open.
			dl, ok := ctx.Deadline()
			if !ok || time.Until(dl) > 10*time.Second {
				dl = time.Now().Add(10 * time.Second)
			}
			if err := c.SetDeadline(dl); err != nil {
				c.Close()
				return nil, err
			}
			return c, nil
		},
	}
	conn, err := amqp.DialConfig(rawURL, cfg)
	if err != nil {
		return nil, err
	}
	closed := conn.NotifyClose(make(chan *amqp.Error, 1))
	go func() {
		select {
		case <-ctx.Done():
			conn.Close()
		case <-closed:
		}
	}()
	return conn, nil
}

// open dials t and opens one channel.
func open(ctx context.Context, t Target) (*amqp.Connection, *amqp.Channel, error) {
	conn, err := dial(ctx, t.AMQPURL)
	if err != nil {
		return nil, nil, err
	}
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, nil, err
	}
	return conn, ch, nil
}

// cleanup deletes what a scenario declared, on a fresh connection with its
// own timeout, so it still runs after the scenario's context has expired.
type cleanup struct {
	t                 Target
	queues, exchanges []string
}

func (c *cleanup) queue(n string) string    { c.queues = append(c.queues, n); return n }
func (c *cleanup) exchange(n string) string { c.exchanges = append(c.exchanges, n); return n }

func (c *cleanup) run() {
	if len(c.queues)+len(c.exchanges) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := dial(ctx, c.t.AMQPURL)
	if err != nil {
		logf(c.t, "cleanup dial: %v", err)
		return
	}
	defer conn.Close()
	del := func(kind, n string, f func(*amqp.Channel) error) {
		ch, err := conn.Channel()
		if err != nil {
			logf(c.t, "cleanup channel: %v", err)
			return
		}
		defer ch.Close()
		if err := f(ch); err != nil {
			logf(c.t, "cleanup %s %s: %v", kind, n, err)
		}
	}
	for _, q := range c.queues {
		del("queue", q, func(ch *amqp.Channel) error { _, err := ch.QueueDelete(q, false, false, false); return err })
	}
	for _, x := range c.exchanges {
		del("exchange", x, func(ch *amqp.Channel) error { return ch.ExchangeDelete(x, false, false) })
	}
}

// declareQueue declares a durable classic queue and registers it for
// cleanup. Durable because RabbitMQ 4.x refuses transient non-exclusive
// queues (deprecated feature transient_nonexcl_queues, 541 INTERNAL_ERROR).
func declareQueue(ch *amqp.Channel, c *cleanup, n string, args amqp.Table) error {
	_, err := ch.QueueDeclare(c.queue(n), true, false, false, false, args)
	return err
}

// declareExchange declares a non-durable exchange and registers it for cleanup.
func declareExchange(ch *amqp.Channel, c *cleanup, n, kind string) error {
	return ch.ExchangeDeclare(c.exchange(n), kind, false, false, false, false, nil)
}

// openConfirm dials t and opens one channel in publisher-confirm mode.
func openConfirm(ctx context.Context, t Target) (*amqp.Connection, *amqp.Channel, error) {
	conn, ch, err := open(ctx, t)
	if err != nil {
		return nil, nil, err
	}
	if err := ch.Confirm(false); err != nil {
		conn.Close()
		return nil, nil, err
	}
	return conn, ch, nil
}

// publishConfirmed publishes each message on a confirm-mode channel and waits
// for its confirm, so the message is routed before the next step. It returns
// "ack" or "nack" per message.
func publishConfirmed(ctx context.Context, ch *amqp.Channel, exchange, key string, msgs ...amqp.Publishing) ([]string, error) {
	var res []string
	for _, m := range msgs {
		dc, err := ch.PublishWithDeferredConfirmWithContext(ctx, exchange, key, false, false, m)
		if err != nil {
			return res, err
		}
		acked, err := dc.WaitContext(ctx)
		if err != nil {
			return res, err
		}
		res = append(res, map[bool]string{true: "ack", false: "nack"}[acked])
	}
	return res, nil
}

func body(s string) amqp.Publishing { return amqp.Publishing{Body: []byte(s)} }

func bodies(ss ...string) []amqp.Publishing {
	out := make([]amqp.Publishing, len(ss))
	for i, s := range ss {
		out[i] = body(s)
	}
	return out
}

// drain basic.gets (with ack) up to max messages and returns their bodies.
func drain(ch *amqp.Channel, q string, max int) ([]string, error) {
	var out []string
	for len(out) < max {
		d, okGet, err := ch.Get(q, true)
		if err != nil {
			return out, err
		}
		if !okGet {
			break
		}
		out = append(out, string(d.Body))
	}
	return out, nil
}

// pollDrain drains q, retrying until want messages arrived or wait elapsed.
// Used where routing is asynchronous (dead-lettering, expiry).
func pollDrain(ctx context.Context, ch *amqp.Channel, q string, want int, wait time.Duration) ([]amqp.Delivery, error) {
	var out []amqp.Delivery
	deadline := time.Now().Add(wait)
	for {
		d, okGet, err := ch.Get(q, true)
		if err != nil {
			return out, err
		}
		if okGet {
			out = append(out, d)
			if len(out) >= want {
				return out, nil
			}
			continue
		}
		if time.Now().After(deadline) {
			return out, nil
		}
		select {
		case <-ctx.Done():
			return out, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// collect reads deliveries until n arrived or wait elapsed.
func collect(ctx context.Context, ds <-chan amqp.Delivery, n int, wait time.Duration) []amqp.Delivery {
	var out []amqp.Delivery
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for len(out) < n {
		select {
		case d, open := <-ds:
			if !open {
				return out
			}
			out = append(out, d)
		case <-timer.C:
			return out
		case <-ctx.Done():
			return out
		}
	}
	return out
}

// depth reads a queue's message count, polling until it equals want or the
// wait elapses (counts can lag acks), and returns the last value seen.
// bridgeStatsInterval is the bridge's default collect_statistics_interval.
// The bridge answers declare-ok message counts from its latest statistics
// sample (DEV-010, "Counts may be a moment old"), so a count can lag by one
// interval.
const bridgeStatsInterval = 5 * time.Second

// countSettle is how long a check waits for a count to reach the value it
// expects: two of the bridge's statistics samples. RabbitMQ's counts are
// current, so it answers at once there.
const countSettle = 2 * bridgeStatsInterval

func depth(ctx context.Context, conn *amqp.Connection, q string, want int, wait time.Duration) (int, error) {
	ch, err := conn.Channel()
	if err != nil {
		return -1, err
	}
	defer ch.Close()
	deadline := time.Now().Add(wait)
	for {
		qi, err := ch.QueueDeclarePassive(q, false, false, false, false, nil)
		if err != nil {
			return -1, err
		}
		if qi.Messages == want || time.Now().After(deadline) {
			return qi.Messages, nil
		}
		select {
		case <-ctx.Done():
			return qi.Messages, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// awaitClose waits for the server to close ch and returns the normalised
// reason, or "no-close" if nothing happened within wait.
func awaitClose(ctx context.Context, closed <-chan *amqp.Error, wait time.Duration) string {
	select {
	case e := <-closed:
		if e == nil {
			return "closed"
		}
		return errDetail(e)
	case <-time.After(wait):
		return "no-close"
	case <-ctx.Done():
		return "timeout"
	}
}

func bodyList(ds []amqp.Delivery) string {
	ss := make([]string, len(ds))
	for i, d := range ds {
		ss[i] = string(d.Body)
	}
	return strings.Join(ss, ",")
}

// tableString renders an AMQP table deterministically, with value types,
// so a broker that changes a header's type shows up.
func tableString(t amqp.Table) string {
	keys := make([]string, 0, len(t))
	for k := range t {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s=%T(%v)", k, t[k], t[k])
	}
	return "{" + strings.Join(parts, ",") + "}"
}
