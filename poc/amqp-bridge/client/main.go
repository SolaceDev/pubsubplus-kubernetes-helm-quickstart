// Command client runs identical AMQP 0-9-1 and management API scenarios
// against a real RabbitMQ and against the Solace AMQP bridge, and prints a
// side-by-side verdict table. It exits 1 if any row is a MISMATCH.
//
// Credentials come from the environment (RABBIT_USER, RABBIT_PASS,
// BRIDGE_USER, BRIDGE_PASS); the URL flags carry no credentials, and no
// password is ever printed.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("client", flag.ContinueOnError)
	fs.SetOutput(stderr)
	rabbitURL := fs.String("rabbit-url", "", "RabbitMQ AMQP host:port")
	bridgeURL := fs.String("bridge-url", "", "bridge AMQP host:port")
	rabbitMgmt := fs.String("rabbit-mgmt", "", "RabbitMQ management base URL, http://host:port")
	bridgeMgmt := fs.String("bridge-mgmt", "", "bridge management base URL, http://host:port")
	mode := fs.String("mode", "compare", "compare or resilience (bridge only: -bridge-url, BRIDGE_USER, BRIDGE_PASS)")
	rate := fs.Int("rate", 50, "resilience: messages per second")
	duration := fs.Duration("duration", 5*time.Minute, "resilience: how long to publish")
	drainTimeout := fs.Duration("drain-timeout", 2*time.Minute, "resilience: longest time to drain the queue")
	only := fs.String("only", "", "regex: run only scenarios whose ID matches")
	timeout := fs.Duration("timeout", 15*time.Second, "default per-scenario timeout")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	setLogOutput(stderr)
	log.SetFlags(log.Ltime)

	f := endpoints{*rabbitURL, *bridgeURL, *rabbitMgmt, *bridgeMgmt}
	switch *mode {
	case "compare":
		rabbit, bridge, code := buildTargets(f, true, stderr)
		if code != 0 {
			return code
		}
		scenarios, err := selectScenarios(allScenarios(), *only)
		if err != nil {
			fmt.Fprintf(stderr, "bad -only: %v\n", err)
			return 2
		}
		runID = newRunID()
		fmt.Fprintf(stdout, "run %s: %d scenarios, rabbitmq=%s (%s) bridge=%s (%s)\n\n",
			runID, len(scenarios), *rabbitURL, *rabbitMgmt, *bridgeURL, *bridgeMgmt)
		rows := compare(scenarios, rabbit, bridge, *timeout)
		PrintTable(stdout, rows)
		fmt.Fprintln(stdout)
		fmt.Fprintln(stdout, summary(rows))
		return ExitCode(rows)
	case "resilience":
		_, bridge, code := buildTargets(f, false, stderr)
		if code != 0 {
			return code
		}
		if *rate < 1 || *duration <= 0 || *drainTimeout <= 0 {
			fmt.Fprintln(stderr, "-rate must be at least 1, -duration and -drain-timeout must be positive")
			return 2
		}
		runID = newRunID()
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		q := resilienceQueue()
		fmt.Fprintf(stdout, "run %s: resilience, bridge=%s queue=%s rate=%d/s duration=%s drain-timeout=%s\n",
			runID, *bridgeURL, q, *rate, *duration, *drainTimeout)
		res := RunResilience(ctx, bridge, *rate, *duration, *drainTimeout)
		code = printResilience(stdout, q, res)
		if len(res.Lost()) == 0 {
			c := &cleanup{t: bridge}
			c.queue(q)
			c.run()
		}
		return code
	default:
		fmt.Fprintf(stderr, "unknown -mode %q (want compare or resilience)\n", *mode)
		return 2
	}
}

// endpoints are the target flags as given.
type endpoints struct{ rabbitURL, bridgeURL, rabbitMgmt, bridgeMgmt string }

// buildTargets validates the target flags and reads the credentials from the
// environment. With both set (compare mode) all four flags and all four
// credentials are required. Otherwise (resilience) only the bridge's URL and
// credentials are required, and any RabbitMQ or management flag that is given
// is still validated. The returned code is 0 or 2 (a usage error); messages
// name the flag or variable but never echo a value.
func buildTargets(e endpoints, both bool, stderr io.Writer) (rabbit, bridge Target, code int) {
	env := func(k string) string {
		v := os.Getenv(k)
		if v == "" {
			fmt.Fprintf(stderr, "missing environment variable %s\n", k)
		}
		return v
	}
	bu, bp := env("BRIDGE_USER"), env("BRIDGE_PASS")
	var ru, rp string
	if both {
		ru, rp = env("RABBIT_USER"), env("RABBIT_PASS")
		if ru == "" || rp == "" {
			return rabbit, bridge, 2
		}
	}
	if bu == "" || bp == "" {
		return rabbit, bridge, 2
	}
	if e.bridgeURL == "" || (both && (e.rabbitURL == "" || e.rabbitMgmt == "" || e.bridgeMgmt == "")) {
		if both {
			fmt.Fprintln(stderr, "-rabbit-url, -bridge-url, -rabbit-mgmt and -bridge-mgmt are required")
		} else {
			fmt.Fprintln(stderr, "-bridge-url is required")
		}
		return rabbit, bridge, 2
	}
	// Validate before building any URL: a flag carrying a scheme or
	// credentials would otherwise end up in errors and in the header.
	for _, f := range []struct{ name, val string }{{"-rabbit-url", e.rabbitURL}, {"-bridge-url", e.bridgeURL}} {
		if f.val == "" {
			continue
		}
		if err := validateHostPort(f.val); err != nil {
			fmt.Fprintf(stderr, "%s: %v\n", f.name, err)
			return rabbit, bridge, 2
		}
	}
	for _, f := range []struct{ name, val string }{{"-rabbit-mgmt", e.rabbitMgmt}, {"-bridge-mgmt", e.bridgeMgmt}} {
		if f.val == "" {
			continue
		}
		if err := validateMgmtURL(f.val); err != nil {
			fmt.Fprintf(stderr, "%s: %v\n", f.name, err)
			return rabbit, bridge, 2
		}
	}
	if both {
		rabbit = Target{Name: "rabbitmq", AMQPURL: amqpURL(ru, rp, e.rabbitURL), MgmtURL: e.rabbitMgmt, User: ru, Pass: rp}
	}
	bridge = Target{Name: "bridge", AMQPURL: amqpURL(bu, bp, e.bridgeURL), MgmtURL: e.bridgeMgmt, User: bu, Pass: bp}
	return rabbit, bridge, 0
}

// compare runs each scenario against RabbitMQ, then the bridge, and judges it.
func compare(scenarios []Scenario, rabbit, bridge Target, timeout time.Duration) []Row {
	rows := make([]Row, 0, len(scenarios))
	for _, sc := range scenarios {
		r := runScenario(sc, rabbit, timeout)
		b := runScenario(sc, bridge, timeout)
		rows = append(rows, Row{ID: sc.ID, Rabbit: r, Bridge: b, Verdict: Verdict(r, b, ExpectedDeviations[sc.ID])})
	}
	return rows
}

// validateHostPort accepts only host:port, without scheme or credentials.
func validateHostPort(v string) error {
	if strings.Contains(v, "://") || strings.Contains(v, "@") {
		return errors.New("want host:port, without a scheme or credentials (they come from the environment)")
	}
	host, port, err := net.SplitHostPort(v)
	if err != nil || host == "" || port == "" {
		return errors.New("want host:port")
	}
	return nil
}

// validateMgmtURL accepts only http(s)://host:port[/path], without credentials.
func validateMgmtURL(v string) error {
	u, err := url.Parse(v)
	if err != nil {
		return errors.New("want http://host:port")
	}
	if u.User != nil {
		return errors.New("want http://host:port, without credentials (they come from the environment)")
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.New("want http://host:port")
	}
	return nil
}

// setLogOutput directs scenario logs to w (stderr when w is nil).
func setLogOutput(w io.Writer) {
	if w == nil {
		w = os.Stderr
	}
	log.SetOutput(w)
}

func summary(rows []Row) string {
	match, dev, mis, bothFail := 0, 0, 0, 0
	for _, r := range rows {
		if !r.Rabbit.OK && !r.Bridge.OK {
			bothFail++
		}
		switch {
		case r.Verdict == "match":
			match++
		case r.Verdict == "MISMATCH":
			mis++
		default:
			dev++
		}
	}
	// A row where both targets failed the same way still matches, but it
	// proves nothing about the bridge; count it so it is not overlooked.
	return fmt.Sprintf("%d scenarios: %d match, %d expected deviation, %d MISMATCH (%d failed on both targets)",
		len(rows), match, dev, mis, bothFail)
}

func newRunID() string {
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}
