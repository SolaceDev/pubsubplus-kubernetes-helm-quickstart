package main

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

func TestRunRejectsMalformedFlagsWithoutLeakingPassword(t *testing.T) {
	const secret = "s3cr3t-pw"
	t.Setenv("RABBIT_USER", "u")
	t.Setenv("RABBIT_PASS", secret)
	t.Setenv("BRIDGE_USER", "u")
	t.Setenv("BRIDGE_PASS", secret)
	good := map[string]string{
		"-rabbit-url": "localhost:5672", "-bridge-url": "localhost:5672",
		"-rabbit-mgmt": "http://localhost:15672", "-bridge-mgmt": "http://localhost:15672",
	}
	bad := map[string]string{
		"-rabbit-url":  "amqp://guest:" + secret + "@localhost:5672/",
		"-bridge-url":  "u:" + secret + "@localhost:5672",
		"-rabbit-mgmt": "http://u:" + secret + "@localhost:15672",
		"-bridge-mgmt": "localhost:15672",
	}
	for flagName, badValue := range bad {
		var args []string
		for k, v := range good {
			if k == flagName {
				v = badValue
			}
			args = append(args, k+"="+v)
		}
		var out, errb bytes.Buffer
		if code := run(args, &out, &errb); code != 2 {
			t.Errorf("%s=%q: exit %d, want 2", flagName, badValue, code)
		}
		if strings.Contains(out.String()+errb.String(), secret) {
			t.Errorf("%s: password leaked:\n%s%s", flagName, out.String(), errb.String())
		}
		if !strings.Contains(errb.String(), flagName) {
			t.Errorf("%s: error does not name the flag: %q", flagName, errb.String())
		}
	}
}

func TestFailRedactsPassword(t *testing.T) {
	tg := Target{Name: "bridge", Pass: "p@ss"}
	var buf bytes.Buffer
	setLogOutput(&buf)
	defer setLogOutput(nil)
	err := errors.New(`parse "amqp://u:p@ss@x/": bad, escaped amqp://u:p%40ss@x/`)
	fail(tg, "connect", err)
	if strings.Contains(buf.String(), "p@ss") || strings.Contains(buf.String(), "p%40ss") {
		t.Fatalf("log leaks password: %q", buf.String())
	}
}

func TestResilienceModeValidatesFlagsAndNeedsBridgeCredentials(t *testing.T) {
	const secret = "s3cr3t-pw"
	t.Setenv("BRIDGE_USER", "u")
	t.Setenv("BRIDGE_PASS", secret)
	cases := map[string][]string{
		"no bridge-url":      {"-mode=resilience"},
		"credentials in url": {"-mode=resilience", "-bridge-url=u:" + secret + "@localhost:5672"},
		"scheme in url":      {"-mode=resilience", "-bridge-url=amqp://u:" + secret + "@localhost:5672/"},
		"bad optional rabbit": {"-mode=resilience", "-bridge-url=localhost:5672",
			"-rabbit-url=amqp://x:" + secret + "@h:5672"},
	}
	for name, args := range cases {
		var out, errb bytes.Buffer
		if code := run(args, &out, &errb); code != 2 {
			t.Errorf("%s: exit %d, want 2; stderr %q", name, code, errb.String())
		}
		if strings.Contains(out.String()+errb.String(), secret) {
			t.Errorf("%s: password leaked", name)
		}
	}
	t.Setenv("BRIDGE_PASS", "")
	var out, errb bytes.Buffer
	if code := run([]string{"-mode=resilience", "-bridge-url=localhost:5672"}, &out, &errb); code != 2 {
		t.Errorf("missing BRIDGE_PASS: exit %d, want 2", code)
	}
}

func TestResilienceModeDoesNotNeedRabbitMQ(t *testing.T) {
	t.Setenv("BRIDGE_USER", "u")
	t.Setenv("BRIDGE_PASS", "p")
	t.Setenv("RABBIT_USER", "")
	t.Setenv("RABBIT_PASS", "")
	// Nothing listens on port 1, so the run fails after validation, not with
	// a usage error (2) about RabbitMQ.
	var out, errb bytes.Buffer
	code := run([]string{"-mode=resilience", "-bridge-url=127.0.0.1:1", "-duration=1s", "-drain-timeout=1s", "-rate=5"}, &out, &errb)
	if code != 1 {
		t.Fatalf("exit %d, want 1 (nothing confirmed); stderr %q", code, errb.String())
	}
}

func TestLogfScrubsPassword(t *testing.T) {
	tg := Target{Name: "bridge", Pass: "p@ss"}
	var buf bytes.Buffer
	setLogOutput(&buf)
	defer setLogOutput(nil)
	logf(tg, "dial: %v", errors.New("amqp://u:p%40ss@x/ refused, pw p@ss"))
	if strings.Contains(buf.String(), "p@ss") || strings.Contains(buf.String(), "p%40ss") {
		t.Fatalf("logf leaks password: %q", buf.String())
	}
	if !strings.Contains(buf.String(), "[bridge]") {
		t.Fatalf("logf lost the target prefix: %q", buf.String())
	}
}
