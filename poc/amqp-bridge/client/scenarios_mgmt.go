package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Spec §5.6: management HTTP API: list queues, read queue depth, publish and get.
func mgmtScenarios() []Scenario {
	return []Scenario{
		{ID: "mgmt.auth-bad", Name: "wrong password is refused", Run: mgmtAuthBad},
		{ID: "mgmt.queue-not-found", Name: "GET of a missing queue", Run: mgmtQueueNotFound},
		{ID: "mgmt.list-queues", Name: "a declared queue is listed with its properties", Run: mgmtListQueues},
		{ID: "mgmt.queue-depth", Name: "queue depth after publishing five", Run: mgmtQueueDepth, Timeout: 40 * time.Second},
		{ID: "mgmt.publish-get", Name: "publish and get over the HTTP API", Run: mgmtPublishGet},
	}
}

var httpClient = &http.Client{Timeout: 10 * time.Second}

// mgmt calls the management API with basic auth and decodes a JSON reply
// into out (if non-nil). It returns the HTTP status.
func mgmt(ctx context.Context, t Target, user, pass, method, path string, in, out any) (int, error) {
	var rd io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return 0, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(t.MgmtURL, "/")+path, rd)
	if err != nil {
		return 0, err
	}
	req.SetBasicAuth(user, pass)
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if out != nil && resp.StatusCode/100 == 2 {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			return resp.StatusCode, fmt.Errorf("decode: %w", err)
		}
	} else {
		_, _ = io.Copy(io.Discard, resp.Body)
	}
	return resp.StatusCode, nil
}

func queuePath(q string) string { return "/api/queues/%2F/" + url.PathEscape(q) }

func sleepCtx(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

func mgmtAuthBad(ctx context.Context, t Target) Outcome {
	code, err := mgmt(ctx, t, t.User, t.Pass+"-wrong", http.MethodGet, "/api/queues/%2F", nil, nil)
	if err != nil {
		return fail(t, "http", err)
	}
	return ok("http:%d", code)
}

func mgmtQueueNotFound(ctx context.Context, t Target) Outcome {
	code, err := mgmt(ctx, t, t.User, t.Pass, http.MethodGet, queuePath(name(t, "missing-q")), nil, nil)
	if err != nil {
		return fail(t, "http", err)
	}
	return ok("http:%d", code)
}

type queueInfo struct {
	Name       string         `json:"name"`
	Vhost      string         `json:"vhost"`
	Durable    bool           `json:"durable"`
	AutoDelete bool           `json:"auto_delete"`
	Exclusive  bool           `json:"exclusive"`
	Arguments  map[string]any `json:"arguments"`
	Messages   *int           `json:"messages"`
}

func mgmtListQueues(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := open(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	q := c.queue(name(t, "mgmt-list-q"))
	if _, err := ch.QueueDeclare(q, true, false, false, false, map[string]any{"x-max-length": int32(10)}); err != nil {
		return fail(t, "queue.declare", err)
	}
	// The listing may lag the declare briefly; poll.
	listed := false
	for i := 0; i < 20 && !listed; i++ {
		var all []queueInfo
		code, err := mgmt(ctx, t, t.User, t.Pass, http.MethodGet, "/api/queues/%2F", nil, &all)
		if err != nil {
			return fail(t, "list", err)
		}
		if code != http.StatusOK {
			return ok("list-http:%d", code)
		}
		for _, qi := range all {
			if qi.Name == q {
				listed = true
			}
		}
		if !listed {
			if err := sleepCtx(ctx, 250*time.Millisecond); err != nil {
				return fail(t, "list", err)
			}
		}
	}
	var qi queueInfo
	code, err := mgmt(ctx, t, t.User, t.Pass, http.MethodGet, queuePath(q), nil, &qi)
	if err != nil {
		return fail(t, "get", err)
	}
	if code != http.StatusOK {
		return ok("listed:%t get-http:%d", listed, code)
	}
	return ok("listed:%t name:%t vhost=%s durable:%t auto_delete:%t exclusive:%t args=%v",
		listed, qi.Name == q, qi.Vhost, qi.Durable, qi.AutoDelete, qi.Exclusive, qi.Arguments)
}

func mgmtQueueDepth(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := openConfirm(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	q := name(t, "mgmt-depth-q")
	if err := declareQueue(ch, c, q, nil); err != nil {
		return fail(t, "queue.declare", err)
	}
	if _, err := publishConfirmed(ctx, ch, "", q, bodies("m1", "m2", "m3", "m4", "m5")...); err != nil {
		return fail(t, "publish", err)
	}
	// Management statistics are emitted periodically (RabbitMQ: every 5 s),
	// so poll until the depth reads 5 or the wait runs out.
	last := "absent"
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		var qi queueInfo
		code, err := mgmt(ctx, t, t.User, t.Pass, http.MethodGet, queuePath(q), nil, &qi)
		if err != nil {
			return fail(t, "get", err)
		}
		if code != http.StatusOK {
			last = fmt.Sprintf("http:%d", code)
		} else if qi.Messages != nil {
			last = fmt.Sprint(*qi.Messages)
			if *qi.Messages == 5 {
				break
			}
		}
		if err := sleepCtx(ctx, 500*time.Millisecond); err != nil {
			return fail(t, "poll", err)
		}
	}
	return ok("messages:%s", last)
}

type publishReq struct {
	Properties      map[string]any `json:"properties"`
	RoutingKey      string         `json:"routing_key"`
	Payload         string         `json:"payload"`
	PayloadEncoding string         `json:"payload_encoding"`
}

type getReq struct {
	Count    int    `json:"count"`
	AckMode  string `json:"ackmode"`
	Encoding string `json:"encoding"`
}

type getMsg struct {
	Payload         string `json:"payload"`
	PayloadEncoding string `json:"payload_encoding"`
	Redelivered     bool   `json:"redelivered"`
	RoutingKey      string `json:"routing_key"`
}

func mgmtPublishGet(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := open(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	q := name(t, "mgmt-pubget-q")
	if err := declareQueue(ch, c, q, nil); err != nil {
		return fail(t, "queue.declare", err)
	}
	pub := func(key, payload string) (string, error) {
		var res struct {
			Routed bool `json:"routed"`
		}
		code, err := mgmt(ctx, t, t.User, t.Pass, http.MethodPost, "/api/exchanges/%2F/amq.default/publish",
			publishReq{Properties: map[string]any{}, RoutingKey: key, Payload: payload, PayloadEncoding: "string"}, &res)
		if err != nil {
			return "", err
		}
		if code != http.StatusOK {
			return fmt.Sprintf("http:%d", code), nil
		}
		return fmt.Sprintf("routed:%t", res.Routed), nil
	}
	r1, err := pub(q, "hello")
	if err != nil {
		return fail(t, "publish", err)
	}
	r2, err := pub(q, "world")
	if err != nil {
		return fail(t, "publish", err)
	}
	r3, err := pub(name(t, "mgmt-nowhere"), "lost")
	if err != nil {
		return fail(t, "publish", err)
	}
	var msgs []getMsg
	code, err := mgmt(ctx, t, t.User, t.Pass, http.MethodPost, queuePath(q)+"/get",
		getReq{Count: 5, AckMode: "ack_requeue_false", Encoding: "auto"}, &msgs)
	if err != nil {
		return fail(t, "get", err)
	}
	if code != http.StatusOK {
		return ok("publish=%s,%s,%s get-http:%d", r1, r2, r3, code)
	}
	got := make([]string, len(msgs))
	for i, m := range msgs {
		got[i] = fmt.Sprintf("%s/%s/%t", m.Payload, m.PayloadEncoding, m.Redelivered)
	}
	n, err := depth(ctx, conn, q, 0, countSettle)
	if err != nil {
		return fail(t, "depth", err)
	}
	return ok("publish=%s,%s,%s got=[%s] remaining:%d", r1, r2, r3, strings.Join(got, ","), n)
}
