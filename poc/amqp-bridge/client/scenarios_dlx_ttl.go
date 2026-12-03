package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Spec §5.6: dead-lettering, per-message and per-queue TTL, max-length with overflow.
func dlxTTLScenarios() []Scenario {
	return []Scenario{
		{ID: "dlx.reject", Name: "rejected message is dead-lettered with x-death", Run: dlxReject},
		{ID: "dlx.routing-key", Name: "x-dead-letter-routing-key replaces the routing key", Run: dlxRoutingKey},
		{ID: "ttl.per-message", Name: "per-message expiration dead-letters only that message", Run: ttlPerMessage},
		{ID: "ttl.per-queue", Name: "x-message-ttl dead-letters every message", Run: ttlPerQueue},
		{ID: "maxlen.drop-head", Name: "x-max-length drops (and dead-letters) the oldest", Run: maxLenDropHead},
		{ID: "maxlen.reject-publish", Name: "x-overflow reject-publish nacks the excess", Run: maxLenRejectPublish},
	}
}

// dlxSetup declares a fanout DLX and its queue, and the source queue with
// args plus x-dead-letter-exchange. It returns the source and DLQ names.
func dlxSetup(ch *amqp.Channel, c *cleanup, t Target, base string, args amqp.Table) (string, string, error) {
	dlx, dlq, src := name(t, base+"-dlx"), name(t, base+"-dlq"), name(t, base+"-src")
	if err := declareExchange(ch, c, dlx, "fanout"); err != nil {
		return "", "", err
	}
	if err := declareQueue(ch, c, dlq, nil); err != nil {
		return "", "", err
	}
	if err := ch.QueueBind(dlq, "", dlx, false, nil); err != nil {
		return "", "", err
	}
	all := amqp.Table{"x-dead-letter-exchange": dlx}
	for k, v := range args {
		all[k] = v
	}
	if err := declareQueue(ch, c, src, all); err != nil {
		return "", "", err
	}
	return src, dlq, nil
}

// death renders a dead-lettered delivery: body, routing key, and the first
// x-death entry's reason, count and queue (as "src" if it is the source).
func death(d amqp.Delivery, src string) string {
	reason, count, queue := "-", "-", "-"
	if xs, ok := d.Headers["x-death"].([]interface{}); ok && len(xs) > 0 {
		if e, ok := xs[0].(amqp.Table); ok {
			reason = fmt.Sprint(e["reason"])
			count = fmt.Sprint(e["count"])
			queue = fmt.Sprint(e["queue"])
			if queue == src {
				queue = "src"
			}
		}
	}
	return fmt.Sprintf("%s(reason=%s count=%s queue=%s)", d.Body, reason, count, queue)
}

func deaths(ds []amqp.Delivery, src string) string {
	ss := make([]string, len(ds))
	for i, d := range ds {
		ss[i] = death(d, src)
	}
	return strings.Join(ss, ",")
}

func dlxReject(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := openConfirm(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	src, dlq, err := dlxSetup(ch, c, t, "rej", nil)
	if err != nil {
		return fail(t, "setup", err)
	}
	if _, err := publishConfirmed(ctx, ch, "", src, body("m1")); err != nil {
		return fail(t, "publish", err)
	}
	d, got, err := ch.Get(src, false)
	if err != nil {
		return fail(t, "get", err)
	}
	if !got {
		return ok("get=empty")
	}
	if err := d.Reject(false); err != nil {
		return fail(t, "reject", err)
	}
	dead, err := pollDrain(ctx, ch, dlq, 1, 5*time.Second)
	if err != nil {
		return fail(t, "get.dlq", err)
	}
	return ok("dlq=[%s]", deaths(dead, src))
}

func dlxRoutingKey(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := openConfirm(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	// DLX is a direct exchange; only the overriding key reaches the DLQ.
	dlx, dlq, src := name(t, "dlrk-dlx"), name(t, "dlrk-dlq"), name(t, "dlrk-src")
	if err := declareExchange(ch, c, dlx, "direct"); err != nil {
		return fail(t, "exchange.declare", err)
	}
	if err := declareQueue(ch, c, dlq, nil); err != nil {
		return fail(t, "queue.declare", err)
	}
	if err := ch.QueueBind(dlq, "dead", dlx, false, nil); err != nil {
		return fail(t, "queue.bind", err)
	}
	if err := declareQueue(ch, c, src, amqp.Table{"x-dead-letter-exchange": dlx, "x-dead-letter-routing-key": "dead"}); err != nil {
		return fail(t, "queue.declare", err)
	}
	if _, err := publishConfirmed(ctx, ch, "", src, body("m1")); err != nil {
		return fail(t, "publish", err)
	}
	d, got, err := ch.Get(src, false)
	if err != nil {
		return fail(t, "get", err)
	}
	if !got {
		return ok("get=empty")
	}
	if err := d.Nack(false, false); err != nil {
		return fail(t, "nack", err)
	}
	dead, err := pollDrain(ctx, ch, dlq, 1, 5*time.Second)
	if err != nil {
		return fail(t, "get.dlq", err)
	}
	keys := make([]string, len(dead))
	for i, d := range dead {
		keys[i] = d.RoutingKey
	}
	return ok("dlq=[%s] keys=[%s]", deaths(dead, src), strings.Join(keys, ","))
}

func ttlPerMessage(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := openConfirm(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	src, dlq, err := dlxSetup(ch, c, t, "msgttl", nil)
	if err != nil {
		return fail(t, "setup", err)
	}
	// The expiring message is at the head, so a classic queue expires it promptly.
	exp := body("expire")
	exp.Expiration = "200"
	if _, err := publishConfirmed(ctx, ch, "", src, exp, body("keep")); err != nil {
		return fail(t, "publish", err)
	}
	dead, err := pollDrain(ctx, ch, dlq, 1, 5*time.Second)
	if err != nil {
		return fail(t, "get.dlq", err)
	}
	left, err := drain(ch, src, 100)
	if err != nil {
		return fail(t, "get.src", err)
	}
	return ok("dlq=[%s] src=[%s]", deaths(dead, src), strings.Join(left, ","))
}

func ttlPerQueue(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := openConfirm(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	src, dlq, err := dlxSetup(ch, c, t, "qttl", amqp.Table{"x-message-ttl": int32(200)})
	if err != nil {
		return fail(t, "setup", err)
	}
	if _, err := publishConfirmed(ctx, ch, "", src, bodies("a", "b")...); err != nil {
		return fail(t, "publish", err)
	}
	dead, err := pollDrain(ctx, ch, dlq, 2, 5*time.Second)
	if err != nil {
		return fail(t, "get.dlq", err)
	}
	left, err := drain(ch, src, 100)
	if err != nil {
		return fail(t, "get.src", err)
	}
	return ok("dlq=[%s] src=[%s]", deaths(dead, src), strings.Join(left, ","))
}

func maxLenDropHead(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := openConfirm(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	src, dlq, err := dlxSetup(ch, c, t, "maxlen", amqp.Table{"x-max-length": int32(2)})
	if err != nil {
		return fail(t, "setup", err)
	}
	confirms, err := publishConfirmed(ctx, ch, "", src, bodies("a", "b", "c", "d")...)
	if err != nil {
		return fail(t, "publish", err)
	}
	dead, err := pollDrain(ctx, ch, dlq, 2, 5*time.Second)
	if err != nil {
		return fail(t, "get.dlq", err)
	}
	left, err := drain(ch, src, 100)
	if err != nil {
		return fail(t, "get.src", err)
	}
	return ok("confirms=%s src=[%s] dlq=[%s]", strings.Join(confirms, ","), strings.Join(left, ","), deaths(dead, src))
}

func maxLenRejectPublish(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := openConfirm(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	q := name(t, "rejpub-q")
	if err := declareQueue(ch, c, q, amqp.Table{"x-max-length": int32(2), "x-overflow": "reject-publish"}); err != nil {
		return fail(t, "queue.declare", err)
	}
	confirms, err := publishConfirmed(ctx, ch, "", q, bodies("a", "b", "c")...)
	if err != nil {
		return fail(t, "publish", err)
	}
	left, err := drain(ch, q, 100)
	if err != nil {
		return fail(t, "get", err)
	}
	return ok("confirms=%s queue=[%s]", strings.Join(confirms, ","), strings.Join(left, ","))
}
