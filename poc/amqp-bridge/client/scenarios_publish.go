package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Spec §5.6: publisher confirms; mandatory returns; persistent vs transient.
func publishScenarios() []Scenario {
	return []Scenario{
		{ID: "publish.confirms", Name: "publisher confirms in order", Run: publishConfirms},
		{ID: "publish.mandatory-unroutable", Name: "mandatory publish with no route is returned", Run: publishMandatory(false)},
		{ID: "publish.mandatory-routable", Name: "mandatory publish with a route is not returned", Run: publishMandatory(true)},
		{ID: "publish.persistent-transient", Name: "delivery mode survives the round trip", Run: publishPersistence},
		{ID: "publish.properties", Name: "message properties and headers survive the round trip", Run: publishProperties},
	}
}

func publishConfirms(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := openConfirm(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	q := name(t, "confirms-q")
	if err := declareQueue(ch, c, q, nil); err != nil {
		return fail(t, "queue.declare", err)
	}
	// Publish five without waiting, then collect the confirms: tags must be
	// confirmed in ascending order (only relative order is compared).
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 10))
	for i := 1; i <= 5; i++ {
		if err := ch.PublishWithContext(ctx, "", q, false, false, body(fmt.Sprintf("m%d", i))); err != nil {
			return fail(t, "publish", err)
		}
	}
	acks, nacks, ordered := 0, 0, true
	var last uint64
	seen := 0
	for seen < 5 {
		select {
		case cf := <-confirms:
			seen++
			if cf.Ack {
				acks++
			} else {
				nacks++
			}
			if cf.DeliveryTag <= last {
				ordered = false
			}
			last = cf.DeliveryTag
		case <-time.After(5 * time.Second):
			return ok("acks:%d nacks:%d missing:%d", acks, nacks, 5-seen)
		case <-ctx.Done():
			return fail(t, "confirms", ctx.Err())
		}
	}
	got, err := drain(ch, q, 100)
	if err != nil {
		return fail(t, "get", err)
	}
	return ok("acks:%d nacks:%d ordered:%t queue=[%s]", acks, nacks, ordered, strings.Join(got, ","))
}

func publishMandatory(routable bool) func(context.Context, Target) Outcome {
	return func(ctx context.Context, t Target) Outcome {
		c := &cleanup{t: t}
		defer c.run()
		conn, ch, err := openConfirm(ctx, t)
		if err != nil {
			return fail(t, "connect", err)
		}
		defer conn.Close()
		x := name(t, "mandatory-x")
		if err := declareExchange(ch, c, x, "direct"); err != nil {
			return fail(t, "exchange.declare", err)
		}
		if routable {
			q := name(t, "mandatory-q")
			if err := declareQueue(ch, c, q, nil); err != nil {
				return fail(t, "queue.declare", err)
			}
			if err := ch.QueueBind(q, "k", x, false, nil); err != nil {
				return fail(t, "queue.bind", err)
			}
		}
		returns := ch.NotifyReturn(make(chan amqp.Return, 1))
		dc, err := ch.PublishWithDeferredConfirmWithContext(ctx, x, "k", true, false, body("m1"))
		if err != nil {
			return fail(t, "publish", err)
		}
		acked, err := dc.WaitContext(ctx)
		if err != nil {
			return fail(t, "confirm", err)
		}
		// basic.return precedes basic.ack on the wire, but amqp091 hands
		// returns over on another goroutine, so allow a short bounded wait.
		returned := "none"
		select {
		case r := <-returns:
			returned = fmt.Sprintf("%s body=%s", replyCode(int(r.ReplyCode)), r.Body)
		case <-time.After(time.Second):
		}
		return ok("returned:%s confirm:%s", returned, map[bool]string{true: "ack", false: "nack"}[acked])
	}
}

func publishPersistence(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := openConfirm(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	q := c.queue(name(t, "persist-q"))
	if _, err := ch.QueueDeclare(q, true, false, false, false, nil); err != nil {
		return fail(t, "queue.declare", err)
	}
	msgs := []amqp.Publishing{
		{Body: []byte("p"), DeliveryMode: amqp.Persistent},
		{Body: []byte("t"), DeliveryMode: amqp.Transient},
		{Body: []byte("u")}, // delivery mode not set
	}
	if _, err := publishConfirmed(ctx, ch, "", q, msgs...); err != nil {
		return fail(t, "publish", err)
	}
	var parts []string
	for range msgs {
		d, got, err := ch.Get(q, true)
		if err != nil {
			return fail(t, "get", err)
		}
		if !got {
			parts = append(parts, "missing")
			continue
		}
		parts = append(parts, fmt.Sprintf("%s:mode%d", d.Body, d.DeliveryMode))
	}
	return ok("%s", strings.Join(parts, " "))
}

func publishProperties(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := openConfirm(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	q := name(t, "props-q")
	if err := declareQueue(ch, c, q, nil); err != nil {
		return fail(t, "queue.declare", err)
	}
	m := amqp.Publishing{
		Body:            []byte("payload"),
		ContentType:     "application/json",
		ContentEncoding: "utf-8",
		Headers:         amqp.Table{"str": "v", "i32": int32(7), "i64": int64(1) << 40, "bool": true, "f64": 1.5},
		Priority:        3,
		CorrelationId:   "corr-1",
		ReplyTo:         "reply-q",
		MessageId:       "msg-1",
		Timestamp:       time.Unix(1700000000, 0),
		Type:            "poc.type",
		UserId:          t.User,
		AppId:           "poc-client",
	}
	if _, err := publishConfirmed(ctx, ch, "", q, m); err != nil {
		return fail(t, "publish", err)
	}
	d, got, err := ch.Get(q, true)
	if err != nil {
		return fail(t, "get", err)
	}
	if !got {
		return ok("missing")
	}
	userID := "absent"
	if d.UserId == t.User {
		userID = "same"
	} else if d.UserId != "" {
		userID = "different"
	}
	return ok("body=%s ct=%s ce=%s prio=%d corr=%s reply=%s id=%s ts=%d type=%s user=%s app=%s headers=%s",
		d.Body, d.ContentType, d.ContentEncoding, d.Priority, d.CorrelationId, d.ReplyTo,
		d.MessageId, d.Timestamp.Unix(), d.Type, userID, d.AppId, tableString(d.Headers))
}
