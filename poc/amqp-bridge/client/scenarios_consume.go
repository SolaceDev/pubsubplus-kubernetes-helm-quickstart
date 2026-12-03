package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Spec §5.6: consume with manual ack; basic.nack/basic.reject with and without
// requeue; prefetch (basic.qos).
func consumeScenarios() []Scenario {
	return []Scenario{
		{ID: "consume.manual-ack", Name: "consume with manual ack drains the queue", Run: consumeManualAck},
		{ID: "consume.requeue-on-close", Name: "unacked deliveries are requeued when the channel closes", Run: consumeRequeueOnClose},
		{ID: "consume.nack-requeue", Name: "basic.nack with requeue redelivers", Run: settle("nack", true)},
		{ID: "consume.nack-discard", Name: "basic.nack without requeue discards", Run: settle("nack", false)},
		{ID: "consume.reject-requeue", Name: "basic.reject with requeue redelivers", Run: settle("reject", true)},
		{ID: "consume.reject-discard", Name: "basic.reject without requeue discards", Run: settle("reject", false)},
		{ID: "consume.nack-multiple", Name: "basic.nack multiple requeues every earlier delivery", Run: consumeNackMultiple},
		{ID: "consume.prefetch", Name: "basic.qos limits unacked deliveries", Run: consumePrefetch},
		{ID: "consume.cancel", Name: "basic.cancel stops deliveries", Run: consumeCancel},
		{ID: "consume.exclusive", Name: "a second consumer on an exclusive consumer's queue is refused", Run: consumeExclusive},
	}
}

// setupQueue opens a confirm channel, declares a queue and publishes msgs.
func setupQueue(ctx context.Context, t Target, c *cleanup, base string, msgs ...string) (*amqp.Connection, *amqp.Channel, string, error) {
	conn, ch, err := openConfirm(ctx, t)
	if err != nil {
		return nil, nil, "", err
	}
	q := name(t, base)
	if err := declareQueue(ch, c, q, nil); err != nil {
		conn.Close()
		return nil, nil, "", err
	}
	if _, err := publishConfirmed(ctx, ch, "", q, bodies(msgs...)...); err != nil {
		conn.Close()
		return nil, nil, "", err
	}
	return conn, ch, q, nil
}

func delivered(ds []amqp.Delivery) string {
	ss := make([]string, len(ds))
	for i, d := range ds {
		ss[i] = fmt.Sprintf("%s/%t", d.Body, d.Redelivered)
	}
	return strings.Join(ss, ",")
}

func consumeManualAck(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, q, err := setupQueue(ctx, t, c, "ack-q", "m1", "m2", "m3")
	if err != nil {
		return fail(t, "setup", err)
	}
	defer conn.Close()
	ds, err := ch.Consume(q, "", false, false, false, false, nil)
	if err != nil {
		return fail(t, "consume", err)
	}
	got := collect(ctx, ds, 3, 5*time.Second)
	for _, d := range got {
		if err := d.Ack(false); err != nil {
			return fail(t, "ack", err)
		}
	}
	n, err := depth(ctx, conn, q, 0, countSettle)
	if err != nil {
		return fail(t, "depth", err)
	}
	return ok("delivered=[%s] remaining:%d", delivered(got), n)
}

func consumeRequeueOnClose(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, q, err := setupQueue(ctx, t, c, "requeue-q", "m1", "m2")
	if err != nil {
		return fail(t, "setup", err)
	}
	defer conn.Close()
	cch, err := conn.Channel()
	if err != nil {
		return fail(t, "channel", err)
	}
	ds, err := cch.Consume(q, "", false, false, false, false, nil)
	if err != nil {
		return fail(t, "consume", err)
	}
	first := collect(ctx, ds, 2, 5*time.Second)
	if err := cch.Close(); err != nil {
		return fail(t, "channel.close", err)
	}
	if _, err := depth(ctx, conn, q, 2, countSettle); err != nil {
		return fail(t, "depth", err)
	}
	var again []amqp.Delivery
	for range 2 {
		d, got, err := ch.Get(q, true)
		if err != nil {
			return fail(t, "get", err)
		}
		if got {
			again = append(again, d)
		}
	}
	return ok("first=[%s] after-close=[%s]", delivered(first), delivered(again))
}

// settle consumes with prefetch 1, settles the first delivery with method
// (nack or reject) and requeue, then acks whatever follows.
func settle(method string, requeue bool) func(context.Context, Target) Outcome {
	return func(ctx context.Context, t Target) Outcome {
		c := &cleanup{t: t}
		defer c.run()
		conn, ch, q, err := setupQueue(ctx, t, c, method+"-q", "m1", "m2")
		if err != nil {
			return fail(t, "setup", err)
		}
		defer conn.Close()
		if err := ch.Qos(1, 0, false); err != nil {
			return fail(t, "qos", err)
		}
		ds, err := ch.Consume(q, "", false, false, false, false, nil)
		if err != nil {
			return fail(t, "consume", err)
		}
		var seen []amqp.Delivery
		first := collect(ctx, ds, 1, 5*time.Second)
		if len(first) != 1 {
			return ok("first=none")
		}
		seen = append(seen, first[0])
		if method == "nack" {
			err = first[0].Nack(false, requeue)
		} else {
			err = first[0].Reject(requeue)
		}
		if err != nil {
			return fail(t, method, err)
		}
		want := 1
		if requeue {
			want = 2
		}
		for i := 0; i < want; i++ {
			next := collect(ctx, ds, 1, 3*time.Second)
			if len(next) == 0 {
				break
			}
			seen = append(seen, next[0])
			if err := next[0].Ack(false); err != nil {
				return fail(t, "ack", err)
			}
		}
		n, err := depth(ctx, conn, q, 0, countSettle)
		if err != nil {
			return fail(t, "depth", err)
		}
		return ok("delivered=[%s] remaining:%d", delivered(seen), n)
	}
}

func consumeNackMultiple(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, q, err := setupQueue(ctx, t, c, "nackmulti-q", "m1", "m2", "m3")
	if err != nil {
		return fail(t, "setup", err)
	}
	defer conn.Close()
	if err := ch.Qos(3, 0, false); err != nil {
		return fail(t, "qos", err)
	}
	ds, err := ch.Consume(q, "", false, false, false, false, nil)
	if err != nil {
		return fail(t, "consume", err)
	}
	first := collect(ctx, ds, 3, 5*time.Second)
	if len(first) != 3 {
		return ok("first=[%s]", delivered(first))
	}
	if err := first[2].Nack(true, true); err != nil {
		return fail(t, "nack", err)
	}
	again := collect(ctx, ds, 3, 5*time.Second)
	for _, d := range again {
		if err := d.Ack(false); err != nil {
			return fail(t, "ack", err)
		}
	}
	n, err := depth(ctx, conn, q, 0, countSettle)
	if err != nil {
		return fail(t, "depth", err)
	}
	return ok("first=[%s] again=[%s] remaining:%d", delivered(first), delivered(again), n)
}

func consumePrefetch(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, q, err := setupQueue(ctx, t, c, "prefetch-q", "m1", "m2", "m3", "m4", "m5")
	if err != nil {
		return fail(t, "setup", err)
	}
	defer conn.Close()
	if err := ch.Qos(2, 0, false); err != nil {
		return fail(t, "qos", err)
	}
	ds, err := ch.Consume(q, "", false, false, false, false, nil)
	if err != nil {
		return fail(t, "consume", err)
	}
	// Each window waits the full second, so a broker ignoring qos would
	// deliver more than two before the ack.
	var windows []string
	total := 0
	for total < 5 && len(windows) < 5 {
		w := collect(ctx, ds, 5, time.Second)
		if len(w) == 0 {
			break
		}
		windows = append(windows, fmt.Sprint(len(w)))
		total += len(w)
		if err := w[len(w)-1].Ack(true); err != nil {
			return fail(t, "ack", err)
		}
	}
	return ok("windows=%s total:%d", strings.Join(windows, ","), total)
}

func consumeCancel(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, q, err := setupQueue(ctx, t, c, "cancel-q", "m1")
	if err != nil {
		return fail(t, "setup", err)
	}
	defer conn.Close()
	cch, err := conn.Channel()
	if err != nil {
		return fail(t, "channel", err)
	}
	defer cch.Close()
	ds, err := cch.Consume(q, "poc-ctag", false, false, false, false, nil)
	if err != nil {
		return fail(t, "consume", err)
	}
	before := collect(ctx, ds, 1, 5*time.Second)
	for _, d := range before {
		if err := d.Ack(false); err != nil {
			return fail(t, "ack", err)
		}
	}
	if err := cch.Cancel("poc-ctag", false); err != nil {
		return fail(t, "cancel", err)
	}
	if _, err := publishConfirmed(ctx, ch, "", q, body("m2")); err != nil {
		return fail(t, "publish", err)
	}
	// amqp091 closes the delivery channel on cancel-ok; anything after is a leak.
	after := collect(ctx, ds, 1, time.Second)
	n, err := depth(ctx, conn, q, 1, countSettle)
	if err != nil {
		return fail(t, "depth", err)
	}
	return ok("before=[%s] after-cancel=[%s] remaining:%d", delivered(before), delivered(after), n)
}

func consumeExclusive(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, _, q, err := setupQueue(ctx, t, c, "exclusive-q")
	if err != nil {
		return fail(t, "setup", err)
	}
	defer conn.Close()
	ch1, err := conn.Channel()
	if err != nil {
		return fail(t, "channel", err)
	}
	defer ch1.Close()
	if _, err := ch1.Consume(q, "", false, true, false, false, nil); err != nil {
		return fail(t, "consume.exclusive", err)
	}
	ch2, err := conn.Channel()
	if err != nil {
		return fail(t, "channel", err)
	}
	defer ch2.Close()
	_, err = ch2.Consume(q, "", false, false, false, false, nil)
	return ok("second-consumer:%s", orOK(err))
}
