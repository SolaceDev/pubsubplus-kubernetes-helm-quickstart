package main

import (
	"context"
	"fmt"
	"strings"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Spec §5.6: exchange types direct, topic, fanout, headers; exchange-to-exchange binding.
func exchangeScenarios() []Scenario {
	return []Scenario{
		{ID: "exchange.default", Name: "default exchange routes by queue name", Run: exchangeDefault},
		{ID: "exchange.direct", Name: "direct exchange routing", Run: routing("direct",
			[]bind{{"q1", "red", nil}, {"q2", "green", nil}, {"q2", "blue", nil}},
			[]pub{{"red", "r1", nil}, {"green", "g1", nil}, {"blue", "b1", nil}, {"black", "k1", nil}, {"red", "r2", nil}})},
		{ID: "exchange.topic", Name: "topic exchange wildcards", Run: routing("topic",
			[]bind{{"q1", "*.orange.*", nil}, {"q2", "*.*.rabbit", nil}, {"q2", "lazy.#", nil}, {"q3", "#", nil}},
			[]pub{{"quick.orange.rabbit", "m1", nil}, {"lazy.orange.elephant", "m2", nil}, {"quick.orange.fox", "m3", nil},
				{"lazy.brown.fox", "m4", nil}, {"lazy", "m5", nil}, {"quick.brown.fox", "m6", nil}, {"orange", "m7", nil}})},
		{ID: "exchange.fanout", Name: "fanout exchange ignores the routing key", Run: routing("fanout",
			[]bind{{"q1", "", nil}, {"q2", "ignored", nil}, {"q3", "", nil}},
			[]pub{{"a", "m1", nil}, {"", "m2", nil}})},
		{ID: "exchange.headers", Name: "headers exchange x-match all and any", Run: routing("headers",
			[]bind{
				{"q1", "", amqp.Table{"x-match": "all", "format": "pdf", "type": "report"}},
				{"q2", "", amqp.Table{"x-match": "any", "format": "pdf", "type": "log"}},
			},
			[]pub{
				{"", "m1", amqp.Table{"format": "pdf", "type": "report"}},
				{"", "m2", amqp.Table{"format": "pdf", "type": "other"}},
				{"", "m3", amqp.Table{"format": "zip", "type": "log"}},
				{"", "m4", amqp.Table{"format": "zip", "type": "report"}},
				{"", "m5", nil},
			})},
		{ID: "exchange.e2e-binding", Name: "exchange-to-exchange binding", Run: exchangeToExchange},
	}
}

type bind struct {
	queue, key string
	args       amqp.Table
}

type pub struct {
	key, body string
	headers   amqp.Table
}

// routing declares an exchange of kind with the bindings, publishes each
// message with confirms, and reports what each queue holds, in order.
func routing(kind string, binds []bind, pubs []pub) func(context.Context, Target) Outcome {
	return func(ctx context.Context, t Target) Outcome {
		c := &cleanup{t: t}
		defer c.run()
		conn, ch, err := openConfirm(ctx, t)
		if err != nil {
			return fail(t, "connect", err)
		}
		defer conn.Close()
		x := name(t, "x-"+kind)
		if err := declareExchange(ch, c, x, kind); err != nil {
			return fail(t, "exchange.declare", err)
		}
		var queues []string
		declared := map[string]bool{}
		for _, b := range binds {
			q := name(t, kind+"-"+b.queue)
			if !declared[b.queue] {
				if err := declareQueue(ch, c, q, nil); err != nil {
					return fail(t, "queue.declare", err)
				}
				declared[b.queue] = true
				queues = append(queues, b.queue)
			}
			if err := ch.QueueBind(q, b.key, x, false, b.args); err != nil {
				return fail(t, "queue.bind", err)
			}
		}
		for _, p := range pubs {
			m := body(p.body)
			m.Headers = p.headers
			if _, err := publishConfirmed(ctx, ch, x, p.key, m); err != nil {
				return fail(t, "publish", err)
			}
		}
		var parts []string
		for _, lq := range queues {
			got, err := drain(ch, name(t, kind+"-"+lq), 100)
			if err != nil {
				return fail(t, "get", err)
			}
			parts = append(parts, fmt.Sprintf("%s=[%s]", lq, strings.Join(got, ",")))
		}
		return ok("%s", strings.Join(parts, " "))
	}
}

func exchangeDefault(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := openConfirm(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	q := name(t, "default-q")
	if err := declareQueue(ch, c, q, nil); err != nil {
		return fail(t, "queue.declare", err)
	}
	if _, err := publishConfirmed(ctx, ch, "", q, bodies("m1", "m2", "m3")...); err != nil {
		return fail(t, "publish", err)
	}
	got, err := drain(ch, q, 100)
	if err != nil {
		return fail(t, "get", err)
	}
	return ok("q=[%s]", strings.Join(got, ","))
}

// exchangeToExchange: topic source -> (binding "a.*") -> fanout destination -> queue,
// plus a queue bound directly to the source with "#".
func exchangeToExchange(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := openConfirm(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	src, dst := name(t, "e2e-src"), name(t, "e2e-dst")
	qDst, qSrc := name(t, "e2e-qdst"), name(t, "e2e-qsrc")
	if err := declareExchange(ch, c, src, "topic"); err != nil {
		return fail(t, "exchange.declare", err)
	}
	if err := declareExchange(ch, c, dst, "fanout"); err != nil {
		return fail(t, "exchange.declare", err)
	}
	if err := ch.ExchangeBind(dst, "a.*", src, false, nil); err != nil {
		return fail(t, "exchange.bind", err)
	}
	for _, q := range []string{qDst, qSrc} {
		if err := declareQueue(ch, c, q, nil); err != nil {
			return fail(t, "queue.declare", err)
		}
	}
	if err := ch.QueueBind(qDst, "", dst, false, nil); err != nil {
		return fail(t, "queue.bind", err)
	}
	if err := ch.QueueBind(qSrc, "#", src, false, nil); err != nil {
		return fail(t, "queue.bind", err)
	}
	for _, p := range []pub{{"a.x", "m1", nil}, {"b.x", "m2", nil}, {"a.y", "m3", nil}} {
		if _, err := publishConfirmed(ctx, ch, src, p.key, body(p.body)); err != nil {
			return fail(t, "publish", err)
		}
	}
	gotDst, err := drain(ch, qDst, 100)
	if err != nil {
		return fail(t, "get", err)
	}
	gotSrc, err := drain(ch, qSrc, 100)
	if err != nil {
		return fail(t, "get", err)
	}
	// Unbind and publish again: the destination must no longer receive.
	if err := ch.ExchangeUnbind(dst, "a.*", src, false, nil); err != nil {
		return fail(t, "exchange.unbind", err)
	}
	if _, err := publishConfirmed(ctx, ch, src, "a.z", body("m4")); err != nil {
		return fail(t, "publish", err)
	}
	afterDst, err := drain(ch, qDst, 100)
	if err != nil {
		return fail(t, "get", err)
	}
	return ok("via-e2e=[%s] direct=[%s] after-unbind=[%s]",
		strings.Join(gotDst, ","), strings.Join(gotSrc, ","), strings.Join(afterDst, ","))
}
