package main

import (
	"context"
	"net/url"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Spec §5.6: connect/auth, channel open/close, error codes on invalid operations.
func connectScenarios() []Scenario {
	return []Scenario{
		{ID: "connect.auth-ok", Name: "connect with valid credentials", Run: connectAuthOK},
		{ID: "connect.auth-bad", Name: "connect with a wrong password", Run: connectAuthBad},
		{ID: "connect.vhost-bad", Name: "connect to a vhost that does not exist", Run: connectVhostBad},
		{ID: "connect.channels", Name: "open three channels, close one, use the rest", Run: connectChannels},
		{ID: "errors.queue-not-found", Name: "passive declare of a missing queue", Run: errQueueNotFound},
		{ID: "errors.queue-redeclare", Name: "redeclare a queue with different durability", Run: errQueueRedeclare},
		{ID: "errors.exchange-redeclare", Name: "redeclare an exchange with a different type", Run: errExchangeRedeclare},
		{ID: "errors.exchange-bad-type", Name: "declare an exchange of an unknown type", Run: errExchangeBadType},
		{ID: "errors.reserved-name", Name: "declare an exchange named amq.*", Run: errReservedName},
		{ID: "errors.publish-no-exchange", Name: "publish to a missing exchange", Run: errPublishNoExchange},
		{ID: "errors.unknown-delivery-tag", Name: "ack an unknown delivery tag", Run: errUnknownTag},
		{ID: "errors.bind-missing-queue", Name: "bind a missing queue", Run: errBindMissingQueue},
	}
}

func connectAuthOK(ctx context.Context, t Target) Outcome {
	conn, ch, err := open(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	if err := ch.Close(); err != nil {
		return fail(t, "channel.close", err)
	}
	if err := conn.Close(); err != nil {
		return fail(t, "connection.close", err)
	}
	return ok("connected channel-closed connection-closed")
}

func withURL(t Target, mutate func(u *url.URL)) string {
	u, err := url.Parse(t.AMQPURL)
	if err != nil {
		return t.AMQPURL
	}
	mutate(u)
	return u.String()
}

func connectAuthBad(ctx context.Context, t Target) Outcome {
	bad := withURL(t, func(u *url.URL) { u.User = url.UserPassword(t.User, t.Pass+"-wrong") })
	conn, err := dial(ctx, bad)
	if err == nil {
		conn.Close()
		return ok("accepted")
	}
	return refusal(t, err)
}

func connectVhostBad(ctx context.Context, t Target) Outcome {
	bad := withURL(t, func(u *url.URL) { u.Path = "/" + name(t, "novhost") })
	conn, err := dial(ctx, bad)
	if err == nil {
		conn.Close()
		return ok("accepted")
	}
	return refusal(t, err)
}

// refusal reports a handshake the server refused with an AMQP reply. Any
// other error (connection refused, DNS, timeout) means the target was not
// reached, so the scenario fails rather than recording a "refusal".
func refusal(t Target, err error) Outcome {
	d := errDetail(err)
	if d == "error" || d == "timeout" {
		return fail(t, "connect", err)
	}
	return ok("refused %s", d)
}

func connectChannels(ctx context.Context, t Target) Outcome {
	conn, err := dial(ctx, t.AMQPURL)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	var chs []*amqp.Channel
	for range 3 {
		ch, err := conn.Channel()
		if err != nil {
			return fail(t, "channel.open", err)
		}
		chs = append(chs, ch)
	}
	if err := chs[1].Close(); err != nil {
		return fail(t, "channel.close", err)
	}
	usable := 0
	for _, i := range []int{0, 2} {
		if err := chs[i].ExchangeDeclarePassive("amq.direct", "direct", true, false, false, false, nil); err == nil {
			usable++
		}
	}
	closedUse := chs[1].ExchangeDeclarePassive("amq.direct", "direct", true, false, false, false, nil)
	return ok("open:3 closed:1 usable:%d closed-use:%s", usable, errDetail(closedUse))
}

func errQueueNotFound(ctx context.Context, t Target) Outcome {
	conn, ch, err := open(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	_, err = ch.QueueDeclarePassive(name(t, "missing-q"), false, false, false, false, nil)
	return ok("passive:%s", errDetail(err))
}

func errQueueRedeclare(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := open(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	q := c.queue(name(t, "redeclare-q"))
	if _, err := ch.QueueDeclare(q, true, false, false, false, nil); err != nil {
		return fail(t, "declare", err)
	}
	_, same := ch.QueueDeclare(q, true, false, false, false, nil)
	_, diff := ch.QueueDeclare(q, false, false, false, false, nil)
	return ok("same:%s different:%s", orOK(same), errDetail(diff))
}

func errExchangeRedeclare(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := open(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	x := name(t, "redeclare-x")
	if err := declareExchange(ch, c, x, "direct"); err != nil {
		return fail(t, "declare", err)
	}
	diff := ch.ExchangeDeclare(x, "fanout", false, false, false, false, nil)
	return ok("different-type:%s", errDetail(diff))
}

func errExchangeBadType(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := open(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	x := name(t, "badtype-x")
	err = ch.ExchangeDeclare(x, "poc-no-such-type", false, false, false, false, nil)
	if err == nil {
		c.exchange(x)
	}
	return ok("declare:%s", orOK(err))
}

func errReservedName(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := open(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	x := "amq." + name(t, "reserved-x")
	err = ch.ExchangeDeclare(x, "direct", false, false, false, false, nil)
	if err == nil {
		c.exchange(x) // only a broker that accepted it needs a cleanup
	}
	return ok("declare:%s", orOK(err))
}

func errPublishNoExchange(ctx context.Context, t Target) Outcome {
	conn, ch, err := open(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	if err := ch.PublishWithContext(ctx, name(t, "missing-x"), "k", false, false, body("m1")); err != nil {
		return fail(t, "publish", err)
	}
	return ok("channel-close:%s", awaitClose(ctx, closed, 5*time.Second))
}

func errUnknownTag(ctx context.Context, t Target) Outcome {
	conn, ch, err := open(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	if err := ch.Ack(999, false); err != nil {
		return fail(t, "ack", err)
	}
	return ok("channel-close:%s", awaitClose(ctx, closed, 5*time.Second))
}

func errBindMissingQueue(ctx context.Context, t Target) Outcome {
	conn, ch, err := open(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	err = ch.QueueBind(name(t, "missing-q"), "k", "amq.direct", false, nil)
	return ok("bind:%s", orOK(err))
}

// orOK renders a nil error as "ok", otherwise the normalised error.
func orOK(err error) string {
	if err == nil {
		return "ok"
	}
	return errDetail(err)
}
